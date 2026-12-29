package com.relaymq.server;

import com.relaymq.core.LaterLogFormat;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import com.relaymq.server.replication.ReplicationConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A leader and a replica that do not write the same log format.
 *
 * <p>The log format and the wire protocol are numbered separately, and a replica needs both: the
 * protocol to be sent a record, the format to know what the record says. A replica on a later format
 * reads everything. One on an earlier format does not notice that it cannot -- a field added to the
 * end of a record is not there as far as its decoder can tell -- so it would store the record,
 * acknowledge it, and be counted as holding something it does not. The leader is the end that can
 * tell, and refuses.
 *
 * <p>This is what lets {@link LogSegment#FORMAT_VERSION} be raised without raising
 * {@link Protocol#VERSION}. The two releases that cannot say which format they read are taken to
 * read the one they write.
 */
class LogFormatInterlockTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager leaderManager;
    private RelayMqServer leader;
    private QueueManager followerManager;
    private RelayMqServer follower;

    private static ServerConfig replicating() {
        return ServerConfig.ephemeral().withSecurity(TestBrokers.lettingAnybodyReplicate());
    }

    @AfterEach
    void stop() throws IOException {
        for (RelayMqServer server : new RelayMqServer[] {follower, leader}) {
            if (server != null) {
                server.close();
            }
        }
        for (QueueManager manager : new QueueManager[] {followerManager, leaderManager}) {
            if (manager != null) {
                manager.close();
            }
        }
    }

    /** A leader on a later format than this build writes, holding one message. */
    private void startLaterLeader() throws Exception {
        leaderManager = LaterLogFormat.open(tempDir.resolve("leader"), ReplicationRole.LEADER);
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        leaderManager.put(ORDERS, "one".getBytes(StandardCharsets.UTF_8));
        leader = RelayMqServer.start(leaderManager, replicating()
                .withReplication(ReplicationConfig.leader("leader").withMinimumReplicas(1)));
    }

    private void startFollower(QueueManager manager) throws Exception {
        followerManager = manager;
        follower = RelayMqServer.start(manager, replicating().withReplication(
                ReplicationConfig.follower("follower", "127.0.0.1", leader.port())
                        .withFetchWait(Duration.ofMillis(50))
                        .withRetryDelay(Duration.ofMillis(20))));
    }

    private void stopFollower() throws IOException {
        follower.close();
        followerManager.close();
        follower = null;
        followerManager = null;
    }

    private QueueManager openAtThisFormat() throws IOException {
        return QueueManager.open(tempDir.resolve("follower"), WriteAheadLog.Config.durable(),
                Clock.systemUTC(), ReplicationRole.FOLLOWER);
    }

    private static void awaitCaughtUp(QueueManager follower, QueueManager leader) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (follower.nextSequence() < leader.nextSequence()) {
            if (System.nanoTime() > deadline) {
                fail("the follower is at " + follower.nextSequence() + " of " + leader.nextSequence());
            }
            Thread.sleep(10);
        }
    }

    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a replica that reads an older format is sent nothing and counted for nothing")
    void refusesAnOlderReplica() throws Exception {
        startLaterLeader();
        try (LogLines log = new LogLines("com.relaymq.server.CommandHandler");
             TestClient replica = TestClient.openAndConnect("127.0.0.1", leader.port(), "old")) {
            // From the end, too, where there would be nothing to misread: it is a promise to serve.
            for (long from : new long[] {0, 1, leaderManager.nextSequence(), 1_000}) {
                for (long wait : new long[] {0, 5_000}) {
                    Response.Error error = assertInstanceOf(Response.Error.class,
                            replica.send(new Command.FetchRecords("old", from, 7, 10, wait,
                                    LaterLogFormat.FORMAT - 1, 0, "")), "from " + from + " wait " + wait);
                    assertEquals(ErrorCode.LOG_FORMAT_UNSUPPORTED, error.errorCode());
                    assertEquals("this leader writes log format 2 and replica 'old' reads up to 1; it "
                            + "has been sent nothing and has discarded nothing. Upgrade it and it "
                            + "will catch up", error.message());
                }
            }
            assertEquals(1, log.with("WARNING", "replica 'old' reads up to 1").size(),
                    "refused eight times and said once: " + log);
            Response put = replica.send(new Command.Put(ORDERS, (byte) 4, 0L, Command.NO_TRANSACTION,
                    java.util.Map.of(), new byte[] {1}));
            assertEquals(ErrorCode.NOT_REPLICATED,
                    assertInstanceOf(Response.Error.class, put).errorCode(),
                    "a replica that is being refused is not in contact");

            assertInstanceOf(Response.Records.class, replica.send(new Command.FetchRecords(
                    "old", 0, 0, 10, 0, LaterLogFormat.FORMAT, 0, "")), "the same replica, upgraded");
            assertInstanceOf(Response.Records.class, replica.send(new Command.FetchRecords(
                    "newer", 0, 0, 10, 0, LaterLogFormat.FORMAT + 1, 0, "")));
        }
    }

    @Test
    @DisplayName("a 0.1.x replica says nothing about formats, and is taken to read the first")
    void refusesAReplicaThatCannotSay() throws Exception {
        startLaterLeader();
        try (TestClient replica = TestClient.open("127.0.0.1", leader.port())) {
            assertEquals(12, assertInstanceOf(Response.Connected.class,
                    replica.send(Command.Connect.anonymous(12, "replica:old"))).protocolVersion());

            // Whatever is put here, version 12 has nowhere to write it.
            assertEquals(ErrorCode.LOG_FORMAT_UNSUPPORTED, assertInstanceOf(Response.Error.class,
                    replica.send(new Command.FetchRecords("old", 0, 0, 10, 0, 99, 0, ""))).errorCode());
        }
    }

    @Test
    @DisplayName("while the format has not changed a 0.1.x replica is served as it always was")
    void servesA01ReplicaAtTheirFormat() throws Exception {
        assertEquals(1, LogSegment.FORMAT_VERSION, "Raised at last? Then a 0.1.x replica of this "
                + "build is refused, by this class's other tests, and this one has nothing to say. "
                + "The README lists what else has to be true first, under Upgrading");
        leaderManager = QueueManager.open(tempDir.resolve("leader"));
        leader = RelayMqServer.start(leaderManager, replicating()
                .withReplication(ReplicationConfig.leader("leader")));
        try (TestClient replica = TestClient.open("127.0.0.1", leader.port())) {
            replica.send(Command.Connect.anonymous(12, "replica:old"));
            assertInstanceOf(Response.Records.class,
                    replica.send(new Command.FetchRecords("old", 0, 0, 10, 0, 99, 0, "")));
        }
    }

    @Test
    @DisplayName("only a replica that can be told to discard an epoch is told to")
    void aReplicaIsToldWhatItCanUnderstand() throws Exception {
        leaderManager = QueueManager.open(tempDir.resolve("leader"));
        leader = RelayMqServer.start(leaderManager, replicating()
                .withReplication(ReplicationConfig.leader("leader")));
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        long end = leaderManager.nextSequence();
        long epoch = leaderManager.epoch();
        try (TestClient newer = TestClient.open("127.0.0.1", leader.port());
             TestClient older = TestClient.open("127.0.0.1", leader.port())) {
            newer.send(Command.Connect.anonymous(13, "replica:new"));
            older.send(Command.Connect.anonymous(12, "replica:old"));

            // An epoch this leader never heard of, over records it shares.
            Command.FetchRecords fetch = new Command.FetchRecords("replica", end, epoch + 6, 10, 0,
                    LogSegment.FORMAT_VERSION, epoch + 6, "somebody");
            assertEquals(new Response.LogMismatch(epoch, end - 1, end, true), newer.send(fetch));
            assertEquals(new Response.LogMismatch(epoch, 0, end, false), older.send(fetch),
                    "it would read a position and nothing more, and find itself disagreeing again");

            assertEquals(new Response.LogMismatch(epoch, 0, end, true), newer.send(
                    new Command.FetchRecords("replica", end, epoch, 10, 0,
                            LogSegment.FORMAT_VERSION, epoch, "somebody")),
                    "the same epoch, led by somebody else");
        }
    }

    @Test
    @DisplayName("an older follower keeps its log and waits, and catches up once it is upgraded")
    void anUpgradedFollowerCatchesUp() throws Exception {
        startLaterLeader();
        try (LogLines log = new LogLines("com.relaymq.server.replication.ConsensusNode")) {
            startFollower(openAtThisFormat());
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (log.with("WARNING", "LOG_FORMAT_UNSUPPORTED", "writes log format 2").isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "the follower never said why: " + log);
                Thread.sleep(10);
            }
        }
        assertEquals(0, followerManager.nextSequence());

        stopFollower();
        startFollower(LaterLogFormat.open(tempDir.resolve("follower"), ReplicationRole.FOLLOWER));
        awaitCaughtUp(followerManager, leaderManager);
        assertEquals(1, followerManager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a later follower follows an older leader")
    void aLaterFollowerReadsAnOlderLog() throws Exception {
        leaderManager = QueueManager.open(tempDir.resolve("leader"));
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        leaderManager.put(ORDERS, "one".getBytes(StandardCharsets.UTF_8));
        leader = RelayMqServer.start(leaderManager, replicating()
                .withReplication(ReplicationConfig.leader("leader")));

        startFollower(LaterLogFormat.open(tempDir.resolve("follower"), ReplicationRole.FOLLOWER));
        awaitCaughtUp(followerManager, leaderManager);
        assertEquals(1, followerManager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a leader and a follower that speak different protocol versions replicate")
    void replicatesAcrossProtocolVersions() throws Exception {
        VersionRange before = VersionRange.only(12);
        VersionRange[][] pairs = {{before, VersionRange.SPOKEN}, {VersionRange.SPOKEN, before}};
        for (int i = 0; i < pairs.length; i++) {
            leaderManager = QueueManager.open(tempDir.resolve("leader-" + i));
            leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
            leader = RelayMqServer.start(leaderManager, replicating()
                    .withReplication(ReplicationConfig.leader("leader").withMinimumReplicas(1)),
                    pairs[i][0]);
            followerManager = QueueManager.open(tempDir.resolve("follower-" + i),
                    WriteAheadLog.Config.durable(), Clock.systemUTC(), ReplicationRole.FOLLOWER);
            follower = RelayMqServer.start(followerManager, replicating().withReplication(
                    ReplicationConfig.follower("follower", "127.0.0.1", leader.port())
                            .withFetchWait(Duration.ofMillis(50))), pairs[i][1]);
            awaitCaughtUp(followerManager, leaderManager);

            try (TestClient client = TestClient.open("127.0.0.1", leader.port())) {
                client.send(Command.Connect.anonymous(12, "producer"));
                assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(ORDERS,
                        (byte) 4, 0L, Command.NO_TRANSACTION, java.util.Map.of(), new byte[] {1})),
                        "acknowledged only once the follower holds it");
            }
            assertEquals(1, followerManager.queueStats(ORDERS).orElseThrow().depth());
            stop();
        }
        leader = null;
        follower = null;
        leaderManager = null;
        followerManager = null;
    }
}
