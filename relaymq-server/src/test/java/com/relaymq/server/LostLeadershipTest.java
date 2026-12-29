package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.FetchPause;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.replication.ReplicationConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A write that is waiting for its replicas when the broker it was made on stops leading.
 *
 * <p>All the wait knows is a number: the end of the log when the write was made. The next leader's
 * records may take that number, on this broker too, and a replica that then reaches it holds
 * something else. So the wait ends with the leadership, and the client is told what that means.
 *
 * <p>The other two brokers are played by the test, because the write has to be still waiting at the
 * moment the leadership ends, and replicas that were real would have fetched it.
 */
class LostLeadershipTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("a write still waiting for replicas is not acknowledged by a later leadership")
    void aWriteDoesNotOutliveItsLeadership() throws Exception {
        // The replica asks for a vote in the epoch after, as it would for a broker that had won one.
        aWaitingWriteIsRefused(Duration.ofSeconds(60), true);
    }

    @Test
    @DisplayName("nor is one on a broker that stands down because nobody is left to follow it")
    void aWriteDoesNotOutliveAStandDown() throws Exception {
        aWaitingWriteIsRefused(Duration.ofSeconds(2), false);
    }

    private void aWaitingWriteIsRefused(Duration lease, boolean superseded) throws Exception {
        int port = TestPorts.next();
        int voterPort = TestPorts.next();
        ReplicationConfig config = ReplicationConfig.cluster("leader", List.of(
                        new ReplicationConfig.Peer("leader", "127.0.0.1", port),
                        new ReplicationConfig.Peer("voter", "127.0.0.1", voterPort)))
                // Twice this is how long the broker leads with nobody in contact, and so how long the
                // test has to get its first fetch in.
                .withElectionTimeout(Duration.ofMillis(superseded ? 5_000 : 1_500))
                .withFetchWait(Duration.ofMillis(50))
                .withRetryDelay(Duration.ofMillis(20))
                .withLeaseTimeout(lease);
        AtomicBoolean elected = new AtomicBoolean();
        try (ScriptedBroker voter = new ScriptedBroker(voterPort, command -> switch (command) {
                 case Command.Connect c -> new Response.Connected(Protocol.VERSION, "scripted");
                 // Once. A broker elected again starts afresh, and would end the wait by that.
                 case Command.RequestVote v -> new Response.Vote(0, !elected.get(), "voter", "", 1);
                 default -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
             });
             QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(),
                     Clock.systemUTC(), ReplicationRole.FOLLOWER);
             RelayMqServer server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                     .withPort(port).withSecurity(TestBrokers.lettingAnybodyReplicate())
                     .withReplication(config))) {
            await("the broker to lead", () -> manager.role() == ReplicationRole.LEADER);
            elected.set(true);
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long epoch = manager.epoch();

            try (TestClient replica = TestClient.openAndConnect("127.0.0.1", port, "replica");
                 TestClient app = TestClient.openAndConnect("127.0.0.1", port, "app")) {
                // Up to date, and so counted; and it fetches nothing after this.
                fetchTheEnd(replica, manager);
                app.sendWithoutWaiting(new Command.Put(ORDERS, (byte) 4, 0L, Command.NO_TRANSACTION,
                        Map.of(), "waiting".getBytes(StandardCharsets.UTF_8)));
                await("the write", () -> manager.queueStats(ORDERS).orElseThrow().depth() == 1);

                long before = System.nanoTime();
                if (superseded) {
                    assertInstanceOf(Response.Vote.class, replica.send(
                            new Command.RequestVote("voter", epoch + 1, 1_000, 1_000, false)));
                }
                Response.Error answer = assertInstanceOf(Response.Error.class,
                        app.receive().response());
                assertEquals(ErrorCode.NOT_REPLICATED, answer.errorCode());
                assertTrue(answer.message().contains("stopped leading epoch " + epoch),
                        answer.message());
                // A write that is not told waits ten seconds and is given another reason.
                assertTrue(System.nanoTime() - before < Duration.ofSeconds(9).toNanos(),
                        "told when it happened and not when it had waited long enough");
            }
        }
    }

    @Test
    @DisplayName("a replica that comes back holding more than its leader is not counted as up to date")
    void aLongerLogIsNotTakenForAnAcknowledgement() throws Exception {
        try (QueueManager manager = QueueManager.open(tempDir);
             RelayMqServer server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                     .withSecurity(TestBrokers.lettingAnybodyReplicate())
                     .withReplication(ReplicationConfig.leader("leader").withMinimumReplicas(1)
                             .withLeaseTimeout(Duration.ofSeconds(60))))) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            // The leadership in force now, and the one before it, which the one that comes back led.
            long epoch = manager.beginEpoch("leader");
            try (TestClient replica = TestClient.openAndConnect("127.0.0.1", server.port(), "one");
                 TestClient returning = TestClient.openAndConnect("127.0.0.1", server.port(), "two");
                 TestClient app = TestClient.openAndConnect("127.0.0.1", server.port(), "app")) {
                fetchTheEnd(replica, manager);
                app.sendWithoutWaiting(new Command.Put(ORDERS, (byte) 4, 0L, Command.NO_TRANSACTION,
                        Map.of(), "on one disk".getBytes(StandardCharsets.UTF_8)));
                await("the write", () -> manager.queueStats(ORDERS).orElseThrow().depth() == 1);
                long end = manager.nextSequence();

                for (String ledBy : List.of("two", "leader", "")) {
                    for (long claimed : new long[] {epoch - 1, epoch}) {
                        assertEquals(end, assertInstanceOf(Response.LogMismatch.class,
                                returning.send(new Command.FetchRecords("two", end + 50, claimed, 10, 0,
                                        LogSegment.FORMAT_VERSION, claimed, ledBy)))
                                .resumeFromSequence());
                    }
                }
                app.readTimeout(500);
                assertThrows(SocketTimeoutException.class, app::receive,
                        "nobody but the leader holds it");

                app.readTimeout(10_000);
                fetchTheEnd(replica, manager);
                assertInstanceOf(Response.PutAccepted.class, app.receive().response());
            }
        }
    }

    @Test
    @DisplayName("records read in a leadership that ended meanwhile are not sent to a replica")
    void aFetchDoesNotOutliveItsLeadership() throws Exception {
        try (QueueManager manager = QueueManager.open(tempDir);
             RelayMqServer server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                     .withSecurity(TestBrokers.lettingAnybodyReplicate())
                     .withReplication(ReplicationConfig.leader("leader")));
             TestClient replica = TestClient.openAndConnect("127.0.0.1", server.port(), "one")) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Command.FetchRecords fetch = new Command.FetchRecords("one", 0, 0, 10, 0,
                    LogSegment.FORMAT_VERSION, 0, "");
            assertFalse(assertInstanceOf(Response.Records.class, replica.send(fetch))
                    .records().isEmpty());

            FetchPause.before(manager, () -> uncheck(() -> manager.beginEpoch("leader")));
            assertTrue(assertInstanceOf(Response.Records.class, replica.send(fetch))
                    .records().isEmpty(), "elected again, and so perhaps deposed in between");
            assertFalse(assertInstanceOf(Response.Records.class, replica.send(fetch))
                    .records().isEmpty(), "and the next fetch is an ordinary one");

            FetchPause.before(manager, () -> uncheck(() -> manager.demote("other")));
            assertEquals(ErrorCode.NOT_LEADER,
                    assertInstanceOf(Response.Error.class, replica.send(fetch)).errorCode());
        }
    }

    @Test
    @DisplayName("a client is served while a replica's records are being read")
    void aClientDoesNotWaitForAFetch() throws Exception {
        try (QueueManager manager = QueueManager.open(tempDir)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, new byte[8]);
            AtomicBoolean served = new AtomicBoolean();
            FetchPause.before(manager, () -> uncheck(() -> {
                Thread client = new Thread(() -> uncheck(() -> {
                    manager.put(ORDERS, new byte[8]);
                    served.set(manager.get(ORDERS).isPresent());
                }));
                client.start();
                client.join(20_000);
            }));
            assertFalse(manager.readReplicationRecords(0, 10, 1 << 20).isEmpty());
            assertTrue(served.get(), "the client was still waiting when the fetch had finished");
        }
    }

    private interface Step {
        void run() throws Exception;
    }

    private static void uncheck(Step step) {
        try {
            step.run();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void fetchTheEnd(TestClient replica, QueueManager manager) throws IOException {
        assertInstanceOf(Response.Records.class, replica.send(new Command.FetchRecords("voter",
                manager.nextSequence(), manager.lastEpoch(), 10, 0, LogSegment.FORMAT_VERSION,
                manager.epoch(), manager.lastLeader())));
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("waited 20 seconds for " + what);
            }
            Thread.sleep(5);
        }
    }
}
