package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A leader and a follower, in one JVM, talking over real sockets.
 *
 * <p>Two brokers rather than a mocked link, because what this layer promises is that a follower's log
 * ends up byte-identical to its leader's and that the broker refuses the things it should while that
 * is true. Neither claim can be tested without the socket: the fetch is where a replica's position
 * is established, and the position is what every other guarantee here is built on.
 *
 * <p>Plaintext with passwords allowed, as {@link SecurityIntegrationTest} does, because encryption is
 * tested elsewhere and these tests are about who may replicate and what a follower will do.
 */
class ReplicationIntegrationTest {

    /** Low iteration count: these tests authenticate repeatedly and the real cost is paid in anger. */
    private static final int FAST = 10_000;

    private static final String ORDERS = "ORDERS";
    private static final char[] SECRET = "replica-password".toCharArray();

    @TempDir
    Path tempDir;

    private SecurityConfig security;

    private QueueManager leaderManager;
    private RelayMqServer leader;
    private QueueManager followerManager;
    private RelayMqServer follower;

    @BeforeEach
    void buildSecurity() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "replica:" + PasswordHash.hash(SECRET.clone(), FAST) + ":replica",
                "operator:" + PasswordHash.hash("operator-password".toCharArray(), FAST) + ":operator",
                "app:" + PasswordHash.hash("app-password".toCharArray(), FAST) + ":app",
                ""));

        // '$broker' is spelled out in every rule that needs it: a wildcard never matches a reserved
        // name, so no pattern can grant replicate by accident.
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("replica", Protocol.BROKER_TARGET, Permission.REPLICATE),
                AccessPolicy.rule("operator", Protocol.BROKER_TARGET,
                        Permission.ADMIN, Permission.BROWSE),
                AccessPolicy.rule("operator", "*", Permission.ADMIN, Permission.BROWSE),
                AccessPolicy.rule("app", "*", Permission.PUT, Permission.CONSUME, Permission.BROWSE)));

        security = new SecurityConfig(PasswordFileAuthenticator.load(users), policy, null, true);
    }

    @AfterEach
    void stopEverything() throws IOException {
        if (follower != null) {
            follower.close();
        }
        if (leader != null) {
            leader.close();
        }
        if (followerManager != null) {
            followerManager.close();
        }
        if (leaderManager != null) {
            leaderManager.close();
        }
    }

    // ----------------------------------------------------------------------------------------
    // Set-up helpers
    // ----------------------------------------------------------------------------------------

    private void startLeader(int minimumReplicas) throws Exception {
        startLeader(minimumReplicas, WriteAheadLog.Config.durable());
    }

    private void startLeader(int minimumReplicas, WriteAheadLog.Config walConfig) throws Exception {
        startLeader(minimumReplicas, walConfig, ServerConfig.ephemeral().brokerThreads());
    }

    private void startLeader(int minimumReplicas, WriteAheadLog.Config walConfig, int brokerThreads)
            throws Exception {
        leaderManager = QueueManager.open(tempDir.resolve("leader-data"), walConfig,
                Clock.systemUTC(), ReplicationRole.LEADER);
        ReplicationConfig replication = ReplicationConfig.leader("leader-1")
                .withMinimumReplicas(minimumReplicas)
                // Short, so a test about a leader that has lost its replicas does not take ten
                // seconds to find out.
                .withLeaseTimeout(Duration.ofSeconds(2));
        leader = RelayMqServer.start(leaderManager, ServerConfig.ephemeral()
                .withSecurity(security)
                .withBrokerThreads(brokerThreads)
                .withReplication(replication));
    }

    private void startFollower() throws Exception {
        startFollower(leader.port());
    }

    private void startFollower(int leaderPort) throws Exception {
        followerManager = QueueManager.open(tempDir.resolve("follower-data"),
                WriteAheadLog.Config.durable(), Clock.systemUTC(), ReplicationRole.FOLLOWER);
        ReplicationConfig replication =
                ReplicationConfig.follower("replica-1", "127.0.0.1", leaderPort)
                        .withCredentials("replica", SECRET.clone())
                        .withFetchWait(Duration.ofMillis(250))
                        .withRetryDelay(Duration.ofMillis(100));
        follower = RelayMqServer.start(followerManager, ServerConfig.ephemeral()
                .withSecurity(security)
                .withReplication(replication));
    }

    /** Waits until the follower's log ends where the leader's does. */
    private void awaitCaughtUp() throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            if (followerManager.nextSequence() >= leaderManager.nextSequence()) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("the follower stopped at " + followerManager.nextSequence()
                + " and never reached the leader's " + leaderManager.nextSequence());
    }

    private TestClient connect(RelayMqServer server, String user, String password)
            throws IOException {
        TestClient client = TestClient.open("127.0.0.1", server.port());
        Response response = client.send(new Command.Connect(Protocol.VERSION, user + "-client",
                new Credentials.Password(user, password.toCharArray())));
        assertInstanceOf(Response.Connected.class, response, "handshake: " + response);
        return client;
    }

    private static Command.Put put(String body) {
        return new Command.Put(ORDERS, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(),
                body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    // ----------------------------------------------------------------------------------------
    // Tests
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a follower's log ends up identical to its leader's, queue definitions included")
    void aFollowerCatchesUp() throws Exception {
        startLeader(0);
        startFollower();

        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < 5; i++) {
            leaderManager.put(ORDERS, ("message-" + i).getBytes());
        }
        awaitCaughtUp();

        assertEquals(leaderManager.nextSequence(), followerManager.nextSequence());
        // The queue was never defined on the follower; it learned of it from the log.
        assertTrue(followerManager.queueStats(ORDERS).isPresent(),
                "the follower should know about a queue the leader defined");
        assertEquals(5, followerManager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(leaderManager.epoch(), followerManager.epoch());
        assertEquals("leader-1", followerManager.replicationState().leaderId());
    }

    @Test
    @DisplayName("a follower refuses clients but still answers questions about itself")
    void aFollowerRefusesClients() throws Exception {
        startLeader(0);
        startFollower();
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        leaderManager.put(ORDERS, "one".getBytes());
        awaitCaughtUp();

        try (TestClient client = connect(follower, "app", "app-password")) {
            Response refused = client.send(put("two"));
            Response.Error error = assertInstanceOf(Response.Error.class, refused);
            assertEquals(ErrorCode.NOT_LEADER, error.errorCode());
            assertTrue(error.message().contains("leader-1"),
                    "the refusal should name the leader: " + error.message());

            Response consuming = client.send(new Command.Get(ORDERS, 0));
            assertEquals(ErrorCode.NOT_LEADER,
                    assertInstanceOf(Response.Error.class, consuming).errorCode());

            // Statistics are not a write and are served, so a replica can be monitored.
            Response stats = client.send(new Command.QueueStats(ORDERS));
            Response.Stats depths = assertInstanceOf(Response.Stats.class, stats);
            assertEquals(1, depths.queues().size());
            assertEquals(1, depths.queues().get(0).depth());
        }
    }

    @Test
    @DisplayName("the leader reports where its replica has reached")
    void leaderReportsReplicaPositions() throws Exception {
        startLeader(0);
        startFollower();
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        leaderManager.put(ORDERS, "one".getBytes());
        awaitCaughtUp();

        try (TestClient client = connect(leader, "operator", "operator-password")) {
            Response response = client.send(new Command.ReplicationStatus());
            Response.Replication state = assertInstanceOf(Response.Replication.class, response);
            assertEquals("leader", state.role());
            assertEquals("leader-1", state.leaderId());
            assertEquals(1, state.replicas().size());
            assertEquals("replica-1", state.replicas().get(0).replicaId());
            assertTrue(state.acceptingWrites());
            assertTrue(state.replicas().get(0).acknowledgedSequence() > 0,
                    "the replica should have acknowledged something");
        }
    }

    @Test
    @DisplayName("fetching log records needs the replicate permission, which admin does not imply")
    void fetchingNeedsReplicatePermission() throws Exception {
        startLeader(0);
        try (TestClient client = connect(leader, "operator", "operator-password")) {
            Response response = client.send(new Command.FetchRecords("impostor", 0, 0, 10, 0,
                                    LogSegment.FORMAT_VERSION, 0, ""));
            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertEquals(ErrorCode.NOT_AUTHORIZED, error.errorCode());
            assertTrue(error.message().contains("replicate"), error.message());
        }
        try (TestClient client = connect(leader, "app", "app-password")) {
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    assertInstanceOf(Response.Error.class,
                            client.send(new Command.FetchRecords("impostor", 0, 0, 10, 0,
                                    LogSegment.FORMAT_VERSION, 0, ""))).errorCode());
        }
    }

    @Test
    @DisplayName("a leader that has lost the replicas its write concern needs refuses writes")
    void writesAreRefusedWithoutReplicas() throws Exception {
        startLeader(1);
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));

        try (TestClient client = connect(leader, "app", "app-password")) {
            Response refused = client.send(put("one"));
            Response.Error error = assertInstanceOf(Response.Error.class, refused);
            assertEquals(ErrorCode.NOT_REPLICATED, error.errorCode());
            assertTrue(error.message().contains("0 are in contact"), error.message());
        }
        assertEquals(0, leaderManager.queueStats(ORDERS).orElseThrow().depth(),
                "a refused write must not have reached the queue");
    }

    @Test
    @DisplayName("a write concern of one is satisfied by a live follower")
    void writeConcernIsMetByALiveFollower() throws Exception {
        startLeader(1);
        startFollower();
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        awaitCaughtUp();

        try (TestClient client = connect(leader, "app", "app-password")) {
            Response accepted = client.send(put("one"));
            assertInstanceOf(Response.PutAccepted.class, accepted,
                    "a put with a replica in contact should be accepted: " + accepted);
        }
        awaitCaughtUp();
        assertEquals(1, followerManager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a write waiting for replicas does not block the thread its replica is served on")
    void writeConcernDoesNotBlockTheReplicasThread() throws Exception {
        // One broker thread, so the client's connection and the replica's connection are certainly
        // served by the same one. A write concern that waited by blocking would hold that thread and
        // the fetch it is waiting on could never be answered: every put would time out. This is the
        // test the first out-of-process demo of this layer produced, having failed exactly that way.
        startLeader(1, WriteAheadLog.Config.durable(), 1);
        startFollower();
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        awaitCaughtUp();

        try (TestClient client = connect(leader, "app", "app-password")) {
            for (int i = 0; i < 10; i++) {
                Response response = client.send(put("order-" + i));
                assertInstanceOf(Response.PutAccepted.class, response,
                        "put " + i + " should have been accepted: " + response);
            }
        }
        awaitCaughtUp();
        assertEquals(10, followerManager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a commit is held until its replicas have it, and refused if they never do")
    void aCommitIsNotAcknowledgedUntilItIsReplicated() throws Exception {
        // The write concern is a promise about a commit as much as about a put: a transaction
        // acknowledged by a leader that then failed over must be on the replica that takes over.
        // Both are answered through a continuation now, so the wait is chained on to the answer
        // rather than wrapped around a blocking write -- and this is what proves the chain is there.
        startLeader(1);
        startFollower();
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        awaitCaughtUp();

        try (TestClient client = connect(leader, "app", "app-password")) {
            // The broker holds an unreplicated write for ten seconds before giving up on it, so the
            // socket must outlast that or the test would be timing the socket instead.
            client.readTimeout(30_000);
            Response.TransactionBegun begun = assertInstanceOf(Response.TransactionBegun.class,
                    client.send(new Command.BeginTransaction()));
            assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(
                    ORDERS, (byte) 4, 0, begun.txnId(), Map.of(), "in-txn".getBytes())));

            // The replica stops fetching but is still inside its lease, so the commit is allowed to
            // be written and then has nobody to reach. That is the window the wait exists for; with
            // the lease expired instead, the commit would be refused before it was ever written.
            follower.close();
            follower = null;

            Response answer = client.send(new Command.CommitTransaction(begun.txnId()));

            Response.Error error = assertInstanceOf(Response.Error.class, answer,
                    "a commit that reached no replica must not be acknowledged: " + answer);
            assertEquals(ErrorCode.NOT_REPLICATED, error.errorCode());
            assertTrue(error.message().contains("did not reach the replicas"),
                    "the commit must have been written and then held, not refused before it was "
                            + "written; this says it was refused up front: " + error.message());
        }
    }

    @Test
    @DisplayName("promoting a follower makes it serve clients in a new epoch")
    void promotionMakesAFollowerServe() throws Exception {
        startLeader(0);
        startFollower();
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        leaderManager.put(ORDERS, "carried-over".getBytes());
        awaitCaughtUp();
        long epochBefore = followerManager.epoch();

        // The leader goes away, as it would in the failure this is for.
        leader.close();
        leader = null;

        try (TestClient client = connect(follower, "operator", "operator-password")) {
            Response response = client.send(new Command.Promote(false));
            Response.Promoted promoted = assertInstanceOf(Response.Promoted.class, response,
                    "promotion should have been allowed: " + response);
            assertEquals(epochBefore + 1, promoted.epoch());
        }

        assertEquals(ReplicationRole.LEADER, followerManager.role());
        try (TestClient client = connect(follower, "app", "app-password")) {
            assertInstanceOf(Response.PutAccepted.class, client.send(put("after-failover")));
            Response delivered = client.send(new Command.Get(ORDERS, 0));
            Response.Delivered first = assertInstanceOf(Response.Delivered.class, delivered);
            assertEquals("carried-over",
                    new String(first.body(), java.nio.charset.StandardCharsets.UTF_8),
                    "the message the old leader took should still be first in line");
        }
    }

    @Test
    @DisplayName("a follower that never reached its leader is not promoted without force")
    void promotionIsRefusedWhenItCannotTellWhetherItIsBehind() throws Exception {
        startLeader(0);
        int deadPort = leader.port();
        leader.close();
        leader = null;
        leaderManager.close();
        leaderManager = null;

        // Pointed at a port with nothing on it, so the follower has never heard a leader's position.
        startFollower(deadPort);

        try (TestClient client = connect(follower, "operator", "operator-password")) {
            Response refused = client.send(new Command.Promote(false));
            Response.Error error = assertInstanceOf(Response.Error.class, refused);
            assertEquals(ErrorCode.INVALID_ARGUMENT, error.errorCode());
            assertTrue(error.message().contains("never reached its leader"), error.message());

            Response forced = client.send(new Command.Promote(true));
            assertInstanceOf(Response.Promoted.class, forced,
                    "force should take over anyway: " + forced);
        }
        assertEquals(ReplicationRole.LEADER, followerManager.role());
    }

    @Test
    @DisplayName("a follower will not serve a replica of its own")
    void aFollowerDoesNotServeFetches() throws Exception {
        startLeader(0);
        startFollower();
        awaitCaughtUp();

        try (TestClient client = connect(follower, "replica", new String(SECRET))) {
            Response response = client.send(new Command.FetchRecords("replica-2", 0, 0, 10, 0,
                                    LogSegment.FORMAT_VERSION, 0, ""));
            assertEquals(ErrorCode.NOT_LEADER,
                    assertInstanceOf(Response.Error.class, response).errorCode());
        }
    }

    @Test
    @DisplayName("a replica below the pruned base is told where to start again, not refused")
    void prunedRecordsCannotBeShipped() throws Exception {
        // Small segments, so a prune actually removes files and moves the oldest sequence.
        startLeader(0, new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0));
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < 100; i++) {
            long id = leaderManager.put(ORDERS, ("churn-" + i).getBytes());
            leaderManager.get(ORDERS);
            leaderManager.acknowledge(ORDERS, id, com.relaymq.core.wal.LogRecord.AUTOCOMMIT);
        }
        leaderManager.pruneLog();
        assertTrue(leaderManager.oldestSequence() > 0, "the prune should have moved the oldest record");

        try (TestClient client = connect(leader, "replica", new String(SECRET))) {
            Response response = client.send(new Command.FetchRecords("replica-1", 0, 0, 10, 0,
                                    LogSegment.FORMAT_VERSION, 0, ""));

            // This was an INVALID_ARGUMENT error until reseeding existed, and the message told an
            // operator to copy the leader's data directory by hand. The records are just as gone as
            // they were; what has changed is that the answer is an instruction the replica can carry
            // out rather than a complaint somebody has to read.
            Response.Reseed instruction = assertInstanceOf(Response.Reseed.class, response,
                    "a replica that cannot be served should be told where to start again: " + response);
            assertEquals(leaderManager.oldestSequence(), instruction.baseSequence(),
                    "and the place to start again is where this log now begins");
            assertEquals(leaderManager.epochAt(leaderManager.oldestSequence()),
                    instruction.baseEpoch(),
                    "with the epoch of that record, which becomes the replica's floor -- the thing "
                            + "standing in for the pruned records that would otherwise say");
            assertEquals(leaderManager.epoch(), instruction.epoch(),
                    "and the leadership asking, so a replica can refuse a superseded one");
            assertEquals(leaderManager.nextSequence(), instruction.leaderNextSequence());
        }
    }

    @Test
    @DisplayName("a parked fetch answers as soon as the leader writes something")
    void aParkedFetchIsWokenByAWrite() throws Exception {
        startLeader(0);
        leaderManager.defineQueue(QueueConfig.persistent(ORDERS));

        try (TestClient client = connect(leader, "replica", new String(SECRET))) {
            long caughtUp = leaderManager.nextSequence();
            int correlation = client.sendWithoutWaiting(
                    new Command.FetchRecords("replica-1", caughtUp, leaderManager.lastEpoch(),
                            10, 5_000, LogSegment.FORMAT_VERSION, 0, ""));

            // The fetch is parked: there is nothing at that sequence yet. Give it a moment to park,
            // then write, and the answer should come back long before the five-second wait.
            Thread.sleep(200);
            assertEquals(1, leader.parkedFetches(), "the fetch should be parked");
            long start = System.currentTimeMillis();
            leaderManager.put(ORDERS, "wake-up".getBytes());

            TestClient.Received received = client.receive();
            assertEquals(correlation, received.correlationId());
            Response response = received.response();
            long waited = System.currentTimeMillis() - start;
            Response.Records records = assertInstanceOf(Response.Records.class, response);
            assertFalse(records.records().isEmpty(), "the parked fetch should return the new record");
            assertTrue(waited < 4_000, "the write should have woken it, but it waited " + waited + "ms");
        }
    }
}
