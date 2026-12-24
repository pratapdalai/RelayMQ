package com.infymq.server;

import com.infymq.core.QueueManager;
import com.infymq.core.ReplicationRole;
import com.infymq.core.queue.QueueConfig;
import com.infymq.core.wal.WriteAheadLog;
import com.infymq.protocol.Command;
import com.infymq.protocol.Credentials;
import com.infymq.protocol.ErrorCode;
import com.infymq.protocol.Protocol;
import com.infymq.protocol.Response;
import com.infymq.server.replication.ReplicationConfig;
import com.infymq.server.security.AccessPolicy;
import com.infymq.server.security.PasswordFileAuthenticator;
import com.infymq.server.security.PasswordHash;
import com.infymq.server.security.Permission;
import com.infymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Three real brokers in one JVM, electing their own leader over real sockets.
 *
 * <p>Nothing here is simulated. Each broker has its own data directory, its own listener and its own
 * consensus thread, and they find each other the way they would on three machines. A test double for
 * the network would be a test of what this code's author believed about elections, which is precisely
 * the thing a consensus implementation must not be checked against.
 *
 * <h2>What these tests are for</h2>
 *
 * <p>One property above all: <b>never two leaders in one epoch</b>. Everything else here — failover,
 * the vote restriction, pre-votes — is machinery in service of that, and each test says which part it
 * is checking. The suite runs with short timeouts so an election takes a second rather than a minute;
 * the arithmetic is the same at any scale.
 */
class ClusterElectionTest {

    /** Low on purpose: these brokers authenticate on every fetch and every vote. */
    private static final int FAST = 10_000;

    private static final String ORDERS = "ORDERS";
    private static final char[] SECRET = "replica-password".toCharArray();

    private static final Duration ELECTION_TIMEOUT = Duration.ofMillis(600);
    private static final Duration FETCH_WAIT = Duration.ofMillis(150);

    @TempDir
    Path tempDir;

    private SecurityConfig security;
    private List<ReplicationConfig.Peer> peers;

    /** Brokers by id, in the order they were started, so shutdown is deterministic. */
    private final Map<String, Broker> brokers = new LinkedHashMap<>();

    /** One member of the cluster. */
    private record Broker(String id, QueueManager manager, InfyMqServer server) {
    }

    @BeforeEach
    void buildCluster() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "replica:" + PasswordHash.hash(SECRET.clone(), FAST) + ":replica",
                "operator:" + PasswordHash.hash("operator-password".toCharArray(), FAST) + ":operator",
                "app:" + PasswordHash.hash("app-password".toCharArray(), FAST) + ":app",
                ""), StandardCharsets.UTF_8);

        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("replica", Protocol.BROKER_TARGET, Permission.REPLICATE),
                AccessPolicy.rule("operator", Protocol.BROKER_TARGET,
                        Permission.ADMIN, Permission.BROWSE),
                AccessPolicy.rule("operator", "*", Permission.ADMIN, Permission.BROWSE, Permission.PUT),
                AccessPolicy.rule("app", "*", Permission.PUT, Permission.CONSUME, Permission.BROWSE)));

        security = new SecurityConfig(PasswordFileAuthenticator.load(users), policy, null, true);

        // Ports reserved up front: every member needs the whole list before any of them starts, since
        // a broker that left itself out would compute a different majority from the rest.
        List<ReplicationConfig.Peer> members = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            try (ServerSocket probe = new ServerSocket(0)) {
                members.add(new ReplicationConfig.Peer("broker-" + i, "127.0.0.1",
                        probe.getLocalPort()));
            }
        }
        peers = List.copyOf(members);
    }

    @AfterEach
    void stopCluster() {
        for (Broker broker : new ArrayList<>(brokers.values())) {
            close(broker);
        }
        brokers.clear();
    }

    // ----------------------------------------------------------------------------------------
    // Running a cluster
    // ----------------------------------------------------------------------------------------

    private ReplicationConfig configFor(String id) {
        return ReplicationConfig.cluster(id, peers)
                .withCredentials("replica", SECRET.clone())
                .withElectionTimeout(ELECTION_TIMEOUT)
                .withFetchWait(FETCH_WAIT)
                .withRetryDelay(Duration.ofMillis(50))
                .withLeaseTimeout(Duration.ofSeconds(2));
    }

    private Broker start(String id) throws Exception {
        ReplicationConfig replication = configFor(id);
        QueueManager manager = QueueManager.open(tempDir.resolve(id), WriteAheadLog.Config.durable(),
                Clock.systemUTC(), ReplicationRole.FOLLOWER);
        InfyMqServer server = InfyMqServer.start(manager, ServerConfig.ephemeral()
                .withPort(portOf(id))
                .withBrokerThreads(4)
                .withSecurity(security)
                .withReplication(replication));
        Broker broker = new Broker(id, manager, server);
        brokers.put(id, broker);
        return broker;
    }

    private void startAll() throws Exception {
        for (ReplicationConfig.Peer peer : peers) {
            start(peer.id());
        }
    }

    private int portOf(String id) {
        return peers.stream().filter(peer -> peer.id().equals(id)).findFirst().orElseThrow().port();
    }

    private void close(Broker broker) {
        brokers.remove(broker.id());
        broker.server().close();
        try {
            broker.manager().close();
        } catch (IOException e) {
            throw new AssertionError("could not close " + broker.id(), e);
        }
    }

    /** Stops a broker the way a machine failing stops one: no shutdown, nothing forced on the way out. */
    private void kill(Broker broker) {
        brokers.remove(broker.id());
        broker.server().close();
        try {
            broker.manager().stopAbruptly();
        } catch (IOException e) {
            throw new AssertionError("could not stop " + broker.id(), e);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Waiting
    // ----------------------------------------------------------------------------------------

    /** Waits until exactly one broker considers itself the leader, and returns it. */
    private Broker awaitLeader() throws Exception {
        return awaitLeader(15_000);
    }

    private Broker awaitLeader(long timeoutMillis) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        List<String> leaders = List.of();
        while (System.currentTimeMillis() < deadline) {
            leaders = brokers.values().stream()
                    .filter(broker -> broker.manager().role() == ReplicationRole.LEADER)
                    .map(Broker::id)
                    .toList();
            if (leaders.size() == 1) {
                return brokers.get(leaders.get(0));
            }
            if (leaders.size() > 1) {
                assertAtMostOneLeaderPerEpoch();
            }
            Thread.sleep(25);
        }
        throw new AssertionError("no single leader emerged within " + timeoutMillis
                + "ms; leaders were " + leaders + ", states " + states());
    }

    private String states() {
        StringBuilder text = new StringBuilder();
        for (Broker broker : brokers.values()) {
            QueueManager.ReplicationState state = broker.manager().replicationState();
            text.append(broker.id()).append('=').append(state.role()).append("@epoch")
                    .append(state.epoch()).append("/seq").append(state.nextSequence()).append(' ');
        }
        return text.toString().strip();
    }

    /**
     * The invariant, checked wherever two brokers could both think they lead.
     *
     * <p>Two leaders at once is tolerable for the instant it takes a superseded one to notice; two
     * leaders <em>in the same epoch</em> never is, because their logs would both grow at the same
     * sequences and could not be reconciled afterwards.
     */
    private void assertAtMostOneLeaderPerEpoch() {
        Map<Long, String> leaderByEpoch = new LinkedHashMap<>();
        for (Broker broker : brokers.values()) {
            QueueManager.ReplicationState state = broker.manager().replicationState();
            if (state.role() != ReplicationRole.LEADER) {
                continue;
            }
            String other = leaderByEpoch.put(state.epoch(), broker.id());
            if (other != null) {
                throw new AssertionError("two leaders in epoch " + state.epoch() + ": "
                        + other + " and " + broker.id());
            }
        }
    }

    /**
     * Waits until the leader can actually acknowledge a write.
     *
     * <p>A broker that has just won an election leads, but holds no replica positions: it discarded
     * whatever it knew while it was following somebody else, because those positions said nothing
     * about what it had sent. Until each replica has fetched once, a write cannot be shown to have
     * reached a majority and is refused. Winning and being able to serve are two moments, and tests
     * that conflated them were the first thing this suite found.
     */
    private void awaitAcceptingWrites(Broker leader) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        try (TestClient client = connect(leader, "operator", "operator-password")) {
            while (System.currentTimeMillis() < deadline) {
                Response response = client.send(new Command.ReplicationStatus());
                if (response instanceof Response.Replication state && state.acceptingWrites()) {
                    return;
                }
                Thread.sleep(25);
            }
        }
        throw new AssertionError(leader.id() + " never became able to acknowledge a write; "
                + states());
    }

    /**
     * Waits until every follower can name the leader.
     *
     * <p>A separate wait from {@link #awaitAcceptingWrites}, and the difference is the point: a
     * majority of three is the leader and one other, so the leader can serve clients while the third
     * broker is still finding its way. Both are true states of a healthy cluster and a test must say
     * which one it is waiting for.
     */
    private void awaitFollowersKnowLeader(Broker leader) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            boolean all = brokers.values().stream()
                    .filter(broker -> broker != leader)
                    .allMatch(broker ->
                            leader.id().equals(broker.manager().replicationState().leaderId()));
            if (all) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("not every follower found " + leader.id() + "; " + states());
    }

    private void awaitCaughtUp(Broker leader, Broker follower) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            if (follower.manager().nextSequence() >= leader.manager().nextSequence()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError(follower.id() + " stopped at "
                + follower.manager().nextSequence() + " and never reached " + leader.id() + "'s "
                + leader.manager().nextSequence());
    }

    // ----------------------------------------------------------------------------------------
    // Talking to a broker
    // ----------------------------------------------------------------------------------------

    private TestClient connect(Broker broker, String user, String password) throws IOException {
        TestClient client = TestClient.open("127.0.0.1", broker.server().port());
        Response response = client.send(new Command.Connect(Protocol.VERSION, user + "-client",
                new Credentials.Password(user, password.toCharArray())));
        assertInstanceOf(Response.Connected.class, response, "handshake: " + response);
        return client;
    }

    private static Command.Put put(String body) {
        return new Command.Put(ORDERS, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(),
                body.getBytes(StandardCharsets.UTF_8));
    }

    /** Puts through the leader, retrying while the cluster settles. A refusal is not a failure here. */
    private void putThroughLeader(Broker leader, String body) throws Exception {
        try (TestClient client = connect(leader, "app", "app-password")) {
            Response response = client.send(put(body));
            assertInstanceOf(Response.PutAccepted.class, response,
                    "put on the leader " + leader.id() + ": " + response);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Tests
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("three brokers started together elect exactly one leader")
    void aClusterElectsALeader() throws Exception {
        startAll();

        Broker leader = awaitLeader();

        assertAtMostOneLeaderPerEpoch();
        assertTrue(leader.manager().epoch() >= 1, "the leader holds an epoch it won");
        for (Broker broker : brokers.values()) {
            if (broker != leader) {
                assertEquals(ReplicationRole.FOLLOWER, broker.manager().role(),
                        broker.id() + " should be following " + leader.id());
            }
        }
    }

    @Test
    @DisplayName("the elected leader serves clients and the others refuse them")
    void onlyTheLeaderServes() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        awaitAcceptingWrites(leader);

        try (TestClient client = connect(leader, "operator", "operator-password")) {
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    ORDERS, true, 5, null, 30_000)));
        }
        putThroughLeader(leader, "through-the-leader");
        awaitFollowersKnowLeader(leader);

        for (Broker broker : brokers.values()) {
            if (broker == leader) {
                continue;
            }
            try (TestClient client = connect(broker, "app", "app-password")) {
                Response.Error error = assertInstanceOf(Response.Error.class, client.send(put("no")));
                assertEquals(ErrorCode.NOT_LEADER, error.errorCode());
                assertTrue(error.message().contains(leader.id()),
                        broker.id() + " should name the leader: " + error.message());
            }
        }
    }

    @Test
    @DisplayName("killing the leader elects another, with no operator and no lost message")
    void aKilledLeaderIsReplacedAutomatically() throws Exception {
        startAll();
        Broker first = awaitLeader();
        awaitAcceptingWrites(first);

        try (TestClient client = connect(first, "operator", "operator-password")) {
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    ORDERS, true, 5, null, 30_000)));
        }
        putThroughLeader(first, "written-before-the-failure");
        // Acknowledged means a majority holds it, so every survivor of a single failure has it.
        for (Broker broker : brokers.values()) {
            if (broker != first) {
                awaitCaughtUp(first, broker);
            }
        }

        long epochBefore = first.manager().epoch();
        kill(first);

        Broker second = awaitLeader();
        awaitAcceptingWrites(second);

        assertNotEquals(first.id(), second.id());
        assertTrue(second.manager().epoch() > epochBefore,
                "the new leader must hold a later epoch than the one it replaced");
        assertAtMostOneLeaderPerEpoch();

        // The message written through the dead leader is still there, and still consumable.
        try (TestClient client = connect(second, "app", "app-password")) {
            Response delivered = client.send(new Command.Get(ORDERS, 2_000));
            Response.Delivered message = assertInstanceOf(Response.Delivered.class, delivered,
                    "the message should have survived the failover: " + delivered);
            assertEquals("written-before-the-failure",
                    new String(message.body(), StandardCharsets.UTF_8));
        }
        putThroughLeader(second, "written-after-the-failure");
    }

    @Test
    @DisplayName("a cluster reduced to a minority elects nobody and accepts nothing")
    void aMinorityCannotElect() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        try (TestClient client = connect(leader, "operator", "operator-password")) {
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    ORDERS, true, 5, null, 30_000)));
        }
        for (Broker broker : brokers.values()) {
            if (broker != leader) {
                awaitCaughtUp(leader, broker);
            }
        }

        // Two of three gone: the survivor cannot reach a majority, so it must not take over. A
        // cluster that elected on a minority could elect two leaders in two partitions.
        List<Broker> doomed = brokers.values().stream().filter(broker -> broker != leader).toList();
        kill(doomed.get(0));
        kill(leader);

        Broker survivor = brokers.values().iterator().next();
        Thread.sleep(ELECTION_TIMEOUT.toMillis() * 6);

        assertEquals(ReplicationRole.FOLLOWER, survivor.manager().role(),
                "one of three must not make itself leader; " + states());
        try (TestClient client = connect(survivor, "app", "app-password")) {
            assertEquals(ErrorCode.NOT_LEADER,
                    assertInstanceOf(Response.Error.class, client.send(put("no"))).errorCode());
        }
    }

    @Test
    @DisplayName("a broker whose log is behind is refused the vote it asks for")
    void aBrokerBehindCannotWinAVote() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        awaitAcceptingWrites(leader);
        try (TestClient client = connect(leader, "operator", "operator-password")) {
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    ORDERS, true, 5, null, 30_000)));
        }
        putThroughLeader(leader, "one");
        for (Broker broker : brokers.values()) {
            if (broker != leader) {
                awaitCaughtUp(leader, broker);
            }
        }

        // Asked in the name of a real member, from a log that is plainly behind: epoch 0 at sequence
        // 0 is an empty log. The rule being checked is the one the whole guarantee rests on.
        Broker voter = brokers.values().stream().filter(b -> b != leader).findFirst().orElseThrow();
        try (TestClient client = connect(voter, "replica", new String(SECRET))) {
            Response response = client.send(new Command.RequestVote(
                    leaderlessMember(leader, voter), voter.manager().epoch() + 5, 0L, 0L, false));
            Response.Vote vote = assertInstanceOf(Response.Vote.class, response);
            assertFalse(vote.granted(),
                    "a candidate with an empty log must not be voted for: " + vote.reason());
            assertTrue(vote.reason().contains("behind"), vote.reason());
        }

        // And having refused, the voter has not moved to the epoch it was offered: a refused vote
        // must not let a candidate drag the cluster forward.
        assertTrue(voter.manager().epoch() <= leader.manager().epoch(),
                "a refused vote must not advance the voter's epoch");
    }

    @Test
    @DisplayName("a pre-vote from a broker whose leader is alive is refused, so nobody is disturbed")
    void aPreVoteIsRefusedWhileALeaderIsAlive() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        Broker voter = brokers.values().stream().filter(b -> b != leader).findFirst().orElseThrow();
        long epochBefore = voter.manager().epoch();

        try (TestClient client = connect(voter, "replica", new String(SECRET))) {
            QueueManager.LogPosition position = voter.manager().logPosition();
            Response response = client.send(new Command.RequestVote(
                    leaderlessMember(leader, voter), epochBefore + 1,
                    position.nextSequence(), position.lastEpoch(), true));
            Response.Vote vote = assertInstanceOf(Response.Vote.class, response);
            assertFalse(vote.granted(),
                    "a broker in contact with its leader must refuse a pre-vote: " + vote.reason());
            assertTrue(vote.reason().contains("heard from leader"), vote.reason());
        }

        assertEquals(epochBefore, voter.manager().epoch(),
                "a pre-vote must move nobody's epoch, which is the whole reason it exists");
        assertEquals(ReplicationRole.LEADER, leader.manager().role(),
                "the leader must still be leading");
    }

    @Test
    @DisplayName("a vote is remembered across a restart, so it cannot be given twice")
    void aVoteSurvivesARestart() throws Exception {
        Broker broker = start("broker-1");
        // On its own it cannot win anything, which is what makes it a quiet place to test a vote.
        try (TestClient client = connect(broker, "replica", new String(SECRET))) {
            Response response = client.send(
                    new Command.RequestVote("broker-2", 9L, 0L, 0L, false));
            assertTrue(assertInstanceOf(Response.Vote.class, response).granted(),
                    "an empty log cannot refuse an empty candidate");
        }
        assertEquals("broker-2", broker.manager().votedFor());
        close(broker);

        Broker restarted = start("broker-1");

        assertEquals(9L, restarted.manager().epoch(),
                "the epoch it voted in must come back with it");
        assertEquals("broker-2", restarted.manager().votedFor(),
                "the vote must come back with it, or it could be given again");
        try (TestClient client = connect(restarted, "replica", new String(SECRET))) {
            Response response = client.send(
                    new Command.RequestVote("broker-3", 9L, 0L, 0L, false));
            Response.Vote vote = assertInstanceOf(Response.Vote.class, response);
            assertFalse(vote.granted(), "a second vote in epoch 9 must be refused");
            assertTrue(vote.reason().contains("already voted"), vote.reason());
        }
    }

    @Test
    @DisplayName("a restarted broker rejoins and catches up without being told who leads")
    void aRestartedBrokerRejoins() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        try (TestClient client = connect(leader, "operator", "operator-password")) {
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    ORDERS, true, 5, null, 30_000)));
        }

        awaitAcceptingWrites(leader);
        Broker away = brokers.values().stream().filter(b -> b != leader).findFirst().orElseThrow();
        close(away);

        // Written while it was away, so catching up is something it has to do rather than something
        // it happens to have done.
        putThroughLeader(leader, "written-while-away");

        Broker back = start(away.id());
        awaitCaughtUp(leader, back);

        assertEquals(ReplicationRole.FOLLOWER, back.manager().role());
        assertEquals(leader.manager().nextSequence(), back.manager().nextSequence());
        assertEquals(leader.id(), back.manager().replicationState().leaderId(),
                "it should have found the leader by asking, with nobody announcing anything");
    }

    @Test
    @DisplayName("a broker busy replicating still shuts down without damaging its log")
    void aBusyBrokerClosesCleanly() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        awaitAcceptingWrites(leader);
        try (TestClient client = connect(leader, "operator", "operator-password")) {
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    ORDERS, true, 5, null, 30_000)));
        }
        awaitFollowersKnowLeader(leader);

        Broker busy = brokers.values().stream().filter(b -> b != leader).findFirst().orElseThrow();

        // Writes still arriving as the broker is closed, so its consensus thread is somewhere inside
        // appending and forcing them. Stopping such a thread with Thread.interrupt() closes the
        // log's FileChannel — Java closes an interruptible channel when the thread in it is
        // interrupted — and the broker then cannot force its own log on the way out. That is a
        // destroyed log, not an untidy shutdown, and a stress run of this suite is what found it.
        Thread writer = new Thread(() -> {
            try (TestClient client = connect(leader, "app", "app-password")) {
                for (int i = 0; i < 200; i++) {
                    client.send(put("while-closing-" + i));
                }
            } catch (IOException e) {
                // The leader going away mid-write is not what this test is about.
            }
        }, "cluster-test-writer");
        writer.setDaemon(true);
        writer.start();
        Thread.sleep(150);

        close(busy);
        writer.join(5_000);

        // Reopening is the real proof: a log whose channel was closed under it does not come back.
        Broker reopened = start(busy.id());
        assertTrue(reopened.manager().recoveryReport().recordsReplayed() > 0,
                "the log should have survived and replayed");
        awaitCaughtUp(leader, reopened);
    }

    @Test
    @DisplayName("replication status reports the cluster, its majority and this broker's vote")
    void statusReportsTheCluster() throws Exception {
        startAll();
        Broker leader = awaitLeader();
        awaitAcceptingWrites(leader);

        try (TestClient client = connect(leader, "operator", "operator-password")) {
            Response response = client.send(new Command.ReplicationStatus());
            Response.Replication state = assertInstanceOf(Response.Replication.class, response);
            assertEquals("leader", state.role());
            assertEquals("leader", state.state());
            assertEquals(3, state.clusterSize());
            assertEquals(2, state.quorum());
            assertEquals(1, state.minimumReplicas(), "a majority of three is the leader and one more");
            assertEquals(leader.id(), state.votedFor(), "a leader voted for itself");
            assertTrue(state.lastEpoch() > 0);
        }
    }

    /** The id of a cluster member that is neither of these two, for a vote asked in its name. */
    private String leaderlessMember(Broker leader, Broker voter) {
        Optional<ReplicationConfig.Peer> other = peers.stream()
                .filter(peer -> !peer.id().equals(leader.id()) && !peer.id().equals(voter.id()))
                .findFirst();
        return other.orElseThrow().id();
    }
}
