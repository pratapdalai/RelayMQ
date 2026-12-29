package com.relaymq.server;

import com.relaymq.core.Membership;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A replica catching itself up when the leader has pruned past it.
 *
 * <p>The situation these tests build is the ordinary one that used to be fatal. A replica goes down.
 * The cluster carries on without it, because two of three is still a majority, and in carrying on it
 * acknowledges and prunes away the very records that replica would have needed. When it comes back
 * it asks for a record that no longer exists anywhere, and until this milestone the leader refused
 * it and told an operator to stop the broker, empty its data directory and copy the leader's by hand.
 *
 * <p>So what is being tested is not a new feature so much as the removal of a manual step. The
 * claims: a replica pruned past rejoins by itself; a broker added to a cluster that has already
 * pruned catches up and counts towards the majority; and a stale leader cannot use the same
 * instruction to destroy a healthy replica's log.
 *
 * <p>Segments are deliberately tiny. Pruning drops whole segments, so a realistic segment size would
 * mean writing tens of megabytes through a socket to observe one deletion.
 */
class ClusterReseedTest {

    private static final char[] SECRET = "replica-secret".toCharArray();

    /** Enough PBKDF2 to be the real algorithm and few enough rounds to run in a test. */
    private static final int FAST = 10_000;

    private static final String ORDERS = "ORDERS";

    private static final Duration ELECTION_TIMEOUT = Duration.ofMillis(1_500);

    private static final Duration FETCH_WAIT = Duration.ofMillis(150);

    /** Small enough that a few hundred messages make segments a prune can actually drop. */
    private static final WriteAheadLog.Config SMALL_SEGMENTS =
            new WriteAheadLog.Config(SyncPolicy.ALWAYS, 4_096, 0);

    @TempDir
    Path tempDir;

    private SecurityConfig security;

    private List<ReplicationConfig.Peer> addresses;

    private final Map<String, Broker> brokers = new LinkedHashMap<>();

    private record Broker(String id, QueueManager manager, RelayMqServer server) {
    }

    @BeforeEach
    void buildCluster() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "replica:" + PasswordHash.hash(SECRET.clone(), FAST) + ":replica",
                "operator:" + PasswordHash.hash("operator-password".toCharArray(), FAST) + ":operator",
                ""), StandardCharsets.UTF_8);

        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("replica", Protocol.BROKER_TARGET, Permission.REPLICATE),
                AccessPolicy.rule("operator", Protocol.BROKER_TARGET,
                        Permission.ADMIN, Permission.BROWSE),
                AccessPolicy.rule("operator", "*", Permission.ADMIN, Permission.BROWSE,
                        Permission.PUT)));
        security = new SecurityConfig(PasswordFileAuthenticator.load(users), policy, null, true);

        List<ReplicationConfig.Peer> reserved = new ArrayList<>();
        for (int i = 1; i <= 4; i++) {
            reserved.add(new ReplicationConfig.Peer("broker-" + i, "127.0.0.1",
                    TestPorts.next()));
        }
        addresses = List.copyOf(reserved);
    }

    @AfterEach
    void stopCluster() {
        for (Broker broker : new ArrayList<>(brokers.values())) {
            close(broker);
        }
        brokers.clear();
    }

    // ----------------------------------------------------------------------------------------
    // Running brokers
    // ----------------------------------------------------------------------------------------

    private List<ReplicationConfig.Peer> founders() {
        return addresses.subList(0, 3);
    }

    private ReplicationConfig.Peer address(String id) {
        return addresses.stream().filter(peer -> peer.id().equals(id)).findFirst().orElseThrow();
    }

    private Broker startFounder(String id) throws Exception {
        return start(id, ReplicationConfig.cluster(id, founders()));
    }

    private Broker startJoiner(String id) throws Exception {
        return start(id, ReplicationConfig.joining(id, seedsExcluding(id)));
    }

    /** Every founder but this one, because a joiner lists the cluster it is asking, not itself. */
    private List<ReplicationConfig.Peer> seedsExcluding(String id) {
        return founders().stream().filter(peer -> !peer.id().equals(id)).toList();
    }

    private Broker start(String id, ReplicationConfig replication) throws Exception {
        ReplicationConfig configured = replication
                .withCredentials("replica", SECRET.clone())
                .withElectionTimeout(ELECTION_TIMEOUT)
                .withFetchWait(FETCH_WAIT)
                .withRetryDelay(Duration.ofMillis(50))
                .withLeaseTimeout(Duration.ofSeconds(2));
        QueueManager manager = QueueManager.open(tempDir.resolve(id), SMALL_SEGMENTS,
                Clock.systemUTC(), ReplicationRole.FOLLOWER);
        RelayMqServer server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withPort(address(id).port())
                .withBrokerThreads(4)
                .withSecurity(security)
                .withReplication(configured));
        Broker broker = new Broker(id, manager, server);
        brokers.put(id, broker);
        return broker;
    }

    private void startFounders() throws Exception {
        for (ReplicationConfig.Peer peer : founders()) {
            startFounder(peer.id());
        }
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

    /** Stops a broker as a machine failure would, leaving its data directory to be restarted on. */
    private void kill(Broker broker) {
        brokers.remove(broker.id());
        broker.server().close();
        try {
            broker.manager().stopAbruptly();
        } catch (IOException e) {
            throw new AssertionError("could not kill " + broker.id(), e);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Waiting
    // ----------------------------------------------------------------------------------------

    private Broker currentLeader() {
        List<Broker> leaders = brokers.values().stream()
                .filter(broker -> broker.manager().role() == ReplicationRole.LEADER)
                .toList();
        return leaders.size() == 1 ? leaders.get(0) : null;
    }

    /**
     * Waits until one broker leads, every other broker is following it with everything it holds,
     * and it is accepting writes; and says which broker that is.
     *
     * <p>This used to wait for a leader that accepts writes and nothing more. A leader accepts
     * writes with ONE follower in contact, which is a majority of three and says nothing about the
     * third. Three of these tests then stop a follower and go on to work the leader hard, and the
     * leader keeps the lead only if the follower that is left is already following it. Stop the one
     * that was in contact while the other is still finding out who won the election, and the leader
     * has nobody inside its lease; if the other takes a few seconds more, the leader stands down,
     * correctly, and the test's next call on it is refused: "this broker is a follower and cannot
     * deliver a message; it does not currently know which broker is the leader". A Windows runner
     * reported that refusal from the middle of {@link #fillAndPrune}. The runner's log could not be
     * read, so how its leader came to go is an inference. What was measured is that a leader
     * started with only two of the three founders stood down 4.8 seconds after its follower was
     * stopped, and refused the next call the same way.
     *
     * <p>So every test starts from a cluster that has settled. Following is judged from the
     * follower's side -- the leader's epoch, the leader's name, and a log at least as long -- since
     * a follower holds its leader's {@code EpochBegin} only by having fetched it from that leader.
     */
    private Broker awaitSettledCluster() throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null && everyOtherBrokerFollows(leader) && acceptsWrites(leader)) {
                return leader;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("the brokers never settled on one leader that every other was "
                + "following and that could acknowledge a write; " + states());
    }

    private boolean everyOtherBrokerFollows(Broker leader) {
        QueueManager.ReplicationState leading = leader.manager().replicationState();
        for (Broker broker : brokers.values()) {
            if (broker == leader) {
                continue;
            }
            QueueManager.ReplicationState state = broker.manager().replicationState();
            if (state.role() != ReplicationRole.FOLLOWER
                    || state.epoch() != leading.epoch()
                    || !leader.id().equals(state.leaderId())
                    || state.nextSequence() < leading.nextSequence()) {
                return false;
            }
        }
        return true;
    }

    private boolean acceptsWrites(Broker leader) {
        try (TestClient client = connect(leader)) {
            Response response = client.send(new Command.ReplicationStatus());
            return response instanceof Response.Replication state && state.acceptingWrites();
        } catch (IOException e) {
            // It stopped leading, or stopped answering, while being asked.
            return false;
        }
    }

    private void awaitTrue(java.util.function.BooleanSupplier condition, String what)
            throws Exception {
        long deadline = System.currentTimeMillis() + 40_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError(what + "; " + states());
    }

    /** Waits until this broker holds exactly what the leader holds, from the same base. */
    private void awaitCaughtUpWith(Broker leader, Broker replica) throws Exception {
        awaitTrue(() -> {
            try {
                return replica.manager().nextSequence() == leader.manager().nextSequence()
                        && replica.manager().oldestSequence() == leader.manager().oldestSequence();
            } catch (IOException e) {
                return false;
            }
        }, replica.id() + " never caught up with " + leader.id());
    }

    private String states() {
        StringBuilder text = new StringBuilder();
        for (Broker broker : brokers.values()) {
            QueueManager.ReplicationState state = broker.manager().replicationState();
            text.append(broker.id()).append('=').append(state.role()).append("@epoch")
                    .append(state.epoch()).append("/seq").append(state.nextSequence());
            try {
                text.append("/from").append(broker.manager().oldestSequence());
            } catch (IOException e) {
                text.append("/from?");
            }
            text.append(' ');
        }
        return text.toString().strip();
    }

    // ----------------------------------------------------------------------------------------
    // Talking to a broker
    // ----------------------------------------------------------------------------------------

    private TestClient connect(Broker broker) throws IOException {
        TestClient client = TestClient.open("127.0.0.1", broker.server().port());
        Response response = client.send(new Command.Connect(Protocol.VERSION, "operator-client",
                new Credentials.Password("operator", "operator-password".toCharArray())));
        assertInstanceOf(Response.Connected.class, response, "handshake: " + response);
        return client;
    }

    private Response.Membership changeThroughLeader(Command.ChangeMembership change)
            throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null) {
                try (TestClient client = connect(leader)) {
                    client.readTimeout((int) ELECTION_TIMEOUT.toMillis() * 20);
                    Response response = client.send(change);
                    return assertInstanceOf(Response.Membership.class, response,
                            "a membership change answers with a membership, refused or not: "
                                    + response);
                } catch (IOException e) {
                    throw new AssertionError("the leader did not answer the membership change: "
                            + e + "; " + states(), e);
                }
            }
            Thread.sleep(25);
        }
        throw new AssertionError("no leader to send the membership change to; " + states());
    }

    /**
     * Writes and acknowledges enough traffic on the leader to fill segments, then prunes.
     *
     * <p>Driven on the leader's own queue manager rather than through a socket, because what the
     * test needs is records in the leader's log and nothing about the client path is under test
     * here. Each message is consumed and acknowledged, so every record becomes redundant and the
     * prune horizon moves past all of them.
     *
     * @return the sequence the leader's log begins at afterwards
     */
    private long fillAndPrune(Broker leader, int messages) throws IOException {
        QueueManager manager = leader.manager();
        if (manager.queueStats(ORDERS).isEmpty()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
        }
        for (int i = 0; i < messages; i++) {
            manager.put(ORDERS, ("churn-" + i).getBytes(StandardCharsets.UTF_8));
            Message delivered = manager.get(ORDERS).orElseThrow();
            manager.acknowledge(ORDERS, delivered.id());
        }
        QueueManager.PruneReport report = manager.pruneLog();
        assertTrue(report.segmentsRemoved() > 0,
                "the test needs a real prune; " + report.segmentsRemaining() + " segment(s) remain");
        long base = manager.oldestSequence();
        assertTrue(base > 0, "and a leader whose log no longer starts at zero");
        return base;
    }

    // ----------------------------------------------------------------------------------------
    // The tests
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a replica the leader pruned past rejoins without an operator touching it")
    void aReplicaPrunedPastRejoinsByItself() throws Exception {
        startFounders();
        Broker leader = awaitSettledCluster();

        // The replica goes down. Whichever one is not leading will do; the cluster keeps its majority.
        Broker casualty = brokers.values().stream()
                .filter(broker -> !broker.id().equals(leader.id()))
                .findFirst().orElseThrow();
        String casualtyId = casualty.id();
        // Read here and not from the broker that comes back, which may have been reseeded before a
        // test could ask it.
        long reached = casualty.manager().nextSequence();
        kill(casualty);

        long base = fillAndPrune(leader, 400);
        long had = brokers.get(leader.id()).manager().nextSequence();

        // Back it comes, asking for a record that exists nowhere any more.
        Broker restarted = startFounder(casualtyId);
        assertTrue(reached < base,
                "the test only means something if the replica is below the leader's base: it was at "
                        + reached + " and the leader starts at " + base);

        awaitCaughtUpWith(leader, restarted);

        assertEquals(base, restarted.manager().oldestSequence(),
                "it renumbered its log to the leader's base rather than keeping its own numbering");
        assertTrue(restarted.manager().nextSequence() >= had,
                "and holds everything the leader holds");
    }

    @Test
    @DisplayName("a reseeded replica holds the messages, not just the sequence numbers")
    void aReseededReplicaHoldsTheMessages() throws Exception {
        startFounders();
        Broker leader = awaitSettledCluster();
        Broker casualty = brokers.values().stream()
                .filter(broker -> !broker.id().equals(leader.id()))
                .findFirst().orElseThrow();
        String casualtyId = casualty.id();
        kill(casualty);

        fillAndPrune(leader, 400);
        // Written after the prune, so it survives in the leader's log and must reach the replica.
        leader.manager().put(ORDERS, "the-one-that-matters".getBytes(StandardCharsets.UTF_8));

        Broker restarted = startFounder(casualtyId);
        awaitCaughtUpWith(leader, restarted);

        assertEquals(1, restarted.manager().queueStats(ORDERS).orElseThrow().depth(),
                "a replica that catches up on numbers but not on messages is not a replica; " + states());
    }

    @Test
    @DisplayName("a broker joins a cluster that has already pruned, which used to be impossible")
    void aJoinerCatchesUpWithAPrunedCluster() throws Exception {
        startFounders();
        Broker leader = awaitSettledCluster();

        long base = fillAndPrune(leader, 400);

        // A broker with nothing at all, joining a cluster whose log starts well above zero. Before
        // reseeding existed the leader refused its fetches outright, so it could never catch up, and
        // add-broker refused it for exactly that reason: dynamic membership only worked on a cluster
        // young enough to still hold its whole log.
        Broker joiner = startJoiner("broker-4");
        awaitTrue(() -> {
            try {
                return joiner.manager().oldestSequence() >= base;
            } catch (IOException e) {
                return false;
            }
        }, "broker-4 never renumbered itself to the pruned cluster's base of " + base);

        Response.Membership answer = changeThroughLeader(
                Command.ChangeMembership.add("broker-4", "127.0.0.1", address("broker-4").port()));
        assertTrue(answer.succeeded(), "the join should now succeed: " + answer.detail());

        Membership expected = Membership.of(List.of(
                address("broker-1").asMember(), address("broker-2").asMember(),
                address("broker-3").asMember(), address("broker-4").asMember()));
        awaitTrue(() -> expected.equals(joiner.manager().membership()),
                "broker-4 never learned the cluster it had joined");
    }

    @Test
    @DisplayName("a reseeded broker learns who the cluster is, so it can vote")
    void aReseededBrokerLearnsTheMembership() throws Exception {
        startFounders();
        Broker leader = awaitSettledCluster();
        Membership founding = Membership.of(List.of(
                address("broker-1").asMember(), address("broker-2").asMember(),
                address("broker-3").asMember()));
        awaitTrue(() -> founding.equals(leader.manager().membership()),
                "the founders never settled on a membership");

        Broker casualty = brokers.values().stream()
                .filter(broker -> !broker.id().equals(leader.id()))
                .findFirst().orElseThrow();
        String casualtyId = casualty.id();
        kill(casualty);

        fillAndPrune(leader, 400);

        // Started as a joiner, not a founder, so the only way it can hold a membership at the end is
        // to have been told one. A founder would have adopted its configured cluster on start and the
        // assertion would pass without the log having said anything.
        Broker restarted = startJoiner(casualtyId);
        awaitCaughtUpWith(leader, restarted);

        assertEquals(founding, restarted.manager().membership(),
                "pruning re-states the membership for exactly this reason: a broker rebuilt from a "
                        + "log that does not say who the cluster is cannot vote, and a cluster short "
                        + "of its majority cannot elect anybody");
    }
}
