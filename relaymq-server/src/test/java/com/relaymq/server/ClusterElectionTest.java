package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.QueueConfig;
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

    /**
     * Ten times the fetch wait, which is the ratio this has to be rather than a number picked to
     * make the suite fast.
     *
     * <p>A follower refreshes its contact clock on every fetch that comes back, so the timeout is
     * how many fetch cycles it tolerates losing before it concludes the leader is gone. At 600ms
     * against a 150ms wait it tolerated four, and four cycles is well inside what three brokers and
     * a test client in one JVM lose to a garbage collection on a loaded machine. The cluster then
     * did exactly what it should: a follower stood, a peer whose own clock had also gone stale
     * granted the pre-vote, and leadership moved -- correct behaviour that no test here is written
     * to survive. Ten cycles is the usual Raft ratio and leaves the cluster stable under the load
     * this suite actually runs under; it costs about a second on the two failover tests.
     */
    private static final Duration ELECTION_TIMEOUT = Duration.ofMillis(1_500);

    private static final Duration FETCH_WAIT = Duration.ofMillis(150);

    @TempDir
    Path tempDir;

    private SecurityConfig security;
    private List<ReplicationConfig.Peer> peers;

    /** Brokers by id, in the order they were started, so shutdown is deterministic. */
    private final Map<String, Broker> brokers = new LinkedHashMap<>();

    /** One member of the cluster. */
    private record Broker(String id, QueueManager manager, RelayMqServer server) {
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
            members.add(new ReplicationConfig.Peer("broker-" + i, "127.0.0.1",
                    TestPorts.next()));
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
        RelayMqServer server = RelayMqServer.start(manager, ServerConfig.ephemeral()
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

    /**
     * Whichever broker leads at this instant, or null if none does.
     *
     * <p>The distinction this suite was missing. {@link #awaitLeader} answers "who leads <em>now</em>",
     * and every helper that took that answer as an argument went on to require that the same broker
     * still led seconds later. It need not: a cluster under load can elect a second leader moments
     * after the first, which is not a fault but the algorithm working, and a test that waits fifteen
     * seconds for a broker that stood down two hundred milliseconds ago is asserting something no
     * consensus protocol promises. So the waits below re-ask this question on every pass.
     */
    private Broker currentLeader() {
        List<Broker> leaders = brokers.values().stream()
                .filter(broker -> broker.manager().role() == ReplicationRole.LEADER)
                .toList();
        if (leaders.size() > 1) {
            assertAtMostOneLeaderPerEpoch();
            return null;
        }
        return leaders.size() == 1 ? leaders.get(0) : null;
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
    private Broker awaitLeaderAcceptingWrites() throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader == null) {
                Thread.sleep(25);
                continue;
            }
            try (TestClient client = connect(leader, "operator", "operator-password")) {
                while (System.currentTimeMillis() < deadline && leader == currentLeader()) {
                    Response response = client.send(new Command.ReplicationStatus());
                    if (response instanceof Response.Replication state && state.acceptingWrites()) {
                        return leader;
                    }
                    Thread.sleep(25);
                }
            } catch (IOException e) {
                // It stopped leading, or stopped answering, while being asked. Either way the
                // question is now about somebody else.
                Thread.sleep(25);
            }
        }
        throw new AssertionError("no leader became able to acknowledge a write; " + states());
    }

    /**
     * Waits until every follower can name the leader.
     *
     * <p>A separate wait from {@link #awaitLeaderAcceptingWrites}, and the difference is the point: a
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

    /**
     * Waits until {@code broker} holds everything whoever leads at the time holds.
     *
     * <p>Which it does at once if it is the one leading. This used to require that it was not, and
     * so waited fifteen seconds for a broker to catch up with itself: the same mistake
     * {@link #currentLeader} describes, left in the one helper that still took for granted which
     * broker would be following. A build on Linux found it, with the cluster in perfect health --
     * one leader, three identical logs -- and the test reporting that the leader "never caught up
     * with the leader".
     */
    private void awaitCaughtUp(Broker broker) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null
                    && broker.manager().nextSequence() >= leader.manager().nextSequence()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError(broker.id() + " never caught up with the leader; " + states());
    }

    /**
     * Waits until one broker leads and every other holds everything it holds, and says which leads.
     *
     * <p>For a test that is about to pick a broker by its role. Not "every broker but the one that
     * led when the test last looked": that one may be following by now, and is then the broker
     * nobody waited for. And the answer is returned because the leader a test was given earlier is
     * exactly as stale.
     */
    private Broker awaitEveryoneCaughtUp() throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null && brokers.values().stream().allMatch(broker ->
                    broker.manager().nextSequence() >= leader.manager().nextSequence())) {
                return leader;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("the brokers never came to hold the same log; " + states());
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

    /** Defines the queue these tests use, through whoever leads when it lands. */
    private Broker defineThrough() throws Exception {
        return throughLeader("operator", "operator-password",
                new Command.DefineQueue(ORDERS, true, 5, null, 30_000), Response.Ok.class);
    }

    /**
     * Sends a command that only a leader will take, retrying against whoever leads, and answers
     * which broker took it.
     *
     * <p>Every refusal on the way is ignored on purpose. A broker that led when the leader was
     * resolved can stand down before the command lands, and a test that treats the resulting
     * {@code NOT_LEADER} as a failure is asserting that leadership holds still -- which is the
     * assumption this suite spent three milestones flaking on. Only the deadline is a failure.
     */
    private Broker throughLeader(String user, String password, Command command,
            Class<? extends Response> expected) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        Response last = null;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader == null) {
                Thread.sleep(25);
                continue;
            }
            try (TestClient client = connect(leader, user, password)) {
                last = client.send(command);
                if (expected.isInstance(last)) {
                    return leader;
                }
            } catch (IOException e) {
                last = null;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("no leader accepted " + command.getClass().getSimpleName()
                + " within 20s; last answer was " + last + "; " + states());
    }

    private static Command.Put put(String body) {
        return new Command.Put(ORDERS, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(),
                body.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Puts through whoever leads, retrying while the cluster settles.
     *
     * <p>A refusal really is not a failure here, which the previous version of this said and then
     * did not do: it asserted on the first answer, so a put that arrived during a leadership change
     * failed the test for being refused by a broker that had just stood down. Retried against a
     * freshly resolved leader instead, and only a deadline is a failure.
     */
    private Broker putThroughLeader(String body) throws Exception {
        return throughLeader("app", "app-password", put(body), Response.PutAccepted.class);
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
        Broker leader = awaitLeaderAcceptingWrites();
        defineThrough();
        leader = putThroughLeader("through-the-leader");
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
        Broker first = awaitLeaderAcceptingWrites();
        defineThrough();
        putThroughLeader("written-before-the-failure");
        // Acknowledged means a majority holds it, so every survivor of a single failure has it.
        first = awaitEveryoneCaughtUp();

        long epochBefore = first.manager().epoch();
        kill(first);

        Broker second = awaitLeaderAcceptingWrites();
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
        putThroughLeader("written-after-the-failure");
    }

    @Test
    @DisplayName("a cluster reduced to a minority elects nobody and accepts nothing")
    void aMinorityCannotElect() throws Exception {
        startAll();
        awaitLeader();
        defineThrough();
        // Whoever leads now, which need not be whoever led when the queue was defined.
        Broker leader = awaitEveryoneCaughtUp();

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
        Broker leader = awaitLeaderAcceptingWrites();
        defineThrough();
        putThroughLeader("one");
        leader = awaitEveryoneCaughtUp();

        // Asked in the name of a real member, from a log that is plainly behind: epoch 0 at sequence
        // 0 is an empty log. The rule being checked is the one the whole guarantee rests on.
        Broker serving = leader;
        Broker voter = brokers.values().stream().filter(b -> b != serving).findFirst().orElseThrow();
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
        Broker serving = leader;
        Broker voter = brokers.values().stream().filter(b -> b != serving).findFirst().orElseThrow();

        // The premise this test needs is that the voter is in contact with its leader at the
        // instant the pre-vote arrives, and nothing can hold that still across a socket. So the
        // answer is asked for repeatedly and the premise is read back out of it: a refusal names the
        // leader the voter can still see, and a grant says how long it has seen nobody. A grant from
        // a voter that was genuinely out of touch is the right answer to a different question, and
        // is asked again rather than failed -- which is the whole flake in this suite's history,
        // since the voter was out of touch for exactly as long as it took to lose four fetches.
        //
        // Asked until a deadline, not a number of times. It used to be twenty attempts, which is
        // about two seconds, and the first Linux machine this ran on showed what that is too short
        // for. The voter there had heard from no leader for 2,899ms with a leader alive and the
        // third broker caught up. That run's log could not be read, so what follows is the code's
        // account and not a recording: a broker that has just lost an election may sit out a
        // randomised pause of up to one election timeout, find its contact clock lapsed when it
        // wakes, ask for a pre-vote it is refused, and only then connect to the winner. That is
        // two election timeouts and two authenticated connections, and nothing wrong. The deadline
        // is what tells that apart from a voter that never finds its leader at all, which twenty
        // attempts could not: a broker that is merely slow passes, and one that is stuck still fails.
        String lastReason = "";
        boolean refused = false;
        long deadline = System.nanoTime() + ELECTION_TIMEOUT.toNanos() * 10;
        while (!refused && System.nanoTime() < deadline) {
            try (TestClient client = connect(voter, "replica", new String(SECRET))) {
                QueueManager.LogPosition position = voter.manager().logPosition();
                long before = voter.manager().epoch();
                Response response = client.send(new Command.RequestVote(
                        leaderlessMember(serving, voter), before + 1,
                        position.nextSequence(), position.lastEpoch(), true));
                Response.Vote vote = assertInstanceOf(Response.Vote.class, response);
                lastReason = vote.reason();
                // Checked per attempt rather than once at the end: an election somewhere else in
                // the cluster is entitled to move this broker's epoch between two attempts, and
                // asserting across the whole loop would call that a failure of the pre-vote.
                assertEquals(before, voter.manager().epoch(),
                        "a pre-vote must move nobody's epoch, which is the whole reason it exists");
                if (!vote.granted()) {
                    assertTrue(lastReason.contains("heard from leader"),
                            "a refusal must say which leader it can still see: " + lastReason);
                    refused = true;
                    break;
                }
                assertTrue(lastReason.contains("heard from no leader"),
                        "a broker that granted a pre-vote must say it has no leader: " + lastReason);
            }
            Thread.sleep(50);
        }
        assertTrue(refused, "the voter was never in contact with a leader in ten election timeouts,"
                + " which means this cluster never settled; last answer was: " + lastReason
                + "; " + states());

        // And nobody was disturbed: the cluster still has exactly one leader. Not "still the same
        // leader" -- that is the assumption this suite had to stop making -- but the invariant,
        // which no pre-vote may break.
        awaitLeader();
    }

    @Test
    @DisplayName("a leader hears from a replica's fetch that it has been superseded, and a new one is elected")
    void aFetchFromALaterEpochUnseatsTheLeader() throws Exception {
        startAll();
        awaitLeaderAcceptingWrites();
        Broker leader = awaitEveryoneCaughtUp();
        Broker replica = brokers.values().stream().filter(b -> b != leader).findFirst().orElseThrow();
        long later = leader.manager().epoch() + 3;

        try (TestClient client = connect(leader, "replica", new String(SECRET))) {
            QueueManager.LogPosition end = leader.manager().logPosition();
            Response answer = client.send(new Command.FetchRecords(replica.id(), end.nextSequence(),
                    end.lastEpoch(), 10, 0, leader.manager().logFormat(), later));
            assertEquals(ErrorCode.NOT_LEADER,
                    assertInstanceOf(Response.Error.class, answer).errorCode());
        }

        Broker next = awaitLeaderAcceptingWrites();
        assertTrue(next.manager().epoch() > later, states());
    }

    @Test
    @DisplayName("promoting a member of a cluster that elects takes force, and then one leader is left")
    void promotingBesideALiveLeader() throws Exception {
        startAll();
        awaitLeaderAcceptingWrites();
        defineThrough();
        Broker leader = awaitEveryoneCaughtUp();
        Broker follower = brokers.values().stream().filter(b -> b != leader).findFirst().orElseThrow();
        awaitFollowersKnowLeader(leader);

        long promoted;
        try (TestClient client = connect(follower, "operator", "operator-password")) {
            Response.Error refusal = assertInstanceOf(Response.Error.class,
                    client.send(new Command.Promote(false)));
            assertEquals(ErrorCode.INVALID_ARGUMENT, refusal.errorCode());
            assertTrue(refusal.message().contains("a cluster that elects its leader"),
                    refusal.message());

            promoted = assertInstanceOf(Response.Promoted.class,
                    client.send(new Command.Promote(true))).epoch();
        }

        // Two of them lead now, in different epochs, and neither can see the other. What must not
        // happen is that it stays so, or that the cluster settles on the epoch that was left behind.
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline && !(currentLeader() != null
                && currentLeader().manager().epoch() >= promoted)) {
            assertAtMostOneLeaderPerEpoch();
            Thread.sleep(25);
        }
        putThroughLeader("after");
        Broker settled = awaitEveryoneCaughtUp();
        assertTrue(settled.manager().epoch() >= promoted, states());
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
        Broker leader = awaitLeaderAcceptingWrites();
        defineThrough();
        Broker serving = leader;
        Broker away = brokers.values().stream().filter(b -> b != serving).findFirst().orElseThrow();
        close(away);

        // Written while it was away, so catching up is something it has to do rather than something
        // it happens to have done.
        leader = putThroughLeader("written-while-away");

        Broker back = start(away.id());
        awaitCaughtUp(back);

        assertEquals(ReplicationRole.FOLLOWER, back.manager().role());
        assertEquals(leader.manager().nextSequence(), back.manager().nextSequence());
        assertEquals(leader.id(), back.manager().replicationState().leaderId(),
                "it should have found the leader by asking, with nobody announcing anything");
    }

    @Test
    @DisplayName("a broker busy replicating still shuts down without damaging its log")
    void aBusyBrokerClosesCleanly() throws Exception {
        startAll();
        Broker leader = awaitLeaderAcceptingWrites();
        defineThrough();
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
        awaitCaughtUp(reopened);
    }

    @Test
    @DisplayName("replication status reports the cluster, its majority and this broker's vote")
    void statusReportsTheCluster() throws Exception {
        startAll();
        Broker leader = awaitLeaderAcceptingWrites();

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

    @Test
    @DisplayName("a follower stops believing in a leader it cannot reach")
    void aFollowerStopsBelievingInALeaderItCannotReach() throws Exception {
        startAll();
        Broker leader = awaitLeaderAcceptingWrites();
        awaitFollowersKnowLeader(leader);

        Broker serving = leader;
        List<Broker> followers = brokers.values().stream().filter(b -> b != serving).toList();
        Broker gone = followers.get(0);
        Broker voter = followers.get(1);
        kill(gone);

        // Granting a real vote counts as contact with the candidate, which is the only way to make
        // a broker believe in a particular leader from outside it. So the voter comes out of this
        // believing that a broker which is no longer there is the one serving it -- the state a
        // follower lands in for real when its leader dies during an election it was helping decide.
        //
        // It also leaves the voter an epoch ahead of the live leader, which is an artefact of the
        // injection and not of the fault. That is why nothing is written below: the voter would
        // refuse a batch stamped with the earlier epoch, which is correct and is a different test.
        // An idle leader answers a caught-up replica with no records at all, and those it takes.
        long before = voter.manager().epoch();
        try (TestClient client = connect(voter, "replica", new String(SECRET))) {
            QueueManager.LogPosition position = voter.manager().logPosition();
            Response response = client.send(new Command.RequestVote(
                    gone.id(), before + 1, position.nextSequence(), position.lastEpoch(), false));
            Response.Vote vote = assertInstanceOf(Response.Vote.class, response);
            assertTrue(vote.granted(),
                    "this test has no premise unless the vote is granted: " + vote.reason());
        }
        assertEquals(gone.id(), voter.manager().votedFor(),
                "the voter must have voted for the broker that is gone");

        // Long enough that contact left over from before the vote cannot satisfy the wait below: the
        // voter dropped its link the moment it granted, so a broker that never came back is a second
        // stale by now, and one that did come back has been fetching for most of that second.
        Thread.sleep(ELECTION_TIMEOUT.toMillis());

        // The fix, stated as what the cluster can still do. A follower that keeps asking a dead port
        // asks nobody who could tell it the truth, and the leader it stopped answering is left with
        // no replica in contact at all -- so it loses the majority it needs and stands down, and one
        // follower looking the wrong way has cost a healthy cluster its leadership.
        awaitReplicaBackInContact(serving, voter);

        try (TestClient client = connect(serving, "operator", "operator-password")) {
            Response response = client.send(new Command.ReplicationStatus());
            Response.Replication state = assertInstanceOf(Response.Replication.class, response);
            assertEquals("leader", state.role(), "nothing here should have unseated the leader");
            assertTrue(state.acceptingWrites(),
                    "a leader with a replica in contact can still acknowledge a write; " + states());
        }
    }

    /**
     * Waits until {@code leader} has heard from {@code replica} recently, as the leader reports it.
     *
     * <p>Asked of the leader rather than the replica on purpose. What a stranded follower has lost is
     * not a belief -- it still has one, which is the trouble -- but its place in the majority, and
     * only the broker counting that majority can say whether it is back.
     */
    private void awaitReplicaBackInContact(Broker leader, Broker replica) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        String last = "nothing at all";
        while (System.currentTimeMillis() < deadline) {
            try (TestClient client = connect(leader, "operator", "operator-password")) {
                Response response = client.send(new Command.ReplicationStatus());
                if (response instanceof Response.Replication state) {
                    last = state.role() + " with replicas " + state.replicas();
                    Optional<Response.ReplicaPosition> seen = state.replicas().stream()
                            .filter(position -> position.replicaId().equals(replica.id()))
                            .findFirst();
                    if ("leader".equals(state.role()) && seen.isPresent()
                            && seen.get().millisSinceContact() < 1_000) {
                        return;
                    }
                }
            } catch (IOException e) {
                last = "unreachable: " + e.getMessage();
            }
            Thread.sleep(50);
        }
        throw new AssertionError(leader.id() + " never heard from " + replica.id() + " again; it saw "
                + last + "; " + states());
    }

    /** The id of a cluster member that is neither of these two, for a vote asked in its name. */
    private String leaderlessMember(Broker leader, Broker voter) {
        Optional<ReplicationConfig.Peer> other = peers.stream()
                .filter(peer -> !peer.id().equals(leader.id()) && !peer.id().equals(voter.id()))
                .findFirst();
        return other.orElseThrow().id();
    }
}
