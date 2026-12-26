package com.relaymq.server;

import com.relaymq.core.Membership;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.RecordCodec;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Changing who is in the cluster while it is running.
 *
 * <p>Four brokers' worth of ports are reserved and three are started, so there is always one to add.
 * Every test here goes through the real command on a real socket, because the thing being tested is
 * not the arithmetic -- {@code MembershipTest} has that -- but whether a cluster that is serving
 * clients ends up agreeing about what it has become.
 *
 * <p>The waits are written the way {@code ClusterElectionTest} had to learn to write them: nothing
 * holds a broker's name and requires it to still lead a second later. A membership change is a
 * leader's work, so the leader is re-resolved on every pass and the command is retried against
 * whoever leads when it lands.
 */
class ClusterMembershipTest {

    private static final char[] SECRET = "replica-secret".toCharArray();

    /** Enough PBKDF2 to be the real algorithm and few enough rounds to run in a test. */
    private static final int FAST = 10_000;

    private static final String ORDERS = "ORDERS";

    /** Ten fetch cycles, for the reason {@code ClusterElectionTest} sets out at length. */
    private static final Duration ELECTION_TIMEOUT = Duration.ofMillis(1_500);

    private static final Duration FETCH_WAIT = Duration.ofMillis(150);

    @TempDir
    Path tempDir;

    private SecurityConfig security;

    /** Four brokers' addresses; the first three are the founding cluster. */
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
            try (ServerSocket probe = new ServerSocket(0)) {
                reserved.add(new ReplicationConfig.Peer("broker-" + i, "127.0.0.1",
                        probe.getLocalPort()));
            }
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

    /** The three brokers that found the cluster, each configured with all three. */
    private List<ReplicationConfig.Peer> founders() {
        return addresses.subList(0, 3);
    }

    private ReplicationConfig.Peer address(String id) {
        return addresses.stream().filter(peer -> peer.id().equals(id)).findFirst().orElseThrow();
    }

    private Broker startFounder(String id) throws Exception {
        return start(id, ReplicationConfig.cluster(id, founders()));
    }

    /**
     * A broker that knows where the cluster is, and waits to be let in.
     *
     * <p>Seeded with all three founders rather than one, which is what the configuration asks for: a
     * follower refusing a fetch can name the leader but not its address, so a joiner given one seed
     * that happens to be a follower has been told a name it cannot resolve. Rotating through the
     * seeds is what finds the leader.
     */
    private Broker startJoiner(String id) throws Exception {
        return start(id, ReplicationConfig.joining(id, founders()));
    }

    private Broker start(String id, ReplicationConfig replication) throws Exception {
        ReplicationConfig configured = replication
                .withCredentials("replica", SECRET.clone())
                .withElectionTimeout(ELECTION_TIMEOUT)
                .withFetchWait(FETCH_WAIT)
                .withRetryDelay(Duration.ofMillis(50))
                .withLeaseTimeout(Duration.ofSeconds(2));
        QueueManager manager = QueueManager.open(tempDir.resolve(id), WriteAheadLog.Config.durable(),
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

    // ----------------------------------------------------------------------------------------
    // Waiting
    // ----------------------------------------------------------------------------------------

    private Broker currentLeader() {
        List<Broker> leaders = brokers.values().stream()
                .filter(broker -> broker.manager().role() == ReplicationRole.LEADER)
                .toList();
        return leaders.size() == 1 ? leaders.get(0) : null;
    }

    private Broker awaitLeaderAcceptingWrites() throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null) {
                try (TestClient client = connect(leader)) {
                    Response response = client.send(new Command.ReplicationStatus());
                    if (response instanceof Response.Replication state && state.acceptingWrites()) {
                        return leader;
                    }
                } catch (IOException e) {
                    // It stopped leading, or stopped answering, while being asked.
                }
            }
            Thread.sleep(25);
        }
        throw new AssertionError("no leader became able to acknowledge a write; " + states());
    }

    /** Waits until every broker named holds exactly this cluster, settled. */
    private void awaitMembership(Membership expected, String... ids) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            boolean all = true;
            for (String id : ids) {
                Broker broker = brokers.get(id);
                all &= broker != null && expected.equals(broker.manager().membership());
            }
            if (all) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("not every broker reached " + expected + "; " + memberships());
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

    private String memberships() {
        StringBuilder text = new StringBuilder();
        for (Broker broker : brokers.values()) {
            text.append(broker.id()).append('=').append(broker.manager().membership()).append(' ');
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

    /**
     * Sends a command to whoever leads, retrying while the answer says somebody else does.
     *
     * <p>A refusal on the way is not a failure: a broker that led when the leader was resolved can
     * stand down before the command lands, and treating that as a failure is the assumption this
     * project spent three milestones flaking on.
     */
    private Response throughLeader(Command command, Class<? extends Response> expected)
            throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        Response last = null;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null) {
                try (TestClient client = connect(leader)) {
                    last = client.send(command);
                    if (expected.isInstance(last)) {
                        return last;
                    }
                } catch (IOException e) {
                    last = null;
                }
            }
            Thread.sleep(25);
        }
        throw new AssertionError("no leader answered " + command.getClass().getSimpleName()
                + " with " + expected.getSimpleName() + " in 30s; last was " + last + "; " + states());
    }

    /**
     * Sends a membership change to whoever leads, once, and waits for the answer.
     *
     * <p>Deliberately not retried, which is the opposite of how every other command here is sent. A
     * change is not idempotent while it is running: the second attempt arrives to find the first
     * still going and is refused as "already running", so a retry turns a change that was working
     * into a test failure about a change that was working. Only the resolving of the leader is
     * retried; the command itself gets one chance and a long time to take it.
     */
    private Response.Membership changeThroughLeader(Command.ChangeMembership change)
            throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null) {
                try (TestClient client = connect(leader)) {
                    // Longer than the broker's own commit and catch-up waits, both of which are
                    // multiples of the election timeout, so what this measures is the broker's
                    // answer and never this socket.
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
     * Waits until whoever leads has seen {@code replica} fetch at least once.
     *
     * <p>Which is the state a broker has to be in before it can be added, so it is also the state a
     * test has to put it in before asking. A broker that has just been started has to connect,
     * authenticate -- PBKDF2, deliberately not cheap -- and in general be redirected from its seed to
     * the leader before it fetches anything, and how long that takes is a property of the machine the
     * test is on rather than of the thing being tested.
     */
    private void awaitFetching(String replica) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        String last = "nothing";
        while (System.currentTimeMillis() < deadline) {
            Broker leader = currentLeader();
            if (leader != null) {
                try (TestClient client = connect(leader)) {
                    Response response = client.send(new Command.ReplicationStatus());
                    if (response instanceof Response.Replication state) {
                        last = state.replicas().toString();
                        if (state.replicas().stream()
                                .anyMatch(position -> position.replicaId().equals(replica))) {
                            return;
                        }
                    }
                } catch (IOException e) {
                    last = "unreachable: " + e.getMessage();
                }
            }
            Thread.sleep(25);
        }
        throw new AssertionError("no leader ever saw " + replica + " fetch; it saw " + last
                + "; " + states());
    }

    /** Waits for a condition that a broker reaches by learning something from the log. */
    private void awaitTrue(java.util.function.BooleanSupplier condition, String what)
            throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError(what + "; " + memberships());
    }

    private Membership clusterOf(String... ids) {
        List<Membership.Member> members = new ArrayList<>();
        for (String id : ids) {
            members.add(address(id).asMember());
        }
        return Membership.of(members);
    }

    private void defineThrough() throws Exception {
        throughLeader(new Command.DefineQueue(ORDERS, true, 5, null, 30_000), Response.Ok.class);
    }

    // ----------------------------------------------------------------------------------------
    // Growing
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a fourth broker joins a cluster of three that is already serving")
    void aFourthBrokerJoinsAClusterOfThree() throws Exception {
        startFounders();
        awaitLeaderAcceptingWrites();
        defineThrough();
        awaitMembership(clusterOf("broker-1", "broker-2", "broker-3"),
                "broker-1", "broker-2", "broker-3");

        Broker joiner = startJoiner("broker-4");
        awaitFetching("broker-4");
        assertTrue(joiner.manager().membership().isEmpty(),
                "a joining broker adopts no membership: its seed list names brokers to ask, and "
                        + "adopting it as a cluster would be a cluster of one that elects itself");

        Response.Membership answer = changeThroughLeader(
                Command.ChangeMembership.add("broker-4", "127.0.0.1", address("broker-4").port()));
        assertTrue(answer.succeeded(), answer.detail());
        assertFalse(answer.isJoint(), "the change finished, so only one list is in force");
        assertEquals(4, answer.members().size(), answer.detail());

        Membership four = clusterOf("broker-1", "broker-2", "broker-3", "broker-4");
        awaitMembership(four, "broker-1", "broker-2", "broker-3", "broker-4");

        // And the cluster still works, on the new majority rather than the old one.
        awaitLeaderAcceptingWrites();
        throughLeader(put("after the change"), Response.PutAccepted.class);
    }

    @Test
    @DisplayName("a broker nobody has heard from cannot be added")
    void aBrokerNobodyHasHeardFromCannotBeAdded() throws Exception {
        startFounders();
        awaitLeaderAcceptingWrites();

        // broker-4 is never started, so it has never fetched. Adding it would make a majority three
        // of four with one of them holding nothing, and every write from that moment would wait for
        // a broker that does not exist.
        Response.Membership answer = changeThroughLeader(
                Command.ChangeMembership.add("broker-4", "127.0.0.1", address("broker-4").port()));
        assertFalse(answer.succeeded());
        assertTrue(answer.detail().contains("never fetched"), answer.detail());
        assertEquals(3, answer.members().size(), "and the cluster is untouched");
        awaitMembership(clusterOf("broker-1", "broker-2", "broker-3"),
                "broker-1", "broker-2", "broker-3");
    }

    @Test
    @DisplayName("a broker already in the cluster is not added twice")
    void aBrokerAlreadyInTheClusterIsNotAddedTwice() throws Exception {
        startFounders();
        awaitLeaderAcceptingWrites();

        Response.Membership answer = changeThroughLeader(
                Command.ChangeMembership.add("broker-2", "127.0.0.1", address("broker-2").port()));
        assertFalse(answer.succeeded());
        assertTrue(answer.detail().contains("already a member"), answer.detail());
    }

    // ----------------------------------------------------------------------------------------
    // Shrinking
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a follower is removed and the cluster stops counting it")
    void aFollowerIsRemovedAndStopsBeingCounted() throws Exception {
        startFounders();
        Broker leader = awaitLeaderAcceptingWrites();
        defineThrough();

        String leaving = brokers.values().stream()
                .filter(broker -> broker != leader)
                .findFirst().orElseThrow().id();

        Response.Membership answer = changeThroughLeader(Command.ChangeMembership.remove(leaving));
        assertTrue(answer.succeeded(), answer.detail());
        assertEquals(2, answer.members().size(), answer.detail());

        Membership two = Membership.of(brokers.keySet().stream()
                .filter(id -> !id.equals(leaving))
                .map(id -> address(id).asMember())
                .toList());
        awaitMembership(two, two.current().stream().map(Membership.Member::id).toArray(String[]::new));

        // The removed broker still holds the record, and the record says it is not a member. It goes
        // on fetching -- being removed is not being stopped -- but it no longer votes and is no
        // longer counted towards anybody's majority.
        Broker removed = brokers.get(leaving);
        awaitTrue(() -> !removed.manager().membership().isVoter(leaving),
                leaving + " never learned that it had been removed");
        awaitLeaderAcceptingWrites();
        throughLeader(put("after the removal"), Response.PutAccepted.class);
    }

    @Test
    @DisplayName("a leader that removes itself carries out the change and then stands down")
    void aLeaderThatRemovesItselfStandsDown() throws Exception {
        startFounders();
        Broker leader = awaitLeaderAcceptingWrites();
        defineThrough();
        String leavingId = leader.id();

        Response.Membership answer = changeThroughLeader(
                Command.ChangeMembership.remove(leavingId));
        assertTrue(answer.succeeded(), answer.detail());

        // The order is the point. A leader that stood down first would leave the change half done
        // with nobody who knows about it, so it keeps the authority it is giving up until the
        // cluster it is leaving already agrees that it has left.
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline
                && leader.manager().role() == ReplicationRole.LEADER) {
            Thread.sleep(25);
        }
        assertEquals(ReplicationRole.FOLLOWER, leader.manager().role(),
                "a broker that is not a member must not go on claiming leadership; " + states());

        // And the two that remain elect one of themselves and carry on.
        Broker next = awaitLeaderAcceptingWrites();
        assertFalse(next.id().equals(leavingId));
        throughLeader(put("under the new leadership"), Response.PutAccepted.class);
    }

    @Test
    @DisplayName("the last broker in a cluster cannot be removed")
    void theLastBrokerCannotBeRemoved() throws Exception {
        startFounders();
        Broker leader = awaitLeaderAcceptingWrites();
        List<String> others = brokers.keySet().stream()
                .filter(id -> !id.equals(leader.id())).toList();

        assertTrue(changeThroughLeader(Command.ChangeMembership.remove(others.get(0)))
                .succeeded());
        awaitLeaderAcceptingWrites();
        assertTrue(changeThroughLeader(Command.ChangeMembership.remove(others.get(1)))
                .succeeded());
        awaitLeaderAcceptingWrites();

        Response.Membership answer = changeThroughLeader(
                Command.ChangeMembership.remove(leader.id()));
        assertFalse(answer.succeeded());
        assertTrue(answer.detail().contains("shutdown"), answer.detail());
    }

    // ----------------------------------------------------------------------------------------
    // Who may change it
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a follower refuses to change the membership and says who should be asked")
    void aFollowerRefusesToChangeTheMembership() throws Exception {
        startFounders();
        Broker leader = awaitLeaderAcceptingWrites();
        Broker follower = brokers.values().stream()
                .filter(broker -> broker != leader).findFirst().orElseThrow();

        try (TestClient client = connect(follower)) {
            Response response = client.send(
                    Command.ChangeMembership.add("broker-4", "127.0.0.1",
                            address("broker-4").port()));
            Response.Membership answer = assertInstanceOf(Response.Membership.class, response);
            assertFalse(answer.succeeded());
            assertTrue(answer.detail().contains("only the leader"), answer.detail());
            assertEquals(3, answer.members().size(),
                    "refused, and still reporting the cluster: the operator who asked needs to see "
                            + "where things stand either way");
        }
    }

    @Test
    @DisplayName("a joining broker takes no part in an election until it is let in")
    void aJoiningBrokerTakesNoPartUntilItIsLetIn() throws Exception {
        startFounders();
        awaitLeaderAcceptingWrites();
        Broker joiner = startJoiner("broker-4");

        // It is asked for a vote by a broker that is a real member, and refuses: not because the
        // asker is wrong but because it has no idea what a majority is, and a vote it gave would be
        // counted by brokers computing one it cannot.
        try (TestClient client = TestClient.open("127.0.0.1", joiner.server().port())) {
            Response connected = client.send(new Command.Connect(Protocol.VERSION, "replica-client",
                    new Credentials.Password("replica", SECRET.clone())));
            assertInstanceOf(Response.Connected.class, connected);
            QueueManager.LogPosition position = joiner.manager().logPosition();
            Response response = client.send(new Command.RequestVote("broker-1",
                    joiner.manager().epoch() + 1, position.nextSequence(), position.lastEpoch(),
                    false));
            Response.Vote vote = assertInstanceOf(Response.Vote.class, response);
            assertFalse(vote.granted(), vote.reason());
            assertTrue(vote.reason().contains("does not yet know"), vote.reason());
        }

        // And the cluster of three is undisturbed by a fourth broker fetching from it.
        awaitMembership(clusterOf("broker-1", "broker-2", "broker-3"),
                "broker-1", "broker-2", "broker-3");
    }

    private static Command.Put put(String body) {
        return new Command.Put(ORDERS, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(),
                body.getBytes(StandardCharsets.UTF_8));
    }

    // ----------------------------------------------------------------------------------------
    // That it really is joint consensus
    // ----------------------------------------------------------------------------------------

    /** Every membership record in a broker's log, in order. */
    private List<Membership> membershipRecordsOf(Broker broker) throws IOException {
        List<Membership> found = new ArrayList<>();
        long from = 0;
        while (from < broker.manager().nextSequence()) {
            List<byte[]> batch = broker.manager().readReplicationRecords(from, 256, 1 << 22);
            if (batch.isEmpty()) {
                break;
            }
            for (byte[] encoded : batch) {
                if (RecordCodec.decode(encoded, 0, encoded.length)
                        instanceof LogRecord.MembershipChange change) {
                    found.add(change.membership());
                }
            }
            from += batch.size();
        }
        return found;
    }

    @Test
    @DisplayName("a change is written as two records, and the first names both lists")
    void aChangeIsWrittenAsTwoRecordsTheFirstJoint() throws Exception {
        startFounders();
        Broker leader = awaitLeaderAcceptingWrites();
        startJoiner("broker-4");
        awaitFetching("broker-4");
        assertTrue(changeThroughLeader(
                Command.ChangeMembership.add("broker-4", "127.0.0.1", address("broker-4").port()))
                .succeeded());
        awaitMembership(clusterOf("broker-1", "broker-2", "broker-3", "broker-4"),
                "broker-1", "broker-2", "broker-3", "broker-4");

        // Asserted on the log rather than on the outcome, because the outcome of a safe change and
        // the outcome of an unsafe one are the same when nothing fails in the middle. The whole
        // value of joint consensus is what happens when something does, and the only evidence of it
        // in a run where nothing did is that the intermediate record was written at all.
        List<Membership> records = membershipRecordsOf(leader);
        assertEquals(2, records.size(),
                "two records and no more: the founding configuration is not among them, because a "
                        + "cluster has to start somewhere and that somewhere is the configuration "
                        + "file, adopted into the consensus file rather than written to the log: "
                        + records);
        assertTrue(records.get(0).isJoint(),
                "a change that went straight to the new list would let a majority of three and a "
                        + "majority of four each decide on its own, in the same epoch");
        assertEquals(3, records.get(0).previous().size());
        assertEquals(4, records.get(0).current().size());
        assertFalse(records.get(1).isJoint(), "and then it settles on the new list alone");
        assertEquals(4, records.get(1).current().size());

        // And every broker holds the same two records, because they arrived as ordinary log records.
        for (Broker broker : brokers.values()) {
            List<Membership> theirs = membershipRecordsOf(broker);
            assertEquals(records, theirs.subList(theirs.size() - 2, theirs.size()), broker.id());
        }
    }

    @Test
    @DisplayName("after growing, a write needs a majority of the new cluster rather than a count")
    void afterGrowingAWriteNeedsAMajorityOfTheNewCluster() throws Exception {
        startFounders();
        awaitLeaderAcceptingWrites();
        defineThrough();
        startJoiner("broker-4");
        awaitFetching("broker-4");
        assertTrue(changeThroughLeader(
                Command.ChangeMembership.add("broker-4", "127.0.0.1", address("broker-4").port()))
                .succeeded());
        awaitMembership(clusterOf("broker-1", "broker-2", "broker-3", "broker-4"),
                "broker-1", "broker-2", "broker-3", "broker-4");

        Broker leader = awaitLeaderAcceptingWrites();
        throughLeader(put("while the cluster is whole"), Response.PutAccepted.class);

        // Two of the four stopped, so the leader and one replica are left: two of four, which is
        // half and not a majority. The write concern this cluster started with was a number -- one
        // replica, a majority of three -- and a number cannot notice that the cluster grew. Only a
        // membership can.
        List<Broker> expendable = brokers.values().stream()
                .filter(broker -> broker != leader)
                .limit(2)
                .toList();
        for (Broker broker : expendable) {
            kill(broker);
        }
        // Longer than the replica lease, so the two that are gone have stopped counting.
        Thread.sleep(2_500);

        try (TestClient client = connect(leader)) {
            client.readTimeout((int) ELECTION_TIMEOUT.toMillis() * 10);
            Response response = client.send(put("with only two of four"));
            assertFalse(response instanceof Response.PutAccepted,
                    "two of four is half the cluster, and a write a successor elected by the other "
                            + "half would never see must not be acknowledged; got " + response);
        } catch (IOException e) {
            // The leader standing down and dropping the connection is also a refusal, and is what
            // happens when the stand-down beats the write to it.
        }
    }

    /** Stops a broker the way a machine failing stops one. */
    private void kill(Broker broker) {
        brokers.remove(broker.id());
        broker.server().close();
        try {
            broker.manager().stopAbruptly();
        } catch (IOException e) {
            throw new AssertionError("could not stop " + broker.id(), e);
        }
    }


    @Test
    @DisplayName("a joining broker that cannot reach the cluster never decides it is the cluster")
    void aJoiningBrokerThatCannotReachTheClusterNeverLeadsIt() throws Exception {
        // The founders are never started, so the joiner's seeds refuse every connection and its
        // contact clock lapses -- which is exactly the state in which a broker stands for election.
        // It must not. Its membership is empty, so it does not know what a majority is, and a broker
        // that asked an empty cluster whether it had won would be told yes: there is nobody to ask,
        // and for a standalone broker that is the right answer. A joiner reading it would elect
        // itself leader of the cluster it is trying to join, in whatever epoch that cluster is
        // already using.
        Broker joiner = startJoiner("broker-4");

        // Several election timeouts, plus the randomised back-off a lost attempt would add.
        Thread.sleep(ELECTION_TIMEOUT.toMillis() * 4);

        assertEquals(ReplicationRole.FOLLOWER, joiner.manager().role(),
                "it has reached nobody and been told nothing, so it leads nothing; " + states());
        assertEquals(0, joiner.manager().epoch(),
                "and it has not raised an epoch either, which is the damage a broker standing for "
                        + "elections it cannot win does to a cluster it later reaches");
        assertTrue(joiner.manager().membership().isEmpty());
    }

}
