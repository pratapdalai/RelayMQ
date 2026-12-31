package com.relaymq.server;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Authenticator;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.ResourceAllocationException;
import jakarta.jms.Session;
import jakarta.jms.TransactionRolledBackException;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Whoever asks, and in whatever protocol, a yes is not said before the replicas it promises have it.
 *
 * <p>The replica is played by the test, because what is asserted is what a client hears while it is
 * short of something, and a real one never is for long. It asks for the end of the log when it is told
 * to, and the leader counts it as in contact for a minute after that.
 */
class ReplicatedAnswersTest {

    private static final String ORDERS = "ORDERS";

    /** The one user here with no rights but to put and consume; everybody else may do anything. */
    private static final String APPLICATION = "application";

    @TempDir
    Path tempDir;

    private final Deque<AutoCloseable> open = new ArrayDeque<>();
    private WriteAheadLog.Config log = WriteAheadLog.Config.durable();
    private QueueManager manager;
    private RelayMqServer server;
    private TestClient replica;

    @AfterEach
    void closeEverything() throws Exception {
        while (!open.isEmpty()) {
            open.pop().close();
        }
    }

    private <T extends AutoCloseable> T closing(T resource) {
        open.push(resource);
        return resource;
    }

    /** A leader told to wait for one replica, with one that has everything there is so far. */
    private void leadWithOneReplica() throws Exception {
        leadWithOneReplica(TestBrokers.lettingAnybodyReplicate());
    }

    private void leadWithOneReplica(SecurityConfig security) throws Exception {
        start(ReplicationConfig.leader("leader").withMinimumReplicas(1), 0, security);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        replica = client("replica");
        fetchTheEnd("replica");
    }

    private void start(ReplicationConfig replication, int port) throws Exception {
        start(replication, port, TestBrokers.lettingAnybodyReplicate());
    }

    private void start(ReplicationConfig replication, int port, SecurityConfig security)
            throws Exception {
        manager = closing(QueueManager.open(tempDir, log,
                Clock.systemUTC(), replication.role()));
        server = closing(RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withPort(port).withAmqpPort(0)
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT))
                .withSecurity(security)
                .withReplication(replication.withLeaseTimeout(Duration.ofSeconds(60)))));
    }

    /** Users who are whoever they say they are, until this one's account is changed. */
    private static final class Accounts implements Authenticator {

        private volatile String changed = "";

        @Override
        public Principal authenticate(Credentials credentials) {
            String name = credentials instanceof Credentials.Password password
                    ? password.username() : "tester";
            return new Principal(name, Set.of(name.equals(APPLICATION) ? "limited" : "trusted"));
        }

        @Override
        public boolean isCurrent(Principal principal) {
            return !principal.name().equals(changed);
        }

        SecurityConfig security() {
            return new SecurityConfig(this, AccessPolicy.of(List.of(
                    AccessPolicy.rule("limited", "*", Permission.PUT, Permission.CONSUME),
                    AccessPolicy.rule("trusted", "*", Permission.values()),
                    AccessPolicy.rule("trusted", Protocol.BROKER_TARGET, Permission.values()))),
                    null, true);
        }
    }

    private TestClient application() throws IOException {
        TestClient client = closing(TestClient.open("127.0.0.1", server.port()));
        client.readTimeout(30_000);
        assertInstanceOf(Response.Connected.class, client.send(new Command.Connect(Protocol.VERSION,
                "app", Credentials.password(APPLICATION, "password".toCharArray()))));
        return client;
    }

    private TestClient client(String id) throws IOException {
        TestClient client = closing(TestClient.openAndConnect("127.0.0.1", server.port(), id));
        client.readTimeout(30_000);
        return client;
    }

    /** What a replica asks when it has everything, which is how a leader knows that it has. */
    private void fetchTheEnd(String as) throws IOException {
        assertInstanceOf(Response.Records.class, replica.send(new Command.FetchRecords(as,
                manager.nextSequence(), manager.lastEpoch(), 10, 0, LogSegment.FORMAT_VERSION,
                manager.epoch(), manager.lastLeader())));
    }

    /** Has the replica keep up by itself from now on, until this is closed. */
    private AutoCloseable keepingUp(String as) {
        AtomicBoolean stop = new AtomicBoolean();
        CompletableFuture<Void> loop = background(() -> {
            while (!stop.get()) {
                fetchTheEnd(as);
                Thread.sleep(5);
            }
            return null;
        });
        return () -> {
            stop.set(true);
            loop.get(20, TimeUnit.SECONDS);
        };
    }

    private static <T> CompletableFuture<T> background(Callable<T> work) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return work.call();
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        }, task -> Thread.ofPlatform().daemon().start(task));
    }

    private static Throwable failureOf(CompletableFuture<?> work) {
        return assertThrows(ExecutionException.class, () -> work.get(30, TimeUnit.SECONDS)).getCause();
    }

    private static void stillWaiting(CompletableFuture<?> work, String why) {
        assertThrows(TimeoutException.class, () -> work.get(500, TimeUnit.MILLISECONDS), why);
    }

    private Connection amqp(String uri) throws JMSException {
        Connection connection = new JmsConnectionFactory("app", "password", uri).createConnection();
        open.push(connection::close);
        connection.start();
        return connection;
    }

    private Session amqpSession(boolean transacted) throws JMSException {
        return amqp(amqpUri()).createSession(transacted,
                transacted ? Session.SESSION_TRANSACTED : Session.AUTO_ACKNOWLEDGE);
    }

    private String amqpUri() {
        return "amqp://127.0.0.1:" + server.amqpPort();
    }

    private static Void send(Session session, Destination to) throws JMSException {
        try (MessageProducer producer = session.createProducer(to)) {
            producer.send(session.createTextMessage("one"));
        }
        return null;
    }

    private int depth() {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    private static Xid branch(String name) {
        return new Xid(1, "global".getBytes(StandardCharsets.UTF_8),
                name.getBytes(StandardCharsets.UTF_8));
    }

    /** Leaves a branch in doubt that puts one message, as a client that has gone would have. */
    private Xid inDoubt(String name) throws IOException {
        Xid xid = branch(name);
        long txn = manager.beginTransaction();
        manager.put(ORDERS, "one".getBytes(StandardCharsets.UTF_8),
                QueueManager.PutOptions.defaults().inTransaction(txn));
        manager.prepare(txn, xid);
        return xid;
    }

    private Command.PrepareTransaction workToPrepare(TestClient client, Xid xid) throws IOException {
        long txn = assertInstanceOf(Response.TransactionBegun.class,
                client.send(new Command.BeginTransaction())).txnId();
        assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(ORDERS, (byte) 4, 0L,
                txn, Map.of(), "one".getBytes(StandardCharsets.UTF_8))));
        return new Command.PrepareTransaction(txn, xid);
    }

    /** That this has not been answered, although it could have been. */
    private static void nothingYet(TestClient client, String why) throws IOException {
        client.readTimeout(500);
        assertThrows(SocketTimeoutException.class, client::receive, why);
        client.readTimeout(30_000);
    }

    private static ErrorCode refusalIn(Response response) {
        return assertInstanceOf(Response.Error.class, response).errorCode();
    }

    private HttpResponse<String> post(String path) throws Exception {
        return request("POST", path);
    }

    private HttpResponse<String> request(String method, String path) throws Exception {
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(HttpRequest.newBuilder(
                            URI.create("http://127.0.0.1:" + server.adminPort() + path))
                    .header("Authorization", "Basic " + Base64.getEncoder()
                            .encodeToString("app:password".getBytes(StandardCharsets.UTF_8)))
                    .method(method, HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
        }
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

    // -- AMQP ----------------------------------------------------------------------------------

    @Test
    @DisplayName("Qpid's send returns when a replica has the message")
    void anAmqpSendWaits() throws Exception {
        leadWithOneReplica();
        Session session = amqpSession(false);
        CompletableFuture<Void> sending = background(() -> send(session, session.createQueue(ORDERS)));
        await("the message", () -> depth() == 1);
        stillWaiting(sending, "one disk has it");
        fetchTheEnd("replica");
        sending.get(20, TimeUnit.SECONDS);
    }

    @Test
    @DisplayName("and so does its publication, and its commit")
    void anAmqpPublicationAndCommitWait() throws Exception {
        leadWithOneReplica();
        manager.createSubscription(new Subscription("audit", TopicFilter.parse("news"), "", true));
        Session publishing = amqpSession(false);
        Session transacted = amqpSession(true);
        send(transacted, transacted.createQueue(ORDERS));
        fetchTheEnd("replica");

        long before = manager.nextSequence();
        CompletableFuture<Void> publication =
                background(() -> send(publishing, publishing.createTopic("news")));
        await("the publication", () -> manager.nextSequence() > before);
        stillWaiting(publication, "one disk has it");
        CompletableFuture<Void> commit = background(() -> {
            transacted.commit();
            return null;
        });
        await("the commit", () -> depth() == 1);
        stillWaiting(commit, "one disk has it");

        fetchTheEnd("replica");
        publication.get(20, TimeUnit.SECONDS);
        commit.get(20, TimeUnit.SECONDS);
    }

    @Test
    @DisplayName("without a replica in contact Qpid is told to come back, and nothing is stored")
    void amqpIsRefusedUpFront() throws Exception {
        start(ReplicationConfig.leader("leader").withMinimumReplicas(1), 0);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        Session session = amqpSession(false);
        ResourceAllocationException refused = assertThrows(ResourceAllocationException.class,
                () -> send(session, session.createQueue(ORDERS)));
        assertTrue(refused.getMessage().contains("0 are in contact"), refused.getMessage());
        assertEquals(0, depth());
    }

    @Test
    @DisplayName("nobody is told yes, nor that nothing happened, when the replicas do not answer in time")
    void nobodyIsToldYesWhenTheReplicasDoNotAnswer() throws Exception {
        leadWithOneReplica();
        Session plain = amqpSession(false);
        Session transacted = amqpSession(true);
        send(transacted, transacted.createQueue(ORDERS));
        Xid resolved = inDoubt("resolved over HTTP");
        TestClient manages = client("transaction manager");
        Command.PrepareTransaction prepare = workToPrepare(manages, branch("prepared"));
        fetchTheEnd("replica");

        // All at once, because each takes the ten seconds that a write waits.
        CompletableFuture<Void> sending = background(() -> send(plain, plain.createQueue(ORDERS)));
        CompletableFuture<Void> committing = background(() -> {
            transacted.commit();
            return null;
        });
        CompletableFuture<Response> preparing = background(() -> manages.send(prepare));
        CompletableFuture<HttpResponse<String>> posting = background(
                () -> post("/api/v1/transactions/" + resolved.canonical() + "/commit"));

        assertInstanceOf(JMSException.class, failureOf(sending));
        Throwable inDoubt = failureOf(committing);
        assertInstanceOf(JMSException.class, inDoubt);
        assertFalse(inDoubt instanceof TransactionRolledBackException, "it was not: " + inDoubt);
        assertTrue(inDoubt.getMessage().contains("committed on this broker's disk"),
                inDoubt.getMessage());

        Response.Error unprepared = assertInstanceOf(Response.Error.class,
                preparing.get(30, TimeUnit.SECONDS));
        assertEquals(ErrorCode.NOT_REPLICATED, unprepared.errorCode());
        assertTrue(unprepared.message().contains("stays in doubt"), unprepared.message());
        assertEquals(List.of(prepare.xid()), manager.preparedTransactions());

        HttpResponse<String> posted = posting.get(30, TimeUnit.SECONDS);
        assertEquals(503, posted.statusCode());
        assertTrue(posted.body().contains("NOT_REPLICATED"), posted.body());

        // All of it happened here all the same.
        assertEquals(3, depth());
        try (AutoCloseable keepingUp = keepingUp("replica")) {
            // Qpid had begun its next transaction before it heard about the last one, and on the same
            // coordinator. That one is rolled back, as it says; the session goes on after it.
            send(transacted, transacted.createQueue(ORDERS));
            assertThrows(TransactionRolledBackException.class, transacted::commit);
            assertEquals(3, depth());
            send(transacted, transacted.createQueue(ORDERS));
            transacted.commit();
            assertEquals(4, depth());
            // The branch can be ended by whoever prepared it, on the connection it was prepared on.
            assertInstanceOf(Response.Ok.class,
                    manages.send(new Command.RollbackPrepared(prepare.xid())));
        }
    }

    @Test
    @DisplayName("a broker that stops leading leaves Qpid with a commit in doubt, not one rolled back")
    void amqpWhenTheLeadershipEnds() throws Exception {
        int port = TestPorts.next();
        int voterPort = TestPorts.next();
        AtomicBoolean elected = new AtomicBoolean();
        closing(new ScriptedBroker(voterPort, command -> switch (command) {
            case Command.Connect c -> new Response.Connected(Protocol.VERSION, "scripted");
            case Command.RequestVote v -> new Response.Vote(0, !elected.get(), "voter", "", 1);
            default -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
        }));
        start(ReplicationConfig.cluster("leader", List.of(
                        new ReplicationConfig.Peer("leader", "127.0.0.1", port),
                        new ReplicationConfig.Peer("voter", "127.0.0.1", voterPort)))
                .withElectionTimeout(Duration.ofSeconds(5))
                .withFetchWait(Duration.ofMillis(50))
                .withRetryDelay(Duration.ofMillis(20)), port);
        await("the broker to lead", () -> manager.role() == ReplicationRole.LEADER);
        elected.set(true);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        long epoch = manager.epoch();
        replica = client("voter");
        fetchTheEnd("voter");

        Session plain = amqpSession(false);
        // One that reconnects by itself, which takes a lost connection for a commit rolled back.
        Session transacted = amqp("failover:(" + amqpUri() + ")?failover.maxReconnectAttempts=2"
                + "&failover.startupMaxReconnectAttempts=2").createSession(Session.SESSION_TRANSACTED);
        send(transacted, transacted.createQueue(ORDERS));
        fetchTheEnd("voter");
        CompletableFuture<Void> sending = background(() -> send(plain, plain.createQueue(ORDERS)));
        CompletableFuture<Void> committing = background(() -> {
            transacted.commit();
            return null;
        });
        await("both writes", () -> depth() == 2);
        stillWaiting(sending, "one disk has it");

        assertInstanceOf(Response.Vote.class, replica.send(
                new Command.RequestVote("voter", epoch + 1, 1_000, 1_000, false)));
        Throwable inDoubt = failureOf(committing);
        assertFalse(inDoubt instanceof TransactionRolledBackException, "it is not known: " + inDoubt);
        assertTrue(inDoubt.getMessage().contains("not known whether the transaction committed"),
                inDoubt.getMessage());
        assertInstanceOf(JMSException.class, failureOf(sending));
    }

    @Test
    @DisplayName("a connection closed for its user's sake leaves Qpid with a commit in doubt as well")
    void amqpWhenTheUserIsChanged() throws Exception {
        Accounts accounts = new Accounts();
        leadWithOneReplica(accounts.security());
        Session transacted = amqp("failover:(" + amqpUri() + ")")
                .createSession(Session.SESSION_TRANSACTED);
        send(transacted, transacted.createQueue(ORDERS));
        fetchTheEnd("replica");
        CompletableFuture<Void> committing = background(() -> {
            transacted.commit();
            return null;
        });
        await("the commit", () -> depth() == 1);

        accounts.changed = "app";
        // Refused, since there is no file to read, and the connections are looked at all the same.
        client("operator").send(new Command.ReloadSecurity());
        Throwable inDoubt = failureOf(committing);
        assertFalse(inDoubt instanceof TransactionRolledBackException, "it is not known: " + inDoubt);
        assertTrue(inDoubt.getMessage().contains("not known whether the transaction committed"),
                inDoubt.getMessage());
        assertEquals(1, depth(), "and it had");
    }

    @Test
    @DisplayName("Qpid sending without waiting goes on when a slow replica has caught up")
    void amqpGoesOnAfterASlowReplica() throws Exception {
        log = WriteAheadLog.Config.unsynced(); // It is the replica that is to be slow, not the disk.
        leadWithOneReplica();
        int messages = 1_500;
        Session session = amqp(amqpUri() + "?jms.forceAsyncSend=true")
                .createSession(Session.AUTO_ACKNOWLEDGE);
        CompletableFuture<Void> sending = background(() -> {
            try (MessageProducer producer = session.createProducer(session.createQueue(ORDERS))) {
                for (int i = 0; i < messages; i++) {
                    producer.send(session.createTextMessage("one"));
                }
            }
            return null;
        });
        // A thousand unanswered and the fifty it had credit for by then, after which it can send nothing
        // until it is given more. A machine too slow to get there before the first of them are timed out
        // has less to show; AmqpWriteConcernTest has the rest.
        long silentUntil = System.nanoTime() + Duration.ofSeconds(9).toNanos();
        while (depth() < 1_050 && System.nanoTime() < silentUntil) {
            Thread.sleep(5);
        }
        try (AutoCloseable keepingUp = keepingUp("replica")) {
            sending.get(60, TimeUnit.SECONDS);
        }
        assertEquals(messages, depth());
    }

    // -- two-phase commit ------------------------------------------------------------------------

    @Test
    @DisplayName("a prepare, and either end of a prepared branch, are answered when a replica has them")
    void twoPhaseCommitWaits() throws Exception {
        leadWithOneReplica();
        TestClient client = client("transaction manager");
        Xid kept = branch("kept");
        Xid dropped = branch("dropped");
        List<Command> commands = List.of(
                workToPrepare(client, kept), workToPrepare(client, dropped),
                new Command.CommitPrepared(kept), new Command.RollbackPrepared(dropped));
        for (Command command : commands) {
            fetchTheEnd("replica");
            long before = manager.nextSequence();
            client.sendWithoutWaiting(command);
            await("the record of " + command, () -> manager.nextSequence() > before);
            client.readTimeout(500);
            assertThrows(SocketTimeoutException.class, client::receive, "one disk has it: " + command);
            client.readTimeout(30_000);
            fetchTheEnd("replica");
            assertInstanceOf(Response.Ok.class, client.receive().response(), command.toString());
        }
        assertEquals(1, depth());
    }

    @Test
    @DisplayName("that a branch is no longer in doubt is as much of an answer, and waits as well")
    void askingAgainWaitsToo() throws Exception {
        leadWithOneReplica();
        Xid xid = inDoubt("resolved");
        manager.commitPrepared(xid);
        TestClient client = client("transaction manager");
        client.sendWithoutWaiting(new Command.CommitPrepared(xid));
        client.readTimeout(500);
        assertThrows(SocketTimeoutException.class, client::receive, "it may be in doubt again");
        client.readTimeout(30_000);
        fetchTheEnd("replica");
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION, assertInstanceOf(Response.Error.class,
                client.receive().response()).errorCode());
    }

    @Test
    @DisplayName("whoever prepared a branch may ask until the end of it is replicated, by that alone")
    void theClaimOnABranchLastsUntilTheAnswer() throws Exception {
        leadWithOneReplica(new Accounts().security());
        TestClient app = application();
        Xid xid = branch("the application's");
        app.sendWithoutWaiting(workToPrepare(app, xid));
        await("the prepare", () -> manager.preparedTransactions().contains(xid));
        fetchTheEnd("replica");
        assertInstanceOf(Response.Ok.class, app.receive().response());

        // Three that take the ten seconds that a wait does, at once.
        CompletableFuture<Response> committing =
                background(() -> app.send(new Command.CommitPrepared(xid)));
        await("the commit", () -> depth() == 1);
        TestClient operator = client("operator");
        CompletableFuture<Response> listing =
                background(() -> operator.send(new Command.PreparedTransactions()));
        CompletableFuture<HttpResponse<String>> listingOverHttp =
                background(() -> request("GET", "/api/v1/transactions"));
        Response.Error unknown = assertInstanceOf(Response.Error.class,
                committing.get(30, TimeUnit.SECONDS));
        assertEquals(ErrorCode.NOT_REPLICATED, unknown.errorCode());
        assertTrue(unknown.message().contains("send the same request again"), unknown.message());
        Response.Error unlisted = assertInstanceOf(Response.Error.class,
                listing.get(30, TimeUnit.SECONDS));
        assertEquals(ErrorCode.NOT_REPLICATED, unlisted.errorCode());
        assertTrue(unlisted.message().contains("ask again"), unlisted.message());
        assertEquals(503, listingOverHttp.get(30, TimeUnit.SECONDS).statusCode());

        // So it does as it was told.
        app.sendWithoutWaiting(new Command.CommitPrepared(xid));
        nothingYet(app, "one disk has it");
        fetchTheEnd("replica");
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION, refusalIn(app.receive().response()));
        assertEquals(new Response.PreparedTransactions(List.of()),
                operator.send(new Command.PreparedTransactions()));
        assertEquals(ErrorCode.NOT_AUTHORIZED, refusalIn(app.send(new Command.CommitPrepared(xid))),
                "it has had its answer, and has no more to do with branches of that name");
    }

    @Test
    @DisplayName("the end of a branch does not take away the next one that its client gives the name to")
    void aNameUsedAgainBeforeTheAnswer() throws Exception {
        leadWithOneReplica(new Accounts().security());
        TestClient app = application();
        Xid xid = branch("used twice");
        app.sendWithoutWaiting(workToPrepare(app, xid));
        await("the prepare", () -> manager.preparedTransactions().contains(xid));
        fetchTheEnd("replica");
        assertInstanceOf(Response.Ok.class, app.receive().response());

        app.sendWithoutWaiting(new Command.CommitPrepared(xid));
        await("the commit", () -> depth() == 1);
        app.sendWithoutWaiting(workToPrepare(app, xid));
        await("the second prepare", () -> manager.preparedTransactions().contains(xid));
        fetchTheEnd("replica");
        assertInstanceOf(Response.Ok.class, app.receive().response());
        assertInstanceOf(Response.Ok.class, app.receive().response());

        app.sendWithoutWaiting(new Command.RollbackPrepared(xid));
        await("the rollback", () -> manager.preparedTransactions().isEmpty());
        fetchTheEnd("replica");
        assertInstanceOf(Response.Ok.class, app.receive().response());
    }

    @Test
    @DisplayName("a list of the branches in doubt waits until a replica has what it says")
    void theListWaits() throws Exception {
        leadWithOneReplica();
        Xid prepared = inDoubt("prepared");
        TestClient client = client("transaction manager");
        client.sendWithoutWaiting(new Command.PreparedTransactions());
        CompletableFuture<HttpResponse<String>> overHttp =
                background(() -> request("GET", "/api/v1/transactions"));
        nothingYet(client, "the prepare is on one disk");
        stillWaiting(overHttp, "over HTTP too");
        fetchTheEnd("replica");
        assertEquals(new Response.PreparedTransactions(List.of(prepared)),
                client.receive().response());
        HttpResponse<String> listed = overHttp.get(20, TimeUnit.SECONDS);
        assertEquals(200, listed.statusCode());
        assertTrue(listed.body().contains(prepared.canonical()), listed.body());

        // That there is none any longer is acted on just as much.
        manager.rollbackPrepared(prepared);
        client.sendWithoutWaiting(new Command.PreparedTransactions());
        nothingYet(client, "the rollback is on one disk");
        fetchTheEnd("replica");
        assertEquals(new Response.PreparedTransactions(List.of()), client.receive().response());
    }

    @Test
    @DisplayName("a leader with no replica in contact says at once that it cannot list them")
    void theListIsRefusedWithoutReplicas() throws Exception {
        start(ReplicationConfig.leader("leader").withMinimumReplicas(1), 0);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        inDoubt("left");
        TestClient client = client("transaction manager");
        client.readTimeout(5_000); // Half of what it would wait for a replica that is only slow.
        Response.Error refused = assertInstanceOf(Response.Error.class,
                client.send(new Command.PreparedTransactions()));
        assertEquals(ErrorCode.NOT_REPLICATED, refused.errorCode());
        assertTrue(refused.message().contains("0 are in contact"), refused.message());
    }

    @Test
    @DisplayName("a member of a cluster that does not lead lists what its own log has, and waits for nobody")
    void aFollowerListsWhatItHas() throws Exception {
        Xid xid;
        try (QueueManager before = QueueManager.open(tempDir)) {
            manager = before;
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            xid = inDoubt("left");
        }
        int port = TestPorts.next();
        start(ReplicationConfig.cluster("follower", List.of(
                        new ReplicationConfig.Peer("follower", "127.0.0.1", port),
                        new ReplicationConfig.Peer("gone", "127.0.0.1", TestPorts.next())))
                .withElectionTimeout(Duration.ofSeconds(5)), port);
        TestClient client = client("operator");
        client.readTimeout(5_000);
        assertEquals(new Response.PreparedTransactions(List.of(xid)),
                client.send(new Command.PreparedTransactions()));
    }

    @Test
    @DisplayName("a prepared branch is left in doubt by a leader without its replicas, whichever way")
    void aBranchIsNotEndedWithoutReplicas() throws Exception {
        start(ReplicationConfig.leader("leader").withMinimumReplicas(1), 0);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        Xid xid = inDoubt("left");
        TestClient client = client("transaction manager");
        for (Command command : List.of(new Command.CommitPrepared(xid),
                new Command.RollbackPrepared(xid))) {
            assertEquals(ErrorCode.NOT_REPLICATED,
                    assertInstanceOf(Response.Error.class, client.send(command)).errorCode());
        }
        assertEquals(List.of(xid), manager.preparedTransactions());
    }

    @Test
    @DisplayName("the admin API's commit of a branch waits for the replicas like the native one")
    void theAdminApiWaits() throws Exception {
        leadWithOneReplica();
        Xid xid = inDoubt("resolved over HTTP");
        fetchTheEnd("replica");
        CompletableFuture<HttpResponse<String>> posting = background(
                () -> post("/api/v1/transactions/" + xid.canonical() + "/commit"));
        await("the commit", () -> depth() == 1);
        stillWaiting(posting, "one disk has it");
        fetchTheEnd("replica");
        assertEquals(200, posting.get(20, TimeUnit.SECONDS).statusCode());
    }

    // -- a cluster that grows ----------------------------------------------------------------------

    @Test
    @DisplayName("a cluster of one waits for nobody, and for a majority once another broker is added")
    void theWriteConcernFollowsTheMembership() throws Exception {
        int port = TestPorts.next();
        start(ReplicationConfig.cluster("first", List.of(
                        new ReplicationConfig.Peer("first", "127.0.0.1", port)))
                .withElectionTimeout(Duration.ofSeconds(5)), port);
        // By hand: a cluster of one does not hold an election.
        TestClient operator = client("operator");
        assertInstanceOf(Response.Promoted.class, operator.send(new Command.Promote(true)));
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        TestClient app = client("app");
        Command.Put put = new Command.Put(ORDERS, (byte) 4, 0L, Command.NO_TRANSACTION, Map.of(),
                "one".getBytes(StandardCharsets.UTF_8));
        Session session = amqpSession(false);
        assertInstanceOf(Response.PutAccepted.class, app.send(put));
        send(session, session.createQueue(ORDERS));

        replica = client("second");
        assertEquals(0, assertInstanceOf(Response.Replication.class,
                operator.send(new Command.ReplicationStatus())).minimumReplicas());
        try (AutoCloseable keepingUp = keepingUp("second")) {
            Response.Membership added = assertInstanceOf(Response.Membership.class, operator.send(
                    Command.ChangeMembership.add("second", "127.0.0.1", TestPorts.next())));
            assertTrue(added.toString().contains("second"), added.toString());
        }
        fetchTheEnd("second");
        assertEquals(1, assertInstanceOf(Response.Replication.class,
                operator.send(new Command.ReplicationStatus())).minimumReplicas());

        app.sendWithoutWaiting(put);
        CompletableFuture<Void> sending = background(() -> send(session, session.createQueue(ORDERS)));
        await("both messages", () -> depth() == 4);
        app.readTimeout(500);
        assertThrows(SocketTimeoutException.class, app::receive, "two of two is a majority of two");
        stillWaiting(sending, "in either protocol");
        fetchTheEnd("second");
        app.readTimeout(30_000);
        assertInstanceOf(Response.PutAccepted.class, app.receive().response());
        sending.get(20, TimeUnit.SECONDS);
    }
}
