package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Authentication and authorization through a real socket.
 *
 * <p>Plaintext, with {@code allowPasswordsOverPlaintext}, because what is under test here is who may
 * do what rather than the encryption; TLS has its own tests. Everything goes through the wire
 * protocol rather than calling the handler directly, since the checks only matter if they are
 * actually reached by a command that came off a socket.
 */
class SecurityIntegrationTest {

    /** Low on purpose: these tests authenticate many times and the real cost is paid in production. */
    private static final int FAST = 10_000;

    private static final String ORDERS = "ORDERS.EU";
    private static final String PAYROLL = "PAYROLL";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void startBroker() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "producer:" + PasswordHash.hash("producer-password".toCharArray(), FAST) + ":producer",
                "consumer:" + PasswordHash.hash("consumer-password".toCharArray(), FAST) + ":consumer",
                "operator:" + PasswordHash.hash("operator-password".toCharArray(), FAST) + ":operator",
                "nobody:" + PasswordHash.hash("nobody-password".toCharArray(), FAST) + ":",
                ""));

        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("producer", "ORDERS.*", Permission.PUT),
                AccessPolicy.rule("consumer", "ORDERS.*", Permission.CONSUME, Permission.BROWSE),
                AccessPolicy.rule("operator", "ORDERS.*",
                        Permission.ADMIN, Permission.BROWSE, Permission.PUT)));

        SecurityConfig security = new SecurityConfig(
                PasswordFileAuthenticator.load(users), policy, null, true);

        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        manager.defineQueue(new com.relaymq.core.queue.QueueConfig(
                ORDERS, true, 5, null, java.time.Duration.ofSeconds(30)));
        manager.defineQueue(new com.relaymq.core.queue.QueueConfig(
                PAYROLL, true, 5, null, java.time.Duration.ofSeconds(30)));

        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withSecurity(security));
    }

    @AfterEach
    void stopBroker() throws IOException {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private TestClient connectAs(String user, String password) throws IOException {
        TestClient client = TestClient.open("127.0.0.1", server.port());
        Response response = client.send(new Command.Connect(Protocol.VERSION, user,
                Credentials.password(user, password.toCharArray())));
        assertInstanceOf(Response.Connected.class, response,
                "expected " + user + " to be let in, got " + response);
        return client;
    }

    private static ErrorCode errorCodeOf(Response response) {
        return assertInstanceOf(Response.Error.class, response,
                "expected an error, got " + response).errorCode();
    }

    private static Command.Put put(String queue) {
        return put(queue, Command.NO_TRANSACTION);
    }

    private static Command.Put put(String queue, long txnId) {
        return new Command.Put(queue, (byte) 4, 0L, txnId, Map.of(),
                "a message".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    // ------------------------------------------------------------------------------------
    // Authentication
    // ------------------------------------------------------------------------------------

    @Test
    @DisplayName("a wrong password is refused and the connection is dropped")
    void wrongPasswordIsRefusedAndDisconnected() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            Response response = client.send(new Command.Connect(Protocol.VERSION, "producer",
                    Credentials.password("producer", "wrong".toCharArray())));

            assertEquals(ErrorCode.AUTHENTICATION_FAILED, errorCodeOf(response));
            // Told first, then disconnected. Guessing then costs a TCP connection per attempt, and
            // the client can still tell a refusal from a network fault.
            assertTrue(client.isClosedByServer(),
                    "the broker should hang up after refusing the credentials");
        }
    }

    @Test
    @DisplayName("an unknown user is refused in exactly the same words")
    void unknownUserLooksLikeAWrongPassword() throws Exception {
        String wrongPassword;
        String unknownUser;
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            wrongPassword = ((Response.Error) client.send(new Command.Connect(
                    Protocol.VERSION, "producer",
                    Credentials.password("producer", "wrong".toCharArray())))).message();
        }
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            unknownUser = ((Response.Error) client.send(new Command.Connect(
                    Protocol.VERSION, "mallory",
                    Credentials.password("mallory", "anything".toCharArray())))).message();
        }
        assertEquals(wrongPassword, unknownUser,
                "the two must be indistinguishable, or user names can be enumerated");
    }

    @Test
    @DisplayName("a connection with no credentials is refused")
    void anonymousIsRefused() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            Response response =
                    client.send(Command.Connect.anonymous(Protocol.VERSION, "no-credentials"));
            assertEquals(ErrorCode.AUTHENTICATION_FAILED, errorCodeOf(response));
        }
    }

    @Test
    @DisplayName("nothing works before a successful connect")
    void commandsBeforeConnectAreRefused() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            assertEquals(ErrorCode.NOT_CONNECTED, errorCodeOf(client.send(put(ORDERS))));
            assertEquals(ErrorCode.NOT_CONNECTED,
                    errorCodeOf(client.send(Command.Get.immediate(ORDERS))));
            // Every command that does not go through CommandHandler.handle has to repeat the check
            // handle makes, so every one of them is named here. Without this an unauthenticated
            // client could have a write evaluated -- and learn which queues it may not touch --
            // before it had identified itself at all.
            assertEquals(ErrorCode.NOT_CONNECTED, errorCodeOf(
                    client.send(new Command.Ack(ORDERS, 1L, Command.NO_TRANSACTION))));
            assertEquals(ErrorCode.NOT_CONNECTED,
                    errorCodeOf(client.send(new Command.Nack(ORDERS, 1L))));
            assertEquals(ErrorCode.NOT_CONNECTED,
                    errorCodeOf(client.send(new Command.CommitTransaction(1L))));
        }
    }

    @Test
    @DisplayName("a refused connection leaves nothing behind")
    void aRefusedConnectionChangesNothing() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            client.send(new Command.Connect(Protocol.VERSION, "producer",
                    Credentials.password("producer", "wrong".toCharArray())));
        }
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().totalEnqueued());
        assertEquals(0, manager.openTransactionCount());
    }

    // ------------------------------------------------------------------------------------
    // Authorization
    // ------------------------------------------------------------------------------------

    @Test
    @DisplayName("a producer may put and may not consume")
    void producerIsLimitedToPutting() throws Exception {
        try (TestClient client = connectAs("producer", "producer-password")) {
            assertInstanceOf(Response.PutAccepted.class, client.send(put(ORDERS)));

            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(Command.Get.immediate(ORDERS))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(new Command.Ack(ORDERS, 1L, Command.NO_TRANSACTION))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(new Command.Nack(ORDERS, 1L))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(new Command.Release(ORDERS, 1L))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(new Command.QueueStats(ORDERS))));
        }
    }

    @Test
    @DisplayName("a subscription is authorized against its topic, not against its backing queue")
    void aSubscriptionIsAuthorizedAgainstItsTopic() throws Exception {
        try (TestClient client = connectAs("consumer", "consumer-password")) {
            Response subscribed = client.send(
                    new Command.Subscribe("eu-orders", "ORDERS.EU/#", true));
            String queue = assertInstanceOf(Response.Subscribed.class, subscribed,
                    "expected the subscription to be allowed, got " + subscribed).queue();

            // The whole point of the indirection. The queue behind a subscription is called
            // RelayMQ.SUB.eu-orders, which no policy names and no policy should have to: a rule
            // granting CONSUME on the topic has to carry to the queue the broker chose to store it
            // in, or every deployment would need a second rule naming an internal queue -- and
            // would then have granted a principal the right to read any subscription whose name it
            // can guess.
            assertTrue(queue.startsWith("RelayMQ.SUB."), queue);
            assertInstanceOf(Response.NoMessage.class, client.send(Command.Get.immediate(queue)));
            assertInstanceOf(Response.Ok.class, client.send(new Command.Unsubscribe("eu-orders")));
        }
    }

    @Test
    @DisplayName("a principal who may not consume the topic may not reach its subscription either")
    void aSubscriptionQueueIsNotABackDoor() throws Exception {
        String queue;
        try (TestClient consumer = connectAs("consumer", "consumer-password")) {
            queue = assertInstanceOf(Response.Subscribed.class, consumer.send(
                    new Command.Subscribe("eu-orders", "ORDERS.EU/#", true))).queue();
        }
        try (TestClient client = connectAs("producer", "producer-password")) {
            // producer may PUT on ORDERS.* and consume nothing, so naming the backing queue directly
            // must not get it a message. Resolving the subject through the subscription is what
            // makes this a CONSUME check on 'ORDERS.EU/#' rather than on a name nobody wrote a rule
            // for -- and deny-by-default is what makes it a refusal.
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(Command.Get.immediate(queue))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(new Command.Ack(queue, 1L, Command.NO_TRANSACTION))));
        }
    }

    @Test
    @DisplayName("a consumer may get and acknowledge and may not put")
    void consumerIsLimitedToConsuming() throws Exception {
        try (TestClient producer = connectAs("producer", "producer-password")) {
            producer.send(put(ORDERS));
        }
        try (TestClient client = connectAs("consumer", "consumer-password")) {
            Response delivered = client.send(Command.Get.immediate(ORDERS));
            long id = assertInstanceOf(Response.Delivered.class, delivered).messageId();
            assertInstanceOf(Response.Ok.class,
                    client.send(new Command.Ack(ORDERS, id, Command.NO_TRANSACTION)));

            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(client.send(put(ORDERS))));
        }
    }

    @Test
    @DisplayName("a queue outside the pattern is refused however the role is privileged")
    void patternBoundsThePermission() throws Exception {
        try (TestClient client = connectAs("operator", "operator-password")) {
            assertInstanceOf(Response.PutAccepted.class, client.send(put(ORDERS)));
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(client.send(put(PAYROLL))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(new Command.QueueStats(PAYROLL))));
        }
    }

    @Test
    @DisplayName("a user with no roles is permitted nothing")
    void aUserWithNoRolesCanDoNothing() throws Exception {
        try (TestClient client = connectAs("nobody", "nobody-password")) {
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(client.send(put(ORDERS))));
            assertEquals(ErrorCode.NOT_AUTHORIZED,
                    errorCodeOf(client.send(Command.Get.immediate(ORDERS))));
            // Connected, though: being authenticated and being permitted are different things.
            assertInstanceOf(Response.Pong.class, client.send(new Command.Ping()));
        }
    }

    @Test
    @DisplayName("a refusal does not reveal whether the queue exists")
    void refusalIsTheSameForQueuesThatDoNotExist() throws Exception {
        try (TestClient client = connectAs("producer", "producer-password")) {
            // PAYROLL exists; PAYROLL.IMAGINARY does not. A producer is permitted neither, and must
            // not be able to tell which of them is there.
            Response existing = client.send(new Command.QueueStats(PAYROLL));
            Response imaginary = client.send(new Command.QueueStats("PAYROLL.IMAGINARY"));

            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(existing));
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(imaginary));

            // The answers may echo back the name the caller asked about — they already knew that.
            // Beyond that they must be word for word the same, or the difference between them is a
            // way to find out which queues are there.
            assertEquals(
                    ((Response.Error) existing).message().replace(PAYROLL, "<queue>"),
                    ((Response.Error) imaginary).message()
                            .replace("PAYROLL.IMAGINARY", "<queue>"),
                    "apart from the name the caller gave, the two answers must be identical");
        }
    }

    @Test
    @DisplayName("asking for every queue returns only the ones the caller may see")
    void listingIsFilteredRatherThanRefused() throws Exception {
        try (TestClient client = connectAs("consumer", "consumer-password")) {
            Response response = client.send(new Command.QueueStats(""));
            Response.Stats stats = assertInstanceOf(Response.Stats.class, response,
                    "a narrowly permitted caller should still be able to list what it can see");

            List<String> named = stats.queues().stream().map(Response.QueueDepth::queue).toList();
            assertEquals(List.of(ORDERS), named,
                    "PAYROLL exists but is not this caller's business to know about");
        }
    }

    @Test
    @DisplayName("a dead letter queue cannot be used to write somewhere unauthorized")
    void deadLetterTargetNeedsPutPermission() throws Exception {
        try (TestClient client = connectAs("operator", "operator-password")) {
            // The operator administers ORDERS.* and may put there, so this is allowed.
            assertInstanceOf(Response.Ok.class, client.send(new Command.DefineQueue(
                    "ORDERS.NEW", true, 5, "ORDERS.NEW.DLQ", 30_000L)));

            // Pointing a queue they administer at one they may not write to would have the broker
            // deliver messages into PAYROLL on their behalf.
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(client.send(new Command.DefineQueue(
                    "ORDERS.SNEAKY", true, 5, PAYROLL, 30_000L))));
            assertTrue(manager.queueStats("ORDERS.SNEAKY").isEmpty(),
                    "the queue should not have been created at all");
        }
    }

    @Test
    @DisplayName("defining a queue needs admin, not merely put")
    void definingNeedsAdmin() throws Exception {
        try (TestClient client = connectAs("producer", "producer-password")) {
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(client.send(
                    new Command.DefineQueue("ORDERS.MINE", true, 5, null, 30_000L))));
            assertTrue(manager.queueStats("ORDERS.MINE").isEmpty());
        }
    }

    @Test
    @DisplayName("a transaction is bounded by the permissions of each command in it")
    void transactionsDoNotWidenPermissions() throws Exception {
        try (TestClient client = connectAs("producer", "producer-password")) {
            long txnId = assertInstanceOf(Response.TransactionBegun.class,
                    client.send(new Command.BeginTransaction())).txnId();

            assertInstanceOf(Response.PutAccepted.class, client.send(put(ORDERS, txnId)));
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(client.send(put(PAYROLL, txnId))));

            assertInstanceOf(Response.Ok.class, client.send(new Command.CommitTransaction(txnId)));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.queueStats(PAYROLL).orElseThrow().depth(),
                    "the refused put must not have been smuggled in by the commit");
        }
    }

    // ------------------------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------------------------

    @Test
    @DisplayName("a broker that requires passwords but has no TLS refuses to start")
    void refusesToRequirePasswordsWithoutEncryption() throws Exception {
        Path users = tempDir.resolve("more-users");
        Files.writeString(users,
                "alice:" + PasswordHash.hash("a-password".toCharArray(), FAST) + ":producer\n");
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(users);
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("producer", "*", Permission.PUT)));

        IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
                () -> new SecurityConfig(authenticator, policy, null, false));
        assertTrue(refusal.getMessage().contains("in the clear"), refusal.getMessage());

        // Saying so explicitly is accepted; that is the whole difference.
        assertFalse(new SecurityConfig(authenticator, policy, null, true).isEncrypted());
    }

    @Test
    @DisplayName("binding beyond loopback with nothing enforcing is refused")
    void refusesToExposeAnOpenBroker() {
        IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.ephemeral().exposedOnAllInterfaces());
        assertTrue(refusal.getMessage().contains("no authentication"), refusal.getMessage());

        // With security configured it is a normal thing to do.
        Path users = tempDir.resolve("exposed-users");
        try {
            Files.writeString(users,
                    "alice:" + PasswordHash.hash("a-password".toCharArray(), FAST) + ":producer\n");
            SecurityConfig enforcing = new SecurityConfig(
                    PasswordFileAuthenticator.load(users),
                    AccessPolicy.of(List.of(AccessPolicy.rule("producer", "*", Permission.PUT))),
                    null, true);
            assertTrue(enforcing.isEnforcing());
            assertEquals(ServerConfig.ALL_INTERFACES, ServerConfig.ephemeral()
                    .withSecurity(enforcing)
                    .exposedOnAllInterfaces()
                    .bindAddress());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }
}
