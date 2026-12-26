package com.relaymq.server;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The server driven over a real TCP socket, by a client that does its own framing.
 *
 * <p>These are the tests that cover what unit tests cannot: that the length prefix is right, that a
 * body larger than one TCP segment reassembles, that a client is answered rather than dropped when
 * it sends rubbish, and that a connection vanishing releases what it held.
 */
@Timeout(30)
class ServerIntegrationTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void setUp() throws Exception {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private TestClient client(String clientId) throws IOException {
        return TestClient.openAndConnect(server.bindAddress(), server.port(), clientId);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Waits for something the server does on another thread, such as handling a disconnect. */
    private static void awaitTrue(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        fail("timed out waiting for " + what);
    }

    @Test
    @DisplayName("the server binds and reports the port the operating system chose")
    void bindsToAnEphemeralPort() {
        assertTrue(server.isRunning());
        assertTrue(server.port() > 0, "an ephemeral bind must report a real port, got " + server.port());
        assertEquals(ServerConfig.LOOPBACK, server.bindAddress());
    }

    @Test
    @DisplayName("a client completes the handshake and is given a session id")
    void handshakeSucceeds() throws IOException {
        try (TestClient client = TestClient.open(server.bindAddress(), server.port())) {
            Response response = client.send(Command.Connect.anonymous(Protocol.VERSION, "integration-test"));

            Response.Connected connected = assertInstanceOf(Response.Connected.class, response);
            assertEquals(Protocol.VERSION, connected.protocolVersion());
            assertTrue(connected.sessionId().length() > 10, "expected a session id, got "
                    + connected.sessionId());
        }
    }

    @Test
    @DisplayName("a command sent before the handshake is refused over the wire")
    void refusesCommandsBeforeHandshake() throws IOException {
        try (TestClient client = TestClient.open(server.bindAddress(), server.port())) {
            Response response = client.send(new Command.Ping());

            assertEquals(ErrorCode.NOT_CONNECTED,
                    assertInstanceOf(Response.Error.class, response).errorCode());
        }
    }

    @Test
    @DisplayName("a client asking for an unsupported protocol version is told so")
    void refusesUnsupportedVersion() throws IOException {
        try (TestClient client = TestClient.open(server.bindAddress(), server.port())) {
            Response response = client.send(Command.Connect.anonymous(99, "from-the-future"));

            assertEquals(ErrorCode.UNSUPPORTED_VERSION,
                    assertInstanceOf(Response.Error.class, response).errorCode());
        }
    }

    @Test
    @DisplayName("ping is answered")
    void pingIsAnswered() throws IOException {
        try (TestClient client = client("pinger")) {
            assertInstanceOf(Response.Pong.class, client.send(new Command.Ping()));
        }
    }

    @Test
    @DisplayName("define, put, get and acknowledge work end to end over a socket")
    void producesAndConsumesOverTheWire() throws IOException {
        try (TestClient client = client("producer-consumer")) {
            assertInstanceOf(Response.Ok.class, client.send(
                    new Command.DefineQueue(ORDERS, true, 5, "ORDERS.DLQ", 30_000L)));

            Response put = client.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L,
                    Map.of("correlationId", PropertyValue.of("abc-123")), bytes("order-4711")));
            long messageId = assertInstanceOf(Response.PutAccepted.class, put).messageId();

            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));
            assertEquals(messageId, delivered.messageId());
            assertArrayEquals(bytes("order-4711"), delivered.body());
            assertEquals(PropertyValue.of("abc-123"), delivered.properties().get("correlationId"));

            assertInstanceOf(Response.Ok.class,
                    client.send(new Command.Ack(ORDERS, messageId, 0L)));
            assertInstanceOf(Response.NoMessage.class, client.send(Command.Get.immediate(ORDERS)));
        }
    }

    @Test
    @DisplayName("a message produced by one client is consumed by another")
    void messagePassesBetweenClients() throws IOException {
        try (TestClient producer = client("producer");
             TestClient consumer = client("consumer")) {
            producer.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            producer.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("hello")));

            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    consumer.send(Command.Get.immediate(ORDERS)));

            assertArrayEquals(bytes("hello"), delivered.body());
        }
    }

    @Test
    @DisplayName("a body far larger than one TCP segment reassembles intact")
    void handlesLargeBodies() throws IOException {
        byte[] large = new byte[2 * 1024 * 1024];
        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) (i % 251);
        }

        try (TestClient client = client("bulk")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            client.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), large));

            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));

            assertArrayEquals(large, delivered.body(),
                    "a two megabyte body must survive framing in both directions");
        }
    }

    @Test
    @DisplayName("priority ordering holds over the wire")
    void deliversByPriority() throws IOException {
        try (TestClient client = client("priority")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            client.send(new Command.Put(ORDERS, (byte) 1, 0L, 0L, Map.of(), bytes("bulk")));
            client.send(new Command.Put(ORDERS, (byte) 9, 0L, 0L, Map.of(), bytes("urgent")));

            Response.Delivered first = (Response.Delivered) client.send(Command.Get.immediate(ORDERS));

            assertArrayEquals(bytes("urgent"), first.body());
        }
    }

    @Test
    @DisplayName("a transaction spans several commands on one connection")
    void transactionWorksOverTheWire() throws IOException {
        try (TestClient client = client("transactional");
             TestClient observer = client("observer")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));

            long txnId = assertInstanceOf(Response.TransactionBegun.class,
                    client.send(new Command.BeginTransaction())).txnId();
            client.send(new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("a")));
            client.send(new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("b")));

            assertInstanceOf(Response.NoMessage.class, observer.send(Command.Get.immediate(ORDERS)),
                    "another client must not see uncommitted work");

            assertInstanceOf(Response.Ok.class, client.send(new Command.CommitTransaction(txnId)));

            assertInstanceOf(Response.Delivered.class, observer.send(Command.Get.immediate(ORDERS)));
            assertInstanceOf(Response.Delivered.class, observer.send(Command.Get.immediate(ORDERS)));
        }
    }

    @Test
    @DisplayName("one client cannot commit another client's transaction")
    void transactionsAreIsolatedBetweenConnections() throws IOException {
        try (TestClient owner = client("owner");
             TestClient intruder = client("intruder")) {
            owner.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            long txnId = ((Response.TransactionBegun) owner.send(new Command.BeginTransaction())).txnId();

            Response response = intruder.send(new Command.CommitTransaction(txnId));

            assertEquals(ErrorCode.UNKNOWN_TRANSACTION,
                    assertInstanceOf(Response.Error.class, response).errorCode());
        }
    }

    @Test
    @DisplayName("a consumer that disconnects releases the message it was holding")
    void disconnectReturnsLeasedMessages() throws Exception {
        try (TestClient setup = client("setup")) {
            setup.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            setup.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("work")));
        }

        TestClient dying = client("dying-consumer");
        assertInstanceOf(Response.Delivered.class, dying.send(Command.Get.immediate(ORDERS)));
        dying.close();

        // The server handles the disconnect on another thread, so wait for it rather than assume.
        awaitTrue("the abandoned message to return to the queue",
                () -> manager.queueStats(ORDERS).orElseThrow().depth() == 1);

        try (TestClient next = client("next-consumer")) {
            Response.Delivered redelivered = assertInstanceOf(Response.Delivered.class,
                    next.send(Command.Get.immediate(ORDERS)));
            assertArrayEquals(bytes("work"), redelivered.body());
            assertEquals(0, redelivered.redeliveryCount(),
                    "the consumer said nothing about this message, so nothing is held against it");
            assertEquals(1, redelivered.abandonedCount(),
                    "but the delivery did happen, and the next consumer is told so");
        }
    }

    @Test
    @DisplayName("a client that disconnects mid-transaction leaves nothing committed")
    void disconnectRollsBackOpenTransactions() throws Exception {
        try (TestClient setup = client("setup")) {
            setup.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
        }

        TestClient dying = client("dying-producer");
        long txnId = ((Response.TransactionBegun) dying.send(new Command.BeginTransaction())).txnId();
        dying.send(new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("never-committed")));
        dying.close();

        awaitTrue("the abandoned transaction to be rolled back", () -> manager.openTransactionCount() == 0);

        try (TestClient next = client("next")) {
            assertInstanceOf(Response.NoMessage.class, next.send(Command.Get.immediate(ORDERS)));
        }
    }

    @Test
    @DisplayName("a malformed frame is answered with an error and then the connection is closed")
    void answersMalformedFramesBeforeClosing() throws IOException {
        try (TestClient client = client("malformed")) {
            // A well-framed message carrying a command code that does not exist.
            byte[] frame = {0, 0, 0, 6, 0x7E, 0, 0, 0, 0, 1};
            client.sendRawBytes(frame);

            Response.Error error = assertInstanceOf(Response.Error.class, client.receive().response());

            assertEquals(ErrorCode.PROTOCOL_ERROR, error.errorCode(),
                    "a client that sends rubbish deserves to be told what was wrong: " + error);
            assertTrue(error.message().contains("unknown command code"), error.message());
            assertTrue(client.isClosedByServer(),
                    "framing is lost after a protocol error, so the connection must not continue");
        }
    }

    @Test
    @DisplayName("a frame claiming to be enormous is refused rather than allocated for")
    void refusesOversizedFrames() throws IOException {
        try (TestClient client = client("oversized")) {
            // Announce a frame far past the server's limit, then send nothing more.
            client.sendRawBytes(new byte[]{0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF});

            // Either an error frame then a close, or an immediate close; both are acceptable, and
            // what matters is that the server does not try to buffer two gigabytes.
            boolean closed;
            try {
                Response response = client.receive().response();
                assertInstanceOf(Response.Error.class, response);
                closed = client.isClosedByServer();
            } catch (IOException alreadyClosed) {
                closed = true;
            }
            assertTrue(closed, "the connection must not survive an oversized frame");
            assertTrue(server.isRunning(), "and the server itself must still be serving");
        }
    }

    @Test
    @DisplayName("pipelined commands are answered, each with its own correlation id")
    void answersPipelinedCommands() throws IOException {
        try (TestClient client = client("pipelining")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));

            Set<Integer> sent = new HashSet<>();
            for (int i = 0; i < 20; i++) {
                sent.add(client.sendWithoutWaiting(
                        new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("msg-" + i))));
            }

            Set<Integer> answered = new HashSet<>();
            List<Long> messageIds = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                TestClient.Received received = client.receive();
                answered.add(received.correlationId());
                messageIds.add(assertInstanceOf(Response.PutAccepted.class,
                        received.response()).messageId());
            }

            assertEquals(sent, answered, "every request must be answered under its own id");
            assertEquals(20, Set.copyOf(messageIds).size(), "message ids must all be distinct");
        }
    }

    @Test
    @DisplayName("statistics come back over the wire")
    void reportsStatistics() throws IOException {
        try (TestClient client = client("monitor")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            client.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("x")));

            Response.Stats stats = assertInstanceOf(Response.Stats.class,
                    client.send(new Command.QueueStats(ORDERS)));

            assertEquals(1, stats.queues().size());
            assertEquals(ORDERS, stats.queues().get(0).queue());
            assertEquals(1, stats.queues().get(0).depth());
        }
    }

    @Test
    @DisplayName("several clients work at once without interfering")
    void servesSeveralClientsConcurrently() throws Exception {
        try (TestClient setup = client("setup")) {
            setup.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
        }

        int clients = 4;
        int perClient = 25;
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();

        for (int c = 0; c < clients; c++) {
            String name = "worker-" + c;
            Thread thread = new Thread(() -> {
                try (TestClient client = client(name)) {
                    for (int i = 0; i < perClient; i++) {
                        assertInstanceOf(Response.PutAccepted.class, client.send(
                                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes(name + "-" + i))));
                    }
                } catch (Throwable t) {
                    synchronized (failures) {
                        failures.add(t);
                    }
                }
            }, name);
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads) {
            thread.join();
        }

        assertEquals(List.of(), failures, "no client should have failed");
        assertEquals(clients * perClient, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("messages put over the wire are still there after the broker restarts")
    void messagesSurviveARestart() throws Exception {
        try (TestClient client = client("durable")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            client.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("persisted")));
        }

        // Stop the listener, kill the queue manager as a crash would, and start both again.
        server.close();
        manager.stopAbruptly();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());

        try (TestClient client = client("after-restart")) {
            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));
            assertArrayEquals(bytes("persisted"), delivered.body());
        }
    }

    @Test
    @DisplayName("each connection gets its own session")
    void sessionsAreDistinctPerConnection() throws IOException {
        try (TestClient first = TestClient.open(server.bindAddress(), server.port());
             TestClient second = TestClient.open(server.bindAddress(), server.port())) {
            String firstId = ((Response.Connected) first.send(
                    Command.Connect.anonymous(Protocol.VERSION, "a"))).sessionId();
            String secondId = ((Response.Connected) second.send(
                    Command.Connect.anonymous(Protocol.VERSION, "b"))).sessionId();

            assertNotEquals(firstId, secondId);
        }
    }
}
