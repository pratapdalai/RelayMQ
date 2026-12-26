package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Requests held open until there is something to deliver.
 *
 * <p>The point of this is latency and idle cost, so the tests measure both: a message must reach a
 * parked consumer promptly rather than at the next poll, and a consumer waiting must not be asking
 * repeatedly to do it.
 */
@Timeout(60)
class LongPollTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void setUp() throws Exception {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());
        try (TestClient setup = client("setup")) {
            setup.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
        }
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

    private TestClient client(String name) throws IOException {
        return TestClient.openAndConnect(server.bindAddress(), server.port(), name);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("a parked request is answered as soon as a message arrives")
    void parkedRequestIsWokenByAnArrival() throws Exception {
        try (TestClient consumer = client("consumer");
             TestClient producer = client("producer")) {

            long sentAt = System.nanoTime();
            consumer.sendWithoutWaiting(new Command.Get(ORDERS, 10_000L));

            // Let the request park before the message arrives, so this really tests the wake-up.
            Thread.sleep(300);
            assertEquals(1, server.parkedRequests(), "the request should be parked by now");

            long producedAt = System.nanoTime();
            producer.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("at-last")));

            Response.Delivered delivered =
                    assertInstanceOf(Response.Delivered.class, consumer.receive().response());
            long deliveredAt = System.nanoTime();

            assertEquals("at-last", new String(delivered.body(), StandardCharsets.UTF_8));
            long latencyMillis = (deliveredAt - producedAt) / 1_000_000;
            assertTrue(latencyMillis < 1_000,
                    "a parked consumer must be woken promptly, took " + latencyMillis + "ms");
            assertTrue(deliveredAt - sentAt >= 300_000_000L, "sanity: the request really did wait");
        }
    }

    @Test
    @DisplayName("a parked request that is never satisfied answers NoMessage when its wait runs out")
    void parkedRequestTimesOut() throws Exception {
        try (TestClient consumer = client("patient")) {
            long start = System.nanoTime();

            Response response = consumer.send(new Command.Get(ORDERS, 500L));

            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            assertInstanceOf(Response.NoMessage.class, response);
            assertTrue(elapsedMillis >= 450, "it must actually wait, waited " + elapsedMillis + "ms");
            assertTrue(elapsedMillis < 5_000, "and not far longer, waited " + elapsedMillis + "ms");
            // Waited for, not asserted on the spot, the same way the departing-consumer test below
            // does it: the client has its answer by now, but the broker writes that answer before it
            // finishes taking the registration back down, so reading the count immediately races
            // with bookkeeping that has already been decided. The claim is that it does not *stay*
            // parked.
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (server.parkedRequests() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(0, server.parkedRequests(), "and must not stay parked afterwards");
        }
    }

    @Test
    @DisplayName("a Get with no wait still answers at once")
    void immediateGetDoesNotPark() throws Exception {
        try (TestClient consumer = client("impatient")) {
            long start = System.nanoTime();

            Response response = consumer.send(Command.Get.immediate(ORDERS));

            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            assertInstanceOf(Response.NoMessage.class, response);
            assertTrue(elapsedMillis < 500, "an immediate Get must not wait, took " + elapsedMillis + "ms");
        }
    }

    @Test
    @DisplayName("several parked consumers each receive one message, and none receives two")
    void messagesAreSharedOutAmongParkedConsumers() throws Exception {
        int consumers = 5;
        List<TestClient> clients = new ArrayList<>();
        List<Long> received = new CopyOnWriteArrayList<>();
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failures = new CopyOnWriteArrayList<>();

        try {
            for (int i = 0; i < consumers; i++) {
                TestClient consumer = client("consumer-" + i);
                clients.add(consumer);
                Thread thread = new Thread(() -> {
                    try {
                        Response response = consumer.send(new Command.Get(ORDERS, 15_000L));
                        received.add(assertInstanceOf(Response.Delivered.class, response).messageId());
                    } catch (Throwable t) {
                        failures.add(t);
                    }
                }, "consumer-" + i);
                threads.add(thread);
                thread.start();
            }

            // Wait until every consumer is genuinely parked, then feed them.
            long deadline = System.nanoTime() + 10_000_000_000L;
            while (server.parkedRequests() < consumers && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(consumers, server.parkedRequests());

            try (TestClient producer = client("producer")) {
                for (int i = 0; i < consumers; i++) {
                    producer.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("msg-" + i)));
                }
            }

            for (Thread thread : threads) {
                thread.join(20_000);
            }

            assertEquals(List.of(), failures);
            assertEquals(consumers, received.size(), "every consumer should have been fed");
            Set<Long> distinct = new HashSet<>(received);
            assertEquals(consumers, distinct.size(),
                    "no message may go to two consumers, got " + received);
        } finally {
            for (TestClient consumer : clients) {
                consumer.close();
            }
        }
    }

    @Test
    @DisplayName("a consumer that disconnects while parked releases its request")
    void disconnectReleasesAParkedRequest() throws Exception {
        TestClient leaving = client("leaving");
        leaving.sendWithoutWaiting(new Command.Get(ORDERS, 30_000L));

        long deadline = System.nanoTime() + 5_000_000_000L;
        while (server.parkedRequests() == 0 && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertEquals(1, server.parkedRequests());

        leaving.close();

        deadline = System.nanoTime() + 5_000_000_000L;
        while (server.parkedRequests() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertEquals(0, server.parkedRequests(),
                "a departed consumer must not stay parked, or the next message would go to nobody");

        // And the next message goes to a consumer that is actually there.
        try (TestClient producer = client("producer");
             TestClient consumer = client("consumer")) {
            producer.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("for-the-living")));

            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    consumer.send(new Command.Get(ORDERS, 5_000L)));
            assertEquals("for-the-living", new String(delivered.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    @DisplayName("the server caps a wait longer than it allows")
    void capsAnExcessiveWait() throws Exception {
        // The server's ephemeral configuration allows 30s; ask for an hour and expect to be capped.
        ServerConfig shortCap = ServerConfig.ephemeral();
        assertEquals(Duration.ofSeconds(30), shortCap.maxGetWait());

        try (TestClient consumer = client("greedy")) {
            long start = System.nanoTime();
            consumer.sendWithoutWaiting(new Command.Get(ORDERS, Duration.ofHours(1).toMillis()));
            Thread.sleep(200);

            assertEquals(1, server.parkedRequests());

            // It is parked, not rejected, and a message still reaches it promptly.
            try (TestClient producer = client("producer")) {
                producer.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("capped")));
            }
            assertInstanceOf(Response.Delivered.class, consumer.receive().response());
            assertTrue((System.nanoTime() - start) / 1_000_000 < 5_000);
        }
    }

    @Test
    @DisplayName("a message committed by a transaction wakes a parked consumer")
    void transactionCommitWakesAParkedConsumer() throws Exception {
        try (TestClient consumer = client("consumer");
             TestClient producer = client("producer")) {
            consumer.sendWithoutWaiting(new Command.Get(ORDERS, 10_000L));
            Thread.sleep(200);
            assertEquals(1, server.parkedRequests());

            long txnId = ((Response.TransactionBegun) producer.send(
                    new Command.BeginTransaction())).txnId();
            producer.send(new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("transactional")));

            // Still nothing: the put is not visible until the commit.
            Thread.sleep(200);
            assertEquals(1, server.parkedRequests(), "an uncommitted put must not wake anyone");

            producer.send(new Command.CommitTransaction(txnId));

            Response.Delivered delivered =
                    assertInstanceOf(Response.Delivered.class, consumer.receive().response());
            assertEquals("transactional", new String(delivered.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    @DisplayName("a protocol version 1 client is refused, since its Get has no wait")
    void refusesTheOlderProtocolVersion() throws Exception {
        try (TestClient client = TestClient.open(server.bindAddress(), server.port())) {
            Response response = client.send(Command.Connect.anonymous(1, "old-client"));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertTrue(error.message().contains(String.valueOf(Protocol.VERSION)),
                    "the client must be told which version this server speaks: " + error.message());
        }
    }
}
