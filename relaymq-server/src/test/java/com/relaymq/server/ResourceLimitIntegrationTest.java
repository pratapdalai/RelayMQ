package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.metrics.PrometheusExporter;
import com.relaymq.server.replication.ReplicationService;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.ResourceAllocationException;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The three limits, as a client on a real socket meets them.
 *
 * <p>What each limit decides is tested where it is decided: {@code QueueDepthLimitTest} and
 * {@code LowDiskTest} in the core, {@link ConnectionLimitTest} at the handshake. What is left for
 * here is everything between that decision and the client -- that a refusal crosses the wire as the
 * code a client can act on rather than as {@code INTERNAL_ERROR}, on the continuation path a real put
 * takes and not only the blocking one; that the connection it arrived on is still good afterwards;
 * that the broker hangs up on a client it will not admit and takes the place back when one leaves;
 * and that a third-party AMQP client is told the same things in its own protocol's words.
 *
 * <p>One broker for the whole class, each test with queues of its own. The suite shares a JVM with
 * tests that measure election timeouts on the wall clock, and a broker per test here would be paid
 * for there.
 */
class ResourceLimitIntegrationTest {

    private static final int MAX_DEPTH = 2;
    private static final int MAX_CONNECTIONS = 3;
    private static final long FLOOR = 100L * 1024 * 1024;
    private static final long PLENTY = 10 * FLOOR;

    // Static, because a per-instance one is not injected until after @BeforeAll has run.
    @TempDir
    static Path directory;

    private static QueueManager manager;
    private static RelayMqServer server;
    private static TestClock clock;

    /** What the broker is told is free. A test cannot fill a disk and should not try. */
    private static final AtomicLong freeBytes = new AtomicLong(PLENTY);

    private static int nextQueue;

    @BeforeAll
    static void startBroker() throws Exception {
        clock = TestClock.startingAt(1_000_000L);
        manager = QueueManager.open(directory, WriteAheadLog.Config.durable(), clock);
        manager.limitQueueDepth(MAX_DEPTH);
        manager.requireFreeSpace(FLOOR, freeBytes::get);
        server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withMaxConnections(MAX_CONNECTIONS));
    }

    @AfterAll
    static void stopBroker() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    @BeforeEach
    void startFromAnEmptyBrokerWithRoom() throws Exception {
        // The previous test's connections are closed, but a place comes back when the broker
        // notices, not when the client's close returns.
        awaitConnections(0);
        freeDisk(PLENTY);
    }

    /**
     * Changes what the disk reports and makes the broker look.
     *
     * <p>The broker samples free space once a second by its own clock and estimates in between,
     * which is the right economy for a broker and the wrong one for a test: without the advance the
     * broker would go on believing its last reading.
     */
    private static void freeDisk(long bytes) {
        freeBytes.set(bytes);
        clock.advance(Duration.ofSeconds(2));
    }

    private static void awaitConnections(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (server.connections() != expected) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("expected " + expected + " connection(s), the broker counts "
                        + server.connections());
            }
            Thread.sleep(10);
        }
    }

    private static String newQueue(boolean persistent) throws IOException {
        String name = "LIMITS." + (++nextQueue);
        manager.defineQueue(persistent ? QueueConfig.persistent(name) : QueueConfig.nonPersistent(name));
        return name;
    }

    private static TestClient client(String id) throws IOException {
        return TestClient.openAndConnect("127.0.0.1", server.port(), id);
    }

    private static Command.Put put(String queue, String body) {
        return put(queue, Command.NO_TRANSACTION, body);
    }

    private static Command.Put put(String queue, long txnId, String body) {
        return new Command.Put(queue, (byte) 4, 0L, txnId, Map.of(),
                body.getBytes(StandardCharsets.UTF_8));
    }

    private static Response.Error errorOf(Response response) {
        return assertInstanceOf(Response.Error.class, response, "expected a refusal, got " + response);
    }

    private static void fill(TestClient client, String queue) throws IOException {
        for (int i = 0; i < MAX_DEPTH; i++) {
            assertInstanceOf(Response.PutAccepted.class, client.send(put(queue, "message " + i)));
        }
    }

    private static String scrape() throws IOException {
        return new PrometheusExporter(manager, ReplicationService.standalone(manager),
                BrokerMetrics.standalone()).render();
    }

    private static long sample(String scrape, String name) {
        for (String line : scrape.split("\n")) {
            if (line.startsWith(name + " ")) {
                return (long) Double.parseDouble(line.substring(name.length() + 1));
            }
        }
        throw new AssertionError("no sample '" + name + "' in:\n" + scrape);
    }

    // ----------------------------------------------------------------------------------------
    // A full queue
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a put to a full queue is refused as QUEUE_FULL, and the connection is still good")
    void aFullQueueRefusesThePut() throws Exception {
        String queue = newQueue(true);
        try (TestClient producer = client("producer")) {
            fill(producer, queue);

            Response.Error refused = errorOf(producer.send(put(queue, "one too many")));

            // Its own code, so a producer can tell "come back later" from "you asked wrongly"
            // without reading prose that is allowed to change.
            assertEquals(ErrorCode.QUEUE_FULL, refused.errorCode());
            assertTrue(refused.message().contains(queue), refused.message());
            assertTrue(refused.message().contains("allows " + MAX_DEPTH), refused.message());

            // A refusal is an answer, not a fault. A broker that dropped the producer for hitting a
            // limit would turn back-pressure into a reconnection storm.
            assertFalse(server.connections() == 0, "the producer must still be connected");
            assertInstanceOf(Response.Pong.class, producer.send(new Command.Ping()));
            assertEquals(MAX_DEPTH, depth(queue), "and nothing of the refused put was kept");
        }
    }

    @Test
    @DisplayName("consuming makes room, and the same put is then accepted")
    void consumingMakesRoom() throws Exception {
        String queue = newQueue(true);
        try (TestClient client = client("both")) {
            fill(client, queue);
            assertEquals(ErrorCode.QUEUE_FULL, errorOf(client.send(put(queue, "waiting"))).errorCode());

            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(new Command.Get(queue, Command.Get.NO_WAIT)));
            // Delivered and not yet settled is still held: the message can come back, and a queue
            // that counted only what was ready would overfill the moment a consumer nacked.
            assertEquals(ErrorCode.QUEUE_FULL,
                    errorOf(client.send(put(queue, "still waiting"))).errorCode(),
                    "a message in flight still occupies its place");

            assertInstanceOf(Response.Ok.class, client.send(
                    new Command.Ack(queue, delivered.messageId(), Command.NO_TRANSACTION)));

            assertInstanceOf(Response.PutAccepted.class, client.send(put(queue, "waiting")));
        }
    }

    @Test
    @DisplayName("a non-persistent queue is limited too")
    void aNonPersistentQueueIsLimited() throws Exception {
        // The heap is the scarcer of the two. A limit that covered only what is written to disk
        // would leave unbounded exactly the queues that can take the process down fastest.
        String queue = newQueue(false);
        try (TestClient producer = client("producer")) {
            fill(producer, queue);

            assertEquals(ErrorCode.QUEUE_FULL,
                    errorOf(producer.send(put(queue, "one too many"))).errorCode());
        }
    }

    @Test
    @DisplayName("a transaction cannot queue up more than the queue will hold")
    void aTransactionIsHeldToTheLimit() throws Exception {
        String queue = newQueue(true);
        try (TestClient producer = client("producer")) {
            long txn = assertInstanceOf(Response.TransactionBegun.class,
                    producer.send(new Command.BeginTransaction())).txnId();
            for (int i = 0; i < MAX_DEPTH; i++) {
                assertInstanceOf(Response.PutAccepted.class,
                        producer.send(put(queue, txn, "in the transaction " + i)));
            }

            // Refused at the put, where the producer can still do something about it. The
            // alternative is to refuse the commit, and a commit that fails for want of room is a
            // unit of work the application has no way to shrink.
            assertEquals(ErrorCode.QUEUE_FULL,
                    errorOf(producer.send(put(queue, txn, "one too many"))).errorCode());

            // The refusal cost the transaction nothing: what it had already put still commits.
            assertInstanceOf(Response.Ok.class, producer.send(new Command.CommitTransaction(txn)));
            assertEquals(MAX_DEPTH, depth(queue));
        }
    }

    @Test
    @DisplayName("a publication is not refused because a subscriber is behind")
    void aSlowSubscriberDoesNotStopATopic() throws Exception {
        try (TestClient subscriber = client("subscriber");
             TestClient publisher = client("publisher")) {
            String queue = assertInstanceOf(Response.Subscribed.class, subscriber.send(
                    new Command.Subscribe("slow-reader", "limits/depth", true))).queue();

            // One publication is one record for every subscriber. Refusing it because one of them
            // is full would let the slowest reader of a topic decide what all the others receive.
            for (int i = 0; i < MAX_DEPTH + 3; i++) {
                assertEquals(1, assertInstanceOf(Response.Published.class, publisher.send(
                        new Command.Publish("limits/depth", (byte) 4, 0L, Command.NO_TRANSACTION,
                                Map.of(), ("event " + i).getBytes(StandardCharsets.UTF_8)))).delivered());
            }
            assertEquals(MAX_DEPTH + 3, depth(queue));
        }
    }

    // ----------------------------------------------------------------------------------------
    // A disk nearly full
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("below the floor a put is refused as STORAGE_LOW, and accepted again when space returns")
    void aLowDiskRefusesThePut() throws Exception {
        String queue = newQueue(true);
        try (TestClient producer = client("producer")) {
            assertInstanceOf(Response.PutAccepted.class, producer.send(put(queue, "before")));

            freeDisk(FLOOR - 1);
            Response.Error refused = errorOf(producer.send(put(queue, "while short")));

            // Not STORAGE_FAILURE: nothing failed. The broker declined while it still could, which
            // is the whole difference between this and finding out from an fsync.
            assertEquals(ErrorCode.STORAGE_LOW, refused.errorCode());
            assertTrue(refused.message().contains("short of disk"), refused.message());
            assertEquals(1, depth(queue));

            freeDisk(PLENTY);
            assertInstanceOf(Response.PutAccepted.class, producer.send(put(queue, "after")));
        }
    }

    @Test
    @DisplayName("below the floor a consumer can still take and acknowledge what is there")
    void aLowDiskStillLetsConsumersWork() throws Exception {
        String queue = newQueue(true);
        try (TestClient client = client("both")) {
            assertInstanceOf(Response.PutAccepted.class, client.send(put(queue, "held")));
            freeDisk(1);

            // An acknowledgement is a log record like any other, and it is the one thing that lets
            // the log be pruned. A floor that refused it too would hold the disk full for ever; that
            // it is accepted is what the reserve below the floor is for.
            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(new Command.Get(queue, Command.Get.NO_WAIT)));
            assertInstanceOf(Response.Ok.class, client.send(
                    new Command.Ack(queue, delivered.messageId(), Command.NO_TRANSACTION)));
            assertEquals(0, depth(queue));
        }
    }

    @Test
    @DisplayName("below the floor a transaction still commits what it had been allowed to put")
    void aLowDiskStillLetsATransactionFinish() throws Exception {
        String queue = newQueue(true);
        try (TestClient producer = client("producer")) {
            long txn = assertInstanceOf(Response.TransactionBegun.class,
                    producer.send(new Command.BeginTransaction())).txnId();
            assertInstanceOf(Response.PutAccepted.class, producer.send(put(queue, txn, "accepted")));

            freeDisk(FLOOR - 1);

            assertEquals(ErrorCode.STORAGE_LOW,
                    errorOf(producer.send(put(queue, txn, "refused"))).errorCode());
            assertInstanceOf(Response.Ok.class, producer.send(new Command.CommitTransaction(txn)),
                    "a commit finishes work the broker already accepted, and must not be refused");
            assertEquals(1, depth(queue));
        }
    }

    @Test
    @DisplayName("below the floor a publication to a durable subscription is refused")
    void aLowDiskRefusesAPublication() throws Exception {
        try (TestClient subscriber = client("subscriber");
             TestClient publisher = client("publisher")) {
            assertInstanceOf(Response.Subscribed.class, subscriber.send(
                    new Command.Subscribe("ledger", "limits/disk", true)));
            freeDisk(FLOOR - 1);

            Response refused = publisher.send(new Command.Publish("limits/disk", (byte) 4, 0L,
                    Command.NO_TRANSACTION, Map.of(), "event".getBytes(StandardCharsets.UTF_8)));

            assertEquals(ErrorCode.STORAGE_LOW, errorOf(refused).errorCode());
        }
    }

    @Test
    @DisplayName("a non-persistent queue takes messages whatever the disk says")
    void aLowDiskDoesNotConcernANonPersistentQueue() throws Exception {
        String queue = newQueue(false);
        try (TestClient producer = client("producer")) {
            freeDisk(1);

            // It writes nothing, so refusing it would protect nothing.
            assertInstanceOf(Response.PutAccepted.class, producer.send(put(queue, "in memory")));
        }
    }

    // ----------------------------------------------------------------------------------------
    // Too many connections
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a client past the limit is told so and hung up on; a place freed is taken")
    void aClientPastTheConnectionLimitIsRefused() throws Exception {
        List<TestClient> open = new ArrayList<>();
        try {
            for (int i = 0; i < MAX_CONNECTIONS; i++) {
                open.add(client("client-" + i));
            }
            assertEquals(MAX_CONNECTIONS, server.connections());

            try (TestClient extra = TestClient.open("127.0.0.1", server.port())) {
                Response.Error refused = errorOf(
                        extra.send(Command.Connect.anonymous(Protocol.VERSION, "one-too-many")));

                assertEquals(ErrorCode.TOO_MANY_CONNECTIONS, refused.errorCode());
                assertTrue(refused.message().contains(MAX_CONNECTIONS + " client connection"),
                        refused.message());
                // Told, then disconnected. Left open, the socket would be the very thing the limit
                // exists to bound, held by a client the broker had just declined to serve.
                assertTrue(extra.isClosedByServer(),
                        "the broker should hang up on a client it will not admit");
            }
            assertEquals(MAX_CONNECTIONS, server.connections(),
                    "the refused client must not have freed anybody else's place by leaving");

            open.remove(0).close();
            awaitConnections(MAX_CONNECTIONS - 1);

            open.add(client("replacement"));
            assertEquals(MAX_CONNECTIONS, server.connections());
        } finally {
            for (TestClient client : open) {
                client.close();
            }
        }
    }

    @Test
    @DisplayName("a socket that has said nothing takes no place")
    void anIdleSocketIsNotCounted() throws Exception {
        try (TestClient silent = TestClient.open("127.0.0.1", server.port());
             TestClient first = client("first");
             TestClient second = client("second");
             TestClient third = client("third")) {
            // The limit is on clients, counted when they say who they are. Three were let in beside
            // a socket that never spoke, which is the documented edge of what this protects against.
            assertEquals(MAX_CONNECTIONS, server.connections());
            assertInstanceOf(Response.Pong.class, third.send(new Command.Ping()));
        }
    }

    // ----------------------------------------------------------------------------------------
    // The same limits, through somebody else's AMQP client
    // ----------------------------------------------------------------------------------------

    private static JmsConnectionFactory amqp() {
        return new JmsConnectionFactory("amqp://127.0.0.1:" + server.amqpPort());
    }

    @Test
    @DisplayName("AMQP: a send to a full queue is rejected as a resource limit, and the link survives")
    void anAmqpSendToAFullQueueIsRejected() throws Exception {
        String queue = newQueue(true);
        try (Connection connection = amqp().createConnection()) {
            connection.start();
            jakarta.jms.Session session = connection.createSession(jakarta.jms.Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(session.createQueue(queue));
            for (int i = 0; i < MAX_DEPTH; i++) {
                producer.send(session.createTextMessage("message " + i));
            }

            // The client turns amqp:resource-limit-exceeded into the JMS exception for it. That it
            // arrives as this type is the evidence the broker used that condition and not a general
            // rejection, without this test having to read the client's frames.
            ResourceAllocationException refused = assertThrows(ResourceAllocationException.class,
                    () -> producer.send(session.createTextMessage("one too many")));
            assertTrue(refused.getMessage().contains("is full"), refused.getMessage());
            assertEquals(MAX_DEPTH, depth(queue));

            // Rejected on the delivery, not the link: the sender did nothing wrong, so it keeps its
            // link and can send the same message once somebody has made room.
            try (jakarta.jms.MessageConsumer consumer =
                         session.createConsumer(session.createQueue(queue))) {
                assertEquals("message 0",
                        ((jakarta.jms.TextMessage) consumer.receive(5_000)).getText());
            }
            awaitDepthBelow(queue, MAX_DEPTH);
            producer.send(session.createTextMessage("now there is room"));
        }
    }

    private static void awaitDepthBelow(String queue, int limit) throws Exception {
        // The client acknowledges after receive() has returned, so the place is free a moment
        // later than the message is in hand. Occupancy rather than depth, since that is what the
        // limit counts: a message delivered and not yet settled still holds its place.
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (occupancy(queue) >= limit) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(queue + " still holds " + occupancy(queue));
            }
            Thread.sleep(10);
        }
    }

    private static long occupancy(String queue) {
        QueueManager.QueueStats stats = manager.queueStats(queue).orElseThrow();
        return stats.depth() + stats.inFlight();
    }

    /** Messages ready to be delivered, which is what a put that was accepted adds one to. */
    private static int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    @Test
    @DisplayName("AMQP: a send is rejected as a resource limit while the disk is below its floor")
    void anAmqpSendIsRejectedWhenTheDiskIsLow() throws Exception {
        String queue = newQueue(true);
        try (Connection connection = amqp().createConnection()) {
            connection.start();
            jakarta.jms.Session session = connection.createSession(jakarta.jms.Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(session.createQueue(queue));
            freeDisk(FLOOR - 1);

            ResourceAllocationException refused = assertThrows(ResourceAllocationException.class,
                    () -> producer.send(session.createTextMessage("while short")));
            assertTrue(refused.getMessage().contains("short of disk"), refused.getMessage());

            freeDisk(PLENTY);
            producer.send(session.createTextMessage("after"));
            assertEquals(1, depth(queue));
        }
    }

    @Test
    @DisplayName("AMQP: both listeners share one count, and a connection past it is refused at open")
    void anAmqpConnectionPastTheLimitIsRefused() throws Exception {
        try (TestClient first = client("native-1");
             TestClient second = client("native-2");
             Connection third = amqp().createConnection()) {
            third.start();
            // One count, not one per port: what the limit protects is the process.
            assertEquals(MAX_CONNECTIONS, server.connections(),
                    "a client that has been told the connection is open must already be counted");

            JMSException refused = assertThrows(JMSException.class, () -> {
                try (Connection extra = amqp().createConnection()) {
                    extra.start();
                }
            });
            assertTrue(refused.getMessage().contains(MAX_CONNECTIONS + " client connection"),
                    "the client should be shown the broker's reason: " + refused.getMessage());
            assertEquals(MAX_CONNECTIONS, server.connections());

            third.close();
            awaitConnections(MAX_CONNECTIONS - 1);
            try (Connection replacement = amqp().createConnection()) {
                replacement.start();
                assertEquals(MAX_CONNECTIONS, server.connections());
            }
        }
    }

    // ----------------------------------------------------------------------------------------
    // What an operator sees
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("each refusal is counted where a scraper will find it")
    void refusalsAreCounted() throws Exception {
        String queue = newQueue(true);
        String before = scrape();
        try (TestClient producer = client("producer")) {
            fill(producer, queue);
            producer.send(put(queue, "refused for depth"));
            producer.send(put(queue, "refused for depth again"));
            freeDisk(FLOOR - 1);
            String other = newQueue(true);
            producer.send(put(other, "refused for disk"));
        }
        String after = scrape();

        // Differences, because the broker is shared and other tests have been refused too.
        assertEquals(2, sample(after, "relaymq_puts_refused_total{reason=\"queue_full\"}")
                - sample(before, "relaymq_puts_refused_total{reason=\"queue_full\"}"));
        assertEquals(1, sample(after, "relaymq_puts_refused_total{reason=\"disk_low\"}")
                - sample(before, "relaymq_puts_refused_total{reason=\"disk_low\"}"));
        assertEquals(MAX_DEPTH, sample(after, "relaymq_max_queue_depth"));
        assertEquals(FLOOR, sample(after, "relaymq_min_free_disk_bytes"));
    }
}
