package com.relaymq.client;

import com.relaymq.api.PropertyValue;

import com.relaymq.protocol.ErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Everyday use of the client against a live broker. */
@Timeout(60)
class RelayMqClientTest extends BrokerTestBase {

    private static final String ORDERS = "ORDERS";

    @Test
    @DisplayName("connecting completes the handshake and reports a session")
    void connects() {
        try (RelayMqClient client = connect("basic")) {
            assertTrue(client.isConnected());
            assertTrue(client.sessionId().isPresent());
            assertEquals(1, client.sessionEpoch(), "the first connection is session one");
        }
    }

    @Test
    @DisplayName("connecting to nothing fails rather than hanging")
    void failsToConnectToAClosedPort() throws Exception {
        shutDownBroker();

        ConnectionException failure = assertThrows(ConnectionException.class,
                () -> RelayMqClient.connect(clientConfig("hopeful")
                        .withConnectTimeout(Duration.ofMillis(500))));

        assertTrue(failure.getMessage().contains("connect"), failure.getMessage());
    }

    @Test
    @DisplayName("put and get carry the body, priority and properties")
    void producesAndConsumes() {
        try (RelayMqClient client = connect("producer")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            long id = client.put(ORDERS, "order-4711".getBytes(),
                    PutOptions.defaults().withPriority(9).withProperty("correlationId", "abc-123"));

            RelayMqMessage message = client.get(ORDERS).orElseThrow();

            assertEquals(id, message.id());
            assertEquals("order-4711", message.bodyAsString());
            assertEquals((byte) 9, message.priority());
            assertEquals(Optional.of(PropertyValue.of("abc-123")), message.property("correlationId"));
            assertFalse(message.isRedelivered());
            client.acknowledge(message);
        }
    }

    @Test
    @DisplayName("a message whose consumer vanished comes back marked but unblamed")
    void aVanishedConsumerLeavesTheMessageRedeliveredButNotFailed() {
        try (RelayMqClient setup = connect("setup")) {
            setup.defineQueue(QueueDefinition.persistent(ORDERS));
            setup.put(ORDERS, "work".getBytes());
        }

        RelayMqClient dying = connect("dying-consumer");
        assertTrue(dying.get(ORDERS).isPresent());
        dying.close();

        try (RelayMqClient next = connect("next-consumer")) {
            // Waited for on the queue's depth, not by polling get: the server handles the
            // disconnect on another thread, and a get that succeeded would take the message the
            // assertions below are about.
            awaitTrue("the message to come back",
                    () -> next.queueStatistics(ORDERS).depth() == 1);
            RelayMqMessage again = next.get(ORDERS).orElseThrow();

            // Both halves matter to an application. It has to know the message may be one it has
            // seen -- that is what JMSRedelivered is for -- without the broker claiming a consumer
            // failed at it, because that count is what dead-letters the message.
            assertTrue(again.isRedelivered(),
                    "a consumer must be able to tell this might be a duplicate");
            assertEquals(0, again.redeliveryCount(), "nobody reported failing at it");
            assertEquals(1, again.abandonedCount(), "but a delivery did happen");
        }
    }

    @Test
    @DisplayName("a released message comes straight back with neither count advanced")
    void releaseReturnsTheMessageUnmarked() {
        try (RelayMqClient client = connect("releasing")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "not mine after all".getBytes());

            RelayMqMessage first = client.get(ORDERS).orElseThrow();
            client.release(first);

            // Straight back, not after a visibility timeout: the point of saying so is that the
            // next consumer does not wait for a lease to lapse on a message nobody is holding.
            RelayMqMessage again = client.get(ORDERS).orElseThrow();
            assertEquals(first.id(), again.id());
            assertEquals(0, again.redeliveryCount(), "a release reports no failure");
            assertEquals(0, again.abandonedCount(), "and is not a delivery that vanished");
            assertFalse(again.isRedelivered(),
                    "a message handed back unexamined has not been redelivered");
        }
    }

    @Test
    @DisplayName("the string convenience method round-trips UTF-8")
    void putsStrings() {
        try (RelayMqClient client = connect("strings")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "\u00fcber \u0915\u094d\u092f\u0942");

            assertEquals("\u00fcber \u0915\u094d\u092f\u0942",
                    client.get(ORDERS).orElseThrow().bodyAsString());
        }
    }

    @Test
    @DisplayName("an empty queue returns empty rather than failing")
    void getOnEmptyQueueReturnsEmpty() {
        try (RelayMqClient client = connect("empty")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            assertEquals(Optional.empty(), client.get(ORDERS));
        }
    }

    @Test
    @DisplayName("acknowledging removes the message for good")
    void acknowledgeRemovesTheMessage() {
        try (RelayMqClient client = connect("acker")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "work");

            client.acknowledge(client.get(ORDERS).orElseThrow());

            assertEquals(Optional.empty(), client.get(ORDERS));
            assertEquals(0, client.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("a negative acknowledgement puts the message back with its count advanced")
    void negativeAcknowledgeRedelivers() {
        try (RelayMqClient client = connect("nacker")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "awkward");

            client.negativeAcknowledge(client.get(ORDERS).orElseThrow());

            RelayMqMessage again = client.get(ORDERS).orElseThrow();
            assertEquals(1, again.redeliveryCount());
            assertTrue(again.isRedelivered());
        }
    }

    @Test
    @DisplayName("receive waits for a message that arrives after it was called")
    void receiveWaitsForALateMessage() throws Exception {
        try (RelayMqClient consumer = connect("consumer");
             RelayMqClient producer = connect("producer")) {
            consumer.defineQueue(QueueDefinition.persistent(ORDERS));

            CompletableFuture<Optional<RelayMqMessage>> received =
                    CompletableFuture.supplyAsync(() -> consumer.receive(ORDERS, Duration.ofSeconds(10)));

            Thread.sleep(200);
            producer.put(ORDERS, "arrived-late");

            assertEquals("arrived-late", received.get().orElseThrow().bodyAsString());
        }
    }

    @Test
    @DisplayName("receive gives up when nothing arrives, without failing")
    void receiveTimesOutQuietly() {
        try (RelayMqClient client = connect("waiter")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            long start = System.nanoTime();
            Optional<RelayMqMessage> message = client.receive(ORDERS, Duration.ofMillis(400));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

            assertEquals(Optional.empty(), message);
            assertTrue(elapsedMillis >= 350, "it must actually wait, waited " + elapsedMillis + "ms");
            assertTrue(elapsedMillis < 4_000, "and not far longer, waited " + elapsedMillis + "ms");
        }
    }

    @Test
    @DisplayName("an unknown queue is reported with a code the caller can branch on")
    void reportsUnknownQueue() {
        try (RelayMqClient client = connect("lost")) {
            BrokerException failure = assertThrows(BrokerException.class,
                    () -> client.get("NO.SUCH.QUEUE"));

            assertEquals(ErrorCode.UNKNOWN_QUEUE, failure.errorCode());
            assertTrue(failure.isUnknownQueue());
            assertFalse(failure.isStorageFailure());
        }
    }

    @Test
    @DisplayName("defining a queue twice is refused, but defineQueueIfAbsent is not")
    void defineQueueIfAbsentIsIdempotent() {
        try (RelayMqClient client = connect("definer")) {
            assertTrue(client.defineQueueIfAbsent(QueueDefinition.persistent(ORDERS)));
            assertFalse(client.defineQueueIfAbsent(QueueDefinition.persistent(ORDERS)),
                    "the second call must report that it created nothing");

            BrokerException failure = assertThrows(BrokerException.class,
                    () -> client.defineQueue(QueueDefinition.persistent(ORDERS)));
            assertEquals(ErrorCode.QUEUE_EXISTS, failure.errorCode());
        }
    }

    @Test
    @DisplayName("higher priority is delivered first")
    void deliversByPriority() {
        try (RelayMqClient client = connect("priority")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "bulk".getBytes(), PutOptions.defaults().withPriority(1));
            client.put(ORDERS, "normal".getBytes(), PutOptions.defaults().withPriority(4));
            client.put(ORDERS, "urgent".getBytes(), PutOptions.defaults().withPriority(9));

            assertEquals("urgent", client.get(ORDERS).orElseThrow().bodyAsString());
            assertEquals("normal", client.get(ORDERS).orElseThrow().bodyAsString());
            assertEquals("bulk", client.get(ORDERS).orElseThrow().bodyAsString());
        }
    }

    @Test
    @DisplayName("a message past its time to live is never delivered")
    void respectsTimeToLive() throws Exception {
        try (RelayMqClient client = connect("perishable")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "gone-soon".getBytes(),
                    PutOptions.defaults().withTimeToLive(Duration.ofMillis(200)));

            Thread.sleep(400);

            assertEquals(Optional.empty(), client.get(ORDERS));
        }
    }

    @Test
    @DisplayName("asynchronous puts pipeline, and every one is answered")
    void putAsyncPipelines() throws Exception {
        try (RelayMqClient client = connect("pipeliner")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                futures.add(client.putAsync(ORDERS, ("msg-" + i).getBytes(), PutOptions.defaults()));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

            List<Long> ids = futures.stream().map(CompletableFuture::join).toList();
            assertEquals(50, Set.copyOf(ids).size(), "every message must get a distinct id");
            assertEquals(50, client.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("an asynchronous put to an unknown queue fails its future")
    void putAsyncFailsItsFuture() {
        try (RelayMqClient client = connect("async-failure")) {
            CompletableFuture<Long> future =
                    client.putAsync("NO.SUCH.QUEUE", "x".getBytes(), PutOptions.defaults());

            ExecutionException failure = assertThrows(ExecutionException.class, future::get);
            assertTrue(failure.getCause() instanceof BrokerException, "got " + failure.getCause());
            assertEquals(ErrorCode.UNKNOWN_QUEUE, ((BrokerException) failure.getCause()).errorCode());
        }
    }

    @Test
    @DisplayName("statistics come back for one queue and for all of them")
    void reportsStatistics() {
        try (RelayMqClient client = connect("monitor")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.defineQueue(QueueDefinition.nonPersistent("SCRATCH"));
            client.put(ORDERS, "x");
            client.put(ORDERS, "y");
            client.acknowledge(client.get(ORDERS).orElseThrow());

            QueueStatistics orders = client.queueStatistics(ORDERS);
            assertEquals(ORDERS, orders.queue());
            assertTrue(orders.persistent());
            assertEquals(1, orders.depth());
            assertEquals(2, orders.totalEnqueued());
            assertEquals(1, orders.totalAcknowledged());
            assertEquals(1, orders.outstanding());

            assertTrue(client.queueStatistics().size() >= 2);
        }
    }

    @Test
    @DisplayName("ping is answered")
    void pingIsAnswered() {
        try (RelayMqClient client = connect("pinger")) {
            client.ping();
            assertEquals(0, client.outstandingRequests(), "nothing should be left outstanding");
        }
    }

    @Test
    @DisplayName("one client serves several threads at once")
    void isSafeToShareBetweenThreads() throws Exception {
        try (RelayMqClient client = connect("shared")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            int threads = 4;
            int perThread = 25;
            List<Thread> workers = new ArrayList<>();
            List<Throwable> failures = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                String name = "worker-" + t;
                Thread worker = new Thread(() -> {
                    try {
                        for (int i = 0; i < perThread; i++) {
                            client.put(ORDERS, name + "-" + i);
                        }
                    } catch (Throwable e) {
                        synchronized (failures) {
                            failures.add(e);
                        }
                    }
                }, name);
                workers.add(worker);
                worker.start();
            }
            for (Thread worker : workers) {
                worker.join();
            }

            assertEquals(List.of(), failures);
            assertEquals(threads * perThread, client.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("using a closed client is refused clearly")
    void refusesUseAfterClose() {
        RelayMqClient client = connect("short-lived");
        client.close();

        assertFalse(client.isConnected());
        assertThrows(IllegalStateException.class, client::ping);
    }

    @Test
    @DisplayName("closing twice is harmless")
    void closingTwiceIsHarmless() {
        RelayMqClient client = connect("double-close");
        client.close();
        client.close();
    }

    @Test
    @DisplayName("messages put through the client survive a broker restart")
    void messagesSurviveABrokerRestart() throws Exception {
        try (RelayMqClient client = connect("durable")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "persisted");
        }

        restartBroker();

        try (RelayMqClient client = connect("after-restart")) {
            assertEquals("persisted", client.get(ORDERS).orElseThrow().bodyAsString());
        }
    }
}
