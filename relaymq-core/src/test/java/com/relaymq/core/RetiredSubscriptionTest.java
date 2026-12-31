package com.relaymq.core;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.QueueManager.Delivery;
import com.relaymq.core.QueueManager.Leased;
import com.relaymq.core.QueueManager.PublishResult;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What becomes of a subscription that is not durable when whoever read it has gone.
 *
 * <p>Nothing is sent to it from then on, and its queue is there for as long as something on it is
 * still out with somebody and no longer.
 */
class RetiredSubscriptionTest {

    private static final String QUEUE = Subscription.queueNameOf("mine");

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);
    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        subscribe("mine", false);
    }

    @AfterEach
    void close() throws IOException {
        manager.close();
    }

    private void subscribe(String name, boolean durable) throws IOException {
        subscribe(name, "news", durable);
    }

    private void subscribe(String name, String topic, boolean durable) throws IOException {
        manager.createSubscription(new Subscription(name, TopicFilter.parse(topic), "", durable));
    }

    private int publish(int body) throws IOException {
        return manager.publish("news", new byte[] {(byte) body}).delivered();
    }

    private Delivery take() throws IOException {
        return manager.take(QUEUE, Selector.ALL).orElseThrow();
    }

    /** Whether anything is left of one that has ended. None of it is to be found by its name. */
    private boolean isThere() {
        assertTrue(manager.queueStats(QUEUE).isEmpty());
        assertTrue(manager.allQueueStats().stream().noneMatch(queue -> queue.name().equals(QUEUE)));
        assertFalse(manager.queueNames().contains(QUEUE));
        return manager.retiredCount() > 0;
    }

    @Test
    @DisplayName("it goes at once, with what was waiting on it")
    void nothingOut() throws IOException {
        publish(1);
        manager.retireSubscription("mine");
        assertFalse(isThere());
        assertTrue(manager.subscriptions().isEmpty());
        assertEquals(0, publish(2));
    }

    @Test
    @DisplayName("a durable one stays, and one that is not there is nothing to retire")
    void notADurableOne() throws IOException {
        subscribe("lasting", true);
        manager.retireSubscription("lasting");
        manager.retireSubscription("no-such");
        assertEquals(2, publish(1));
    }

    @Test
    @DisplayName("what a consumer still has stays until it is settled, and is all that does")
    void oneOut() throws IOException {
        publish(1);
        publish(2);
        Delivery out = take();
        manager.retireSubscription("mine");
        assertEquals(0, publish(3));
        manager.runHousekeeping();
        assertTrue(isThere());

        assertTrue(manager.acknowledge(out.leased(), 0));
        manager.runHousekeeping();
        assertFalse(isThere());
    }

    @Test
    @DisplayName("nothing on it is anybody else's to have, whether it is out or has come back")
    void nobodyElses() throws IOException {
        publish(1);
        Delivery out = take();
        manager.retireSubscription("mine");
        for (int i = 0; i < 2; i++) {
            assertThrows(IllegalArgumentException.class, () -> manager.take(QUEUE, Selector.ALL));
            assertThrows(IllegalArgumentException.class, () -> manager.purgeQueue(QUEUE));
            assertThrows(IllegalArgumentException.class, () -> manager.deleteQueue(QUEUE));
            assertThrows(IllegalArgumentException.class, () -> manager.put(QUEUE, new byte[1]));
            manager.abandonAll(List.of(out.leased()));
        }
        assertTrue(isThere(), "until the next sweep");
    }

    @Test
    @DisplayName("a consumer that comes back has what was kept for it, and may say anything of it")
    void comesBack() throws IOException {
        for (int answer = 0; answer < 3; answer++) {
            publish(1);
            Leased out = take().leased();
            assertTrue(manager.holdDelivery(out, Duration.ofSeconds(60)));
            manager.retireSubscription("mine");
            assertEquals(1, manager.heldDeliveryCount());
            Leased again = manager.resumeDelivery(out).orElseThrow().leased();
            assertTrue(switch (answer) {
                case 0 -> manager.acknowledge(again, 0);
                case 1 -> manager.release(again);
                default -> manager.negativeAcknowledge(again);
            });
            manager.runHousekeeping();
            assertFalse(isThere());
            subscribe("mine", false);
        }
    }

    @Test
    @DisplayName("one that is handed back is not kept for anybody")
    void handedBack() throws IOException {
        publish(1);
        Delivery out = take();
        manager.retireSubscription("mine");
        manager.abandonAll(List.of(out.leased()));
        manager.runHousekeeping();
        assertFalse(isThere());
    }

    @Test
    @DisplayName("nor is one that was being held for a consumer that did not come back")
    void heldTooLong() throws IOException {
        publish(1);
        assertTrue(manager.holdDelivery(take().leased(), Duration.ofSeconds(60)));
        manager.retireSubscription("mine");
        clock.advance(Duration.ofSeconds(59));
        manager.runHousekeeping();
        assertTrue(isThere(), "it might yet");
        clock.advance(Duration.ofSeconds(2));
        manager.runHousekeeping();
        assertFalse(isThere(), "the sweep that takes the message back takes the queue as well");
    }

    @Test
    @DisplayName("a transaction that acknowledged from it can still end, either way")
    void acknowledgedInATransaction() throws IOException {
        for (boolean commit : new boolean[] {true, false}) {
            publish(1);
            long txn = manager.beginTransaction();
            assertTrue(manager.acknowledge(take().leased(), txn));
            manager.retireSubscription("mine");
            manager.runHousekeeping();
            assertTrue(isThere());
            if (commit) {
                manager.commit(txn);
            } else {
                manager.rollback(txn);
            }
            manager.runHousekeeping();
            assertFalse(isThere());
            subscribe("mine", false);
        }
    }

    @Test
    @DisplayName("what an open transaction had published to it goes nowhere")
    void publishedInATransaction() throws IOException {
        subscribe("other", false);
        long txn = manager.beginTransaction();
        PublishResult sent = manager.publish("news", new byte[] {1},
                PutOptions.defaults().inTransaction(txn));
        assertEquals(2, sent.delivered());
        manager.retireSubscription("mine");
        subscribe("mine", false);
        manager.commit(txn);
        assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
        assertEquals(1, manager.queueStats(Subscription.queueNameOf("other")).orElseThrow().depth());
    }

    @Test
    @DisplayName("a publication that was at the disk still reaches everybody else")
    void publishedMeanwhile() throws Exception {
        subscribe("lasting", true);
        Gate gate = new Gate();
        CompletableFuture<PublishResult> sent = manager.publishAsync("news", new byte[] {1},
                PutOptions.defaults(), gate);
        manager.retireSubscription("mine");
        gate.runNext();
        assertEquals(2, sent.get().delivered(), "there were two when it was sent");
        assertFalse(isThere());
        assertEquals(1, manager.queueStats(Subscription.queueNameOf("lasting")).orElseThrow().depth());
    }

    @Test
    @DisplayName("nor does it reach the next subscription of that name, which may be to something else")
    void publishedMeanwhileAndTheNameTaken() throws Exception {
        subscribe("lasting", true);
        for (boolean durable : new boolean[] {false, true}) {
            Gate gate = new Gate();
            CompletableFuture<PublishResult> sent = manager.publishAsync("news", new byte[] {1},
                    PutOptions.defaults(), gate);
            manager.retireSubscription("mine");
            subscribe("mine", "weather", durable);
            gate.runNext();
            sent.get();
            assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
            if (!durable) {
                manager.retireSubscription("mine");
                subscribe("mine", false);
            }
        }
        assertEquals(2, manager.queueStats(Subscription.queueNameOf("lasting")).orElseThrow().depth());
    }

    @Test
    @DisplayName("another of its name waits until nothing of the last one's can come back to it")
    void theNameUsedAgain() throws IOException {
        publish(1);
        publish(2);
        Delivery out = take();
        manager.retireSubscription("mine");
        String refused = assertThrows(QueueInTheWayException.class,
                () -> subscribe("mine", "weather", false)).getMessage();
        assertTrue(refused.contains("not all settled"), refused);
        assertTrue(manager.subscription("mine").isEmpty());

        manager.abandonAll(List.of(out.leased()));
        subscribe("mine", "weather", false);
        assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth(), "without waiting for a sweep");
        assertEquals(0, manager.retiredCount(), "and the last one's queue is not kept beside it");
        manager.publish("weather", new byte[] {3});
        manager.runHousekeeping();
        assertArrayEquals(new byte[] {3}, take().message().body(), "it is nobody's leftover now");
    }

    @Test
    @DisplayName("a durable subscription does not take over what is left of one that was not")
    void aDurableOneOfThatName() throws IOException {
        publish(1);
        Delivery out = take();
        manager.retireSubscription("mine");
        assertThrows(IllegalStateException.class, () -> subscribe("mine", true));
        assertTrue(manager.acknowledge(out.leased(), 0));
        subscribe("mine", true);
        publish(2);
        manager.stopAbruptly();
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    @Test
    @DisplayName("a queue of that name that no subscription left behind is not handed to one")
    void somebodyElsesQueue() throws Exception {
        manager.retireSubscription("mine");
        manager.close();
        // What 0.3.2 and earlier would write: a queue whose dead letters go to such a name.
        try (WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> { });
            log.append(new LogRecord.QueueDefine("ORDERS", 0, 0, QUEUE, 30_000));
            log.sync();
        }
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.put("ORDERS", new byte[] {1});
        Delivery out = manager.take("ORDERS", Selector.ALL).orElseThrow();
        manager.negativeAcknowledge("ORDERS", out.message().id());
        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth(), "kept, wherever it went");

        assertThrows(IllegalStateException.class, () -> subscribe("mine", true));
        Delivery dead = take();
        assertTrue(manager.acknowledge(dead.leased(), 0));
        assertThrows(QueueInTheWayException.class, () -> subscribe("mine", false),
                "it is persistent, and what this one is sent is not to be");
        assertEquals(0, manager.deleteQueue(QUEUE), "it is no subscription's, so it can be deleted");
        subscribe("mine", true);
        assertEquals(1, publish(2));
    }
}
