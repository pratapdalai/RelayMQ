package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A departing consumer's deliveries go back in one batch, for one force.
 *
 * <p>The other end of the path {@link SweepBatchingTest} covers. Housekeeping reclaims the leases
 * of a consumer that went away <em>quietly</em>; this is the same messages reclaimed the moment the
 * broker notices, which is what a dropped socket, a detached link or a hold running out all come
 * down to. Both used to pay a force per message, and this one is the worse of the two for the same
 * reason the sweep was bad: a client holds as many messages as its prefetch allows, so the size of
 * the batch is the size of the prefetch, and every one of those forces was taken under the queue
 * manager's lock with the whole broker waiting behind it. A thousand-message consumer could make
 * its own disconnect into a thousand sequential {@code fsync}s.
 *
 * <p>So these count forces, as the sweep's do, and assert the same durability line: the abandonment
 * counts reach the disk before the messages are visible again. The batch also has one thing the
 * sweep does not, and it is the reason this is not simply a loop with the force pulled out --
 * teardown paths hand back deliveries the broker may no longer have. A queue deleted underneath a
 * leaseholder, or a lease that lapsed a moment before the socket dropped, used to be an exception
 * per message that the caller caught and logged. In a batch, one of those must not cost the other
 * forty-nine.
 */
@Timeout(30)
class AbandonBatchingTest {

    private static final String ORDERS = "ORDERS";
    private static final String DLQ = "ORDERS.DLQ";

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static QueueConfig leasedFor30s(String name) {
        return new QueueConfig(name, true, QueueConfig.DEFAULT_MAX_REDELIVERY, null,
                Duration.ofSeconds(30));
    }

    /** Puts {@code count} messages on {@code queue}, leases every one, and names the deliveries. */
    private static List<QueueManager.Abandonment> leaseAll(QueueManager manager, String queue,
            int count) throws IOException {
        for (int i = 0; i < count; i++) {
            manager.put(queue, bytes("work-" + i));
        }
        List<QueueManager.Abandonment> held = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            held.add(new QueueManager.Abandonment(queue, manager.get(queue).orElseThrow().id()));
        }
        return held;
    }

    @Test
    @DisplayName("fifty deliveries handed back by a departing consumer cost one force between them")
    void aDepartingConsumerForcesOnce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            List<QueueManager.Abandonment> held = leaseAll(manager, ORDERS, 50);
            long forcesBefore = manager.forceCount();

            assertEquals(50, manager.abandonAll(held), "all fifty were in flight");

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "fifty redelivery records, one force");
            assertEquals(50, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and all fifty messages are back on the queue");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("deliveries spread across queues still cost one force for the batch")
    void aBatchAcrossQueuesForcesOnce() throws Exception {
        // Why the queue is named per delivery rather than per batch: one client consumes from
        // whatever queues it likes, and when its socket goes they all come back together.
        try (QueueManager manager = open()) {
            List<QueueManager.Abandonment> held = new ArrayList<>();
            for (int q = 0; q < 10; q++) {
                manager.defineQueue(leasedFor30s("Q" + q));
                held.addAll(leaseAll(manager, "Q" + q, 5));
            }
            long forcesBefore = manager.forceCount();

            assertEquals(50, manager.abandonAll(held));

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "ten queues, fifty records, one force");
            for (int q = 0; q < 10; q++) {
                assertEquals(5, manager.queueStats("Q" + q).orElseThrow().depth(),
                        "queue Q" + q + " should have its five messages back");
            }
        }
    }

    @Test
    @DisplayName("a connection that held nothing asks the log for nothing")
    void anEmptyBatchWritesNothing() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            long forcesBefore = manager.forceCount();
            long sequenceBefore = manager.logStats().nextSequence();

            assertEquals(0, manager.abandonAll(List.of()));

            assertEquals(forcesBefore, manager.forceCount(), "nothing to write, so nothing forced");
            assertEquals(sequenceBefore, manager.logStats().nextSequence(),
                    "and nothing appended either");
        }
    }

    @Test
    @DisplayName("a delivery whose queue has gone is skipped, and the rest of the batch still lands")
    void aDeletedQueueCostsTheBatchNothing() throws Exception {
        // The case that makes this a batch rather than a loop with the force hoisted out. An
        // administrator deleting a queue under a consumer, and that consumer then dropping, used to
        // be one caught exception per message; with the messages planned together, letting it
        // through would throw away every other message in the same teardown.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            manager.defineQueue(leasedFor30s("REPORTS"));
            List<QueueManager.Abandonment> held = new ArrayList<>(leaseAll(manager, "REPORTS", 3));
            held.addAll(leaseAll(manager, ORDERS, 20));
            manager.deleteQueue("REPORTS");

            assertEquals(20, manager.abandonAll(held),
                    "the three on the deleted queue are gone; the twenty are not");

            assertEquals(20, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "every message whose queue still exists came back");
            assertTrue(manager.queueStats("REPORTS").isEmpty(), "the deleted queue stayed deleted");
        }
    }

    @Test
    @DisplayName("a lease that lapsed just before the socket dropped is not returned twice")
    void aLapsedLeaseIsSkippedRatherThanDuplicated() throws Exception {
        // Housekeeping and a disconnect race by nature: the lease runs out, the sweep puts the
        // message back, and a moment later the broker notices the socket and hands back the same
        // delivery. Returning it again would put one message on a queue twice.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            List<QueueManager.Abandonment> held = leaseAll(manager, ORDERS, 5);
            clock.advance(Duration.ofSeconds(31));
            assertEquals(5, manager.runHousekeeping(), "the sweep got there first");

            assertEquals(0, manager.abandonAll(held), "so there is nothing left in flight");

            assertEquals(5, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "five messages, not ten");
        }
    }

    @Test
    @DisplayName("a non-persistent queue's deliveries come back without touching the log")
    void aNonPersistentBatchWritesNothing() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig("FAST", false,
                    QueueConfig.DEFAULT_MAX_REDELIVERY, null, Duration.ofSeconds(30)));
            List<QueueManager.Abandonment> held = leaseAll(manager, "FAST", 20);
            long forcesBefore = manager.forceCount();

            assertEquals(20, manager.abandonAll(held));

            assertEquals(forcesBefore, manager.forceCount(),
                    "there is no log record for a queue that has no log");
            assertEquals(20, manager.queueStats("FAST").orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("the counts are on the disk before the messages are visible again")
    void theBatchIsDurableBeforeItIsVisible() throws Exception {
        // The same line the sweep draws, and for the same reason: a consumer that crashes on the
        // same message every time it starts has to reach its abandonment limit, and it only does so
        // if each crash is still counted after the next restart.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            assertEquals(20, manager.abandonAll(leaseAll(manager, ORDERS, 20)));
            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            List<Message> recovered = new ArrayList<>();
            Optional<Message> next;
            while ((next = reopened.get(ORDERS)).isPresent()) {
                recovered.add(next.get());
            }
            assertEquals(20, recovered.size(), "every returned message survived the kill");
            assertTrue(recovered.stream().allMatch(m -> m.abandonedCount() >= 1),
                    "and each remembers the delivery nobody answered for: "
                            + recovered.stream().map(Message::abandonedCount).toList());
        }
    }

    @Test
    @DisplayName("an abandonment is not a reported failure, however many of them arrive at once")
    void aBatchCountsAbandonmentsAndNotBackouts() throws Exception {
        // The distinction the whole method exists for. A client with a large prefetch loses messages
        // it never looked at along with the one it was working on, so counting a dropped socket as
        // a reported failure would dead-letter untouched work -- which is what this broker used to
        // do.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            assertEquals(10, manager.abandonAll(leaseAll(manager, ORDERS, 10)));

            Message back = manager.get(ORDERS).orElseThrow();
            assertEquals(1, back.abandonedCount(), "the delivery happened, and is counted as one");
            assertEquals(0, back.redeliveryCount(),
                    "but nobody reported a failure, so the backout count stands");
        }
    }

    @Test
    @DisplayName("a batch whose messages are past their limit dead-letters inside the same force")
    void aDeadLetteringBatchStillBatches() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(DLQ));
            // One abandoned delivery is all this queue allows, so every message here is a move, and
            // a move is three records under an internal transaction rather than one.
            manager.defineQueue(new QueueConfig(ORDERS, true, QueueConfig.DEFAULT_MAX_REDELIVERY, 0,
                    DLQ, Duration.ofSeconds(30)));
            List<QueueManager.Abandonment> held = leaseAll(manager, ORDERS, 10);
            long forcesBefore = manager.forceCount();

            assertEquals(10, manager.abandonAll(held));

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "ten dead-letter moves, thirty records, one force");
            assertEquals(10, manager.queueStats(DLQ).orElseThrow().depth(),
                    "and all ten are on the dead letter queue");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("a batch of mixed fates -- requeued, dead-lettered and already gone -- forces once")
    void oneForceCoversEveryFateInTheBatch() throws Exception {
        // What a real disconnect looks like: one client, several queues configured differently, and
        // some of what it held no longer where it left it.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(DLQ));
            manager.defineQueue(leasedFor30s(ORDERS));
            manager.defineQueue(new QueueConfig("POISON", true,
                    QueueConfig.DEFAULT_MAX_REDELIVERY, 0, DLQ, Duration.ofSeconds(30)));
            manager.defineQueue(leasedFor30s("GONE"));

            List<QueueManager.Abandonment> held = new ArrayList<>(leaseAll(manager, ORDERS, 8));
            held.addAll(leaseAll(manager, "POISON", 4));
            held.addAll(leaseAll(manager, "GONE", 2));
            manager.deleteQueue("GONE");
            long forcesBefore = manager.forceCount();

            assertEquals(12, manager.abandonAll(held), "the two on the deleted queue are not back");

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "requeues and dead-letter moves share the one force");
            assertEquals(8, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(4, manager.queueStats(DLQ).orElseThrow().depth());
        }
    }
}
