package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The write path with more than one producer on it.
 *
 * <p>Group commit is the one change in this broker that deliberately lets the lock go in the middle
 * of a write, so these are the tests for what can happen in that window. Two things are being
 * checked, and they pull in opposite directions: that forces really are shared, which is the point,
 * and that nothing about durability or ordering moved, which is the price that must not be paid.
 *
 * <p>A real clock, not {@link MutableClock}: these tests are about threads racing, and a clock that
 * only moves when a test moves it would hide the races.
 */
class GroupCommitTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static List<String> drain(QueueManager manager, String queue) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(queue)).isPresent()) {
            bodies.add(new String(next.get().body(), StandardCharsets.UTF_8));
        }
        return bodies;
    }

    /** Runs {@code work} on {@code threads} threads at once and fails the test if any of them throws. */
    private static void inParallel(int threads, ThrowingIntConsumer work) throws InterruptedException {
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        List<Thread> started = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            int index = i;
            Thread thread = new Thread(() -> {
                ready.countDown();
                try {
                    go.await();
                    work.accept(index);
                } catch (Throwable t) {
                    failures.add(t);
                }
            }, "producer-" + i);
            thread.start();
            started.add(thread);
        }
        ready.await();
        go.countDown();
        for (Thread thread : started) {
            thread.join();
        }
        if (!failures.isEmpty()) {
            throw new AssertionError("a thread failed: " + failures.get(0), failures.get(0));
        }
    }

    private interface ThrowingIntConsumer {
        void accept(int index) throws Exception;
    }

    @Test
    @DisplayName("concurrent producers share forces instead of queueing for their own")
    void concurrentProducersShareForces() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            // One put on its own first, so the figure below cannot be explained by a warm-up effect.
            manager.put(ORDERS, bytes("warm"));

            long forcesBefore = manager.forceCount();
            int producers = 16;
            int each = 40;
            inParallel(producers, index -> {
                for (int i = 0; i < each; i++) {
                    manager.put(ORDERS, bytes("m-" + index + "-" + i));
                }
            });
            long forces = manager.forceCount() - forcesBefore;
            int written = producers * each;

            assertEquals(written + 1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "every put must be on the queue whatever order the forces happened in");
            assertTrue(forces < written,
                    "with " + producers + " producers a force must cover more than one record; "
                            + written + " puts took " + forces + " forces");
            // Deliberately a weak bound. The exact batch size depends on how slow this machine's
            // disk is relative to its threads, and a test that asserted a ratio would fail on a fast
            // disk for the wrong reason. What must not happen is one force per record.
            assertTrue(forces <= written * 3 / 4,
                    written + " puts took " + forces + " forces, which is barely any sharing");
        }
    }

    @Test
    @DisplayName("every put that returned is on the disk, however many were in flight together")
    void concurrentPutsAreAllDurable() throws Exception {
        Set<String> acknowledged = Collections.synchronizedSet(new HashSet<>());
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        inParallel(12, index -> {
            for (int i = 0; i < 25; i++) {
                String body = "m-" + index + "-" + i;
                first.put(ORDERS, bytes(body));
                // Added only once put has returned, so this is exactly the set the broker claimed.
                acknowledged.add(body);
            }
        });
        // No clean close: whatever is on the disk is what a kill would have left there.
        first.stopAbruptly();

        try (QueueManager second = open()) {
            List<String> recovered = drain(second, ORDERS);
            assertEquals(acknowledged.size(), recovered.size());
            assertEquals(new HashSet<>(acknowledged), new HashSet<>(recovered),
                    "a put that returned normally must survive a kill, with no lock held over the force");
        }
    }

    @Test
    @DisplayName("priority order survives applies that land out of log order")
    void deliveryOrderIsUnaffectedByTheOrderAppliesLand() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            // Each producer writes one message of each priority. Because the force is outside the
            // lock, these are applied in whatever order the disk finishes them in -- which is the
            // thing this test exists to be indifferent to.
            inParallel(8, index -> {
                for (int priority = 0; priority <= 9; priority++) {
                    manager.put(ORDERS, bytes("p" + priority),
                            QueueManager.PutOptions.defaults().withPriority(priority));
                }
            });

            List<String> order = drain(manager, ORDERS);
            assertEquals(80, order.size());
            // Highest priority first, whatever order the records were applied in.
            int previous = 10;
            for (String body : order) {
                int priority = Integer.parseInt(body.substring(1));
                assertTrue(priority <= previous,
                        "priority went up from " + previous + " to " + priority + ": " + order);
                previous = priority;
            }
        }
    }

    @Test
    @DisplayName("a purge racing concurrent puts leaves memory and the log agreeing")
    void purgeRacingPutsAgreesWithReplay() throws Exception {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        AtomicInteger accepted = new AtomicInteger();
        ConcurrentLinkedQueue<String> afterThePurge = new ConcurrentLinkedQueue<>();
        CountDownLatch purged = new CountDownLatch(1);

        inParallel(9, index -> {
            if (index == 8) {
                // Give the producers a moment to get into the window between appending and applying.
                Thread.sleep(15);
                first.purgeQueue(ORDERS);
                purged.countDown();
                return;
            }
            for (int i = 0; i < 40; i++) {
                String body = "m-" + index + "-" + i;
                first.put(ORDERS, bytes(body));
                accepted.incrementAndGet();
                if (purged.getCount() == 0) {
                    afterThePurge.add(body);
                }
            }
        });

        int liveDepth = first.queueStats(ORDERS).orElseThrow().depth();
        assertTrue(liveDepth <= accepted.get());
        List<String> live = drain(first, ORDERS);
        first.close();

        // Reopening replays the same records in the order they were logged. A purge that had landed
        // between another thread's append and its apply would show up here as a message the log
        // discards and memory kept, or the other way round.
        try (QueueManager second = open()) {
            assertEquals(live, drain(second, ORDERS),
                    "what the running broker held and what replay rebuilds must be the same queue");
        }
    }

    @Test
    @DisplayName("a delete racing concurrent puts does not resurrect the queue")
    void deleteRacingPutsLeavesNothingBehind() throws Exception {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        AtomicInteger refused = new AtomicInteger();
        CountDownLatch deleting = new CountDownLatch(1);

        inParallel(7, index -> {
            if (index == 6) {
                Thread.sleep(15);
                deleting.countDown();
                first.deleteQueue(ORDERS);
                return;
            }
            for (int i = 0; i < 40; i++) {
                try {
                    first.put(ORDERS, bytes("m-" + index + "-" + i));
                } catch (IllegalArgumentException e) {
                    // The queue went while this producer was running: the expected outcome, not a
                    // failure. What must not happen is the message surviving the delete.
                    refused.incrementAndGet();
                    return;
                }
            }
        });

        deleting.await();
        assertFalse(first.queueNames().contains(ORDERS), "the queue must be gone");
        first.close();

        try (QueueManager second = open()) {
            assertFalse(second.queueNames().contains(ORDERS),
                    "replay must not rebuild a queue from puts that were logged before the delete");
        }
    }

    @Test
    @DisplayName("concurrent consumers acknowledge each message exactly once")
    void concurrentAcknowledgementsAreCountedOnce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            int total = 240;
            for (int i = 0; i < total; i++) {
                manager.put(ORDERS, bytes("m-" + i));
            }

            AtomicInteger consumed = new AtomicInteger();
            inParallel(8, index -> {
                while (true) {
                    Optional<Message> taken = manager.get(ORDERS);
                    if (taken.isEmpty()) {
                        return;
                    }
                    assertTrue(manager.acknowledge(ORDERS, taken.get().id()),
                            "a message this thread holds a lease on must acknowledge");
                    consumed.incrementAndGet();
                }
            });

            assertEquals(total, consumed.get(), "every message delivered exactly once");
            QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
            assertEquals(0, stats.depth());
            assertEquals(0, stats.inFlight());
            assertEquals(total, stats.totalAcknowledged(),
                    "acknowledgements applied outside the lock must still be counted once each");
        }
    }

    @Test
    @DisplayName("a transaction committed while others are producing is all-or-nothing")
    void commitRacingPutsStaysAtomic() throws Exception {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));

        long txn = first.beginTransaction();
        for (int i = 0; i < 10; i++) {
            first.put(ORDERS, bytes("txn-" + i), QueueManager.PutOptions.defaults().inTransaction(txn));
        }

        inParallel(8, index -> {
            if (index == 7) {
                Thread.sleep(10);
                first.commit(txn);
                return;
            }
            for (int i = 0; i < 30; i++) {
                first.put(ORDERS, bytes("plain-" + index + "-" + i));
            }
        });

        List<String> live = drain(first, ORDERS);
        assertEquals(10, live.stream().filter(b -> b.startsWith("txn-")).count(),
                "every message of a committed transaction, or none of them");
        first.close();

        try (QueueManager second = open()) {
            assertEquals(live, drain(second, ORDERS));
        }
    }
}
