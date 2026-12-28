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
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A consumer's rejection that does not hold its thread while the record is forced.
 *
 * <p>The last forcing write to be split at the disk, and the one whose ordering is easiest to get
 * backwards. What a rejection writes is a redelivery record, and what that record carries is the
 * backout count {@code maxRedelivery} is measured against. The message must go back on the queue
 * only <em>after</em> that record is down: a message redelivered with its count lost is retried past
 * its limit, and the message that gets redelivered after a crash is, by definition, the one that
 * crashed the consumer.
 *
 * <p>So these tests look at the same window the other four continuation suites look at — after the
 * consumer's thread has gone, before the message is back — and at the one thing special to this
 * write, which is that it can end in a dead-letter move rather than a requeue, and that move writes
 * three records and must still be atomic.
 */
@Timeout(30)
class NackContinuationTest {

    private static final String ORDERS = "ORDERS";
    private static final String DLQ = "ORDERS.DLQ";

    @TempDir
    Path directory;

    private QueueManager open() throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Puts one message and takes it, so it is in flight and ready to be rejected. */
    private static long inFlight(QueueManager manager, String body) throws IOException {
        manager.put(ORDERS, bytes(body));
        return manager.get(ORDERS).orElseThrow().id();
    }

    @Test
    @DisplayName("the consumer's thread comes back before the message is back on the queue")
    void theThreadIsReturnedBeforeTheApply() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "one");
            Gate gate = new Gate();

            QueueManager.Returned returned = manager.negativeAcknowledgeAsync(ORDERS, id, gate);

            assertTrue(returned.returned(), "the answer is known before the disk is involved");
            assertFalse(returned.durable().isDone(), "and the wait for the record is not over");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "the message is still in flight: it has not been handed back yet");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertTrue(manager.get(ORDERS).isEmpty(),
                    "and nothing is deliverable, which is the ordering that matters");

            gate.runNext();
            returned.durable().get(5, TimeUnit.SECONDS);

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, manager.get(ORDERS).orElseThrow().redeliveryCount(),
                    "and now it is back, with the failed attempt counted");
        }
    }

    @Test
    @DisplayName("a rejection forced but never applied still comes back after a kill")
    void anUnappliedRejectionIsStillDurable() throws Exception {
        // The promise the force is making. The apply never runs, so in memory the message was never
        // handed back -- and the record is down, so recovery hands it back with its count advanced.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "one");
            Gate gate = new Gate();

            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            gate.awaitQueued(1);
            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            Message recovered = reopened.get(ORDERS).orElseThrow();
            assertEquals(1, recovered.redeliveryCount(),
                    "the redelivery record was forced before the apply was handed over, so the "
                            + "attempt that failed is still counted against the limit");
        }
    }

    @Test
    @DisplayName("a lapsed lease is refused on the caller's thread for no force at all")
    void aLapsedLeaseNeverReachesTheDisk() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("one"));
            Gate gate = new Gate();
            long forcesBefore = manager.forceCount();

            // Never taken, so never in flight: there is nothing to hand back.
            QueueManager.Returned returned = manager.negativeAcknowledgeAsync(ORDERS, 1, gate);

            assertFalse(returned.returned(), "there was nothing in flight to return");
            assertTrue(returned.durable().isDone(), "so there is nothing to wait for");
            assertEquals(forcesBefore, manager.forceCount(), "and nothing was forced");
            assertEquals(0, gate.queued(), "and nothing was handed to an executor");
        }
    }

    @Test
    @DisplayName("a non-persistent queue applies the return on the calling thread")
    void aNonPersistentQueueNeedsNoWait() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig("FAST", false, 10, null,
                    QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
            manager.put("FAST", bytes("one"));
            long id = manager.get("FAST").orElseThrow().id();
            Gate gate = new Gate();
            long forcesBefore = manager.forceCount();

            QueueManager.Returned returned = manager.negativeAcknowledgeAsync("FAST", id, gate);

            assertTrue(returned.returned());
            assertTrue(returned.durable().isDone(), "nothing was written, so nothing is pending");
            assertEquals(forcesBefore, manager.forceCount());
            assertEquals(0, gate.queued());
            assertEquals(1, manager.queueStats("FAST").orElseThrow().depth(),
                    "and the message is already back, because there was no disk in the way");
        }
    }

    @Test
    @DisplayName("an unknown queue is thrown at the caller, not failed through the future")
    void anUnknownQueueThrows() throws Exception {
        try (QueueManager manager = open()) {
            assertThrows(IllegalArgumentException.class,
                    () -> manager.negativeAcknowledgeAsync("NO.SUCH.QUEUE", 1, new Gate()));
        }
    }

    @Test
    @DisplayName("a rejection past the limit dead-letters, and waits for the move to be durable")
    void theDeadLetterMoveWaitsToo() throws Exception {
        // The branch that makes this write different from the other four: it can end in a move
        // rather than a requeue, and a move writes three records under an internal transaction. The
        // wait is for the commit record that closes it, so the move is still all-or-nothing.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(DLQ));
            manager.defineQueue(new QueueConfig(ORDERS, true, 0, DLQ,
                    QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
            long id = inFlight(manager, "poison");
            Gate gate = new Gate();

            QueueManager.Returned returned = manager.negativeAcknowledgeAsync(ORDERS, id, gate);

            assertTrue(returned.returned());
            assertFalse(returned.durable().isDone());
            assertEquals(0, manager.queueStats(DLQ).orElseThrow().depth(),
                    "the move must not be visible before its commit record is down");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "and the message has not left the source queue either");

            gate.runNext();
            returned.durable().get(5, TimeUnit.SECONDS);

            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth(),
                    "and then it is on the dead letter queue");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("five hundred rejections in flight share their forces")
    void rejectionsInFlightAreNotBoundedByThreads() throws Exception {
        try (QueueManager manager = open()) {
            // A limit high enough that none of these is dead-lettered: the point here is the forces,
            // and a dead-letter move writes a different number of records.
            manager.defineQueue(new QueueConfig(ORDERS, true, 1_000, null,
                    QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
            List<Long> ids = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                ids.add(inFlight(manager, "work-" + i));
            }
            Gate gate = new Gate();
            HeldCommitter committer = new HeldCommitter(gate);
            long forcesBefore = manager.forceCount();

            // The committer is held on the first, so the other four hundred and ninety-nine are
            // waiting together on any disk. This used to read the count as soon as one apply had
            // arrived and require it to be under five hundred, which it always was: by then one
            // force had happened, and the assertion could not have failed if every return that
            // followed had taken a force of its own.
            List<CompletableFuture<Void>> waits = new ArrayList<>();
            for (long id : ids) {
                waits.add(manager.negativeAcknowledgeAsync(ORDERS, id, committer).durable());
                if (waits.size() == 1) {
                    committer.awaitHeld();
                }
            }
            committer.release();

            // One thread issued five hundred returns and is still here. Blocking would have cost it
            // five hundred forces, one at a time.
            gate.runExactly(500);
            assertEquals(2, manager.forceCount() - forcesBefore,
                    "one force for the return that went alone and one for the 499 behind it");
            CompletableFuture.allOf(waits.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
            assertEquals(500, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and every one of them is back on the queue");
        }
    }

    @Test
    @DisplayName("close waits for a rejection that has not been applied")
    void closeWaitsForAnUnappliedRejection() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "one");
            Gate gate = new Gate();

            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            gate.awaitQueued(1);

            Thread closing = new Thread(() -> {
                try {
                    manager.close();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }, "closing");
            closing.start();
            closing.join(300);
            assertTrue(closing.isAlive(),
                    "close must wait for a record it has written and not yet applied");

            gate.runNext();
            closing.join(5_000);
            assertFalse(closing.isAlive(), "and then it finishes");
        } finally {
            manager.close();
        }
    }

    @Test
    @DisplayName("a message a lapsed lease already returned is not returned twice")
    void aLapsedLeaseInTheWindowDoesNotDuplicate() throws Exception {
        // The same race rollbackAsync opened, reachable from here for the same reason: the decision
        // to hand a message back and the handing back are no longer one step.
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 10, null, Duration.ofMillis(1)));
            long id = inFlight(manager, "one");
            Gate gate = new Gate();

            QueueManager.Returned returned = manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            Thread.sleep(10);
            assertEquals(1, manager.runHousekeeping(),
                    "the lease lapsed inside the window and housekeeping reclaimed the message");

            gate.runNext();
            returned.durable().get(5, TimeUnit.SECONDS);

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "one message went in and one message is on the queue");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }
}
