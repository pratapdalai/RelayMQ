package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An acknowledgement that does not hold its thread while its record is forced.
 *
 * <p>The guarantee being protected is the mirror image of the one {@link PutContinuationTest}
 * protects, and it is just as much about an order. A message leaves memory only after the record
 * saying so is on the disk; the reverse order would let a crash in between lose the acknowledgement
 * of a message that had already been dropped, and that message would come back to a consumer which
 * had already dealt with it. {@link QueueManager#acknowledgeAsync} crosses that line with a
 * different thread from the one that wrote the record, so these tests are about the line still being
 * in the same place.
 *
 * <p>The other thing being pinned here is the shape of the call. The answer -- accepted, or a lease
 * that had already lapsed -- is given on the calling thread, before the disk; only the wait is
 * handed over. The broker depends on that split to keep its per-connection lease records on the one
 * thread each connection is pinned to, so a test that let the answer arrive late would be testing a
 * broker that could not use it.
 */
@Timeout(30)
class AckContinuationTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path directory;

    private QueueManager open() throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Puts one message and takes it, leaving it in flight and ready to be acknowledged. */
    private static long inFlight(QueueManager manager, String body) throws IOException {
        manager.put(ORDERS, bytes(body));
        return manager.get(ORDERS).orElseThrow().id();
    }

    @Test
    @DisplayName("the consumer's thread comes back before the message leaves memory")
    void theThreadIsReturnedBeforeTheApply() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "one");
            Gate gate = new Gate();

            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, gate);

            // The whole point of the change, in four assertions: the answer is already known, the
            // record is written and forced -- the apply was handed over, which happens only once the
            // log says so -- the consumer has not been made to wait for it, and the message has not
            // yet left memory.
            assertTrue(ack.accepted(), "the answer is known on this thread, before the disk");
            assertFalse(ack.durable().isDone(), "and the wait for the disk is still outstanding");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "a message whose acknowledgement has not applied is still held");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());

            gate.runNext();

            ack.durable().get(5, TimeUnit.SECONDS);
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
        }
    }

    @Test
    @DisplayName("an acknowledged message does not come back after a crash")
    void anAcknowledgedMessageStaysGone() throws Exception {
        long keep;
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            // Taken before the second is put, so that the one acknowledged is the one meant: get
            // hands out the head of the queue, not the message most recently put.
            long done = inFlight(manager, "done");
            keep = manager.put(ORDERS, bytes("keep"));
            Gate gate = new Gate();

            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(ORDERS, done, LogRecord.AUTOCOMMIT, gate);
            gate.runNext();
            ack.durable().get(5, TimeUnit.SECONDS);

            // No clean close: whatever is on the disk is what the consumer was promised.
            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            List<String> recovered = drain(reopened);
            assertEquals(List.of("keep"), recovered,
                    "the acknowledged message must stay gone and the other must come back");
            assertTrue(keep > 0);
        }
    }

    @Test
    @DisplayName("an acknowledgement whose apply never ran is still on the disk")
    void anUnappliedAcknowledgementIsStillDurable() throws Exception {
        // The order under test, from the dangerous side. The apply is handed to the executor only
        // after the log has forced the record, so a crash at that exact instant must find the
        // acknowledgement on the disk even though the message is still sitting in memory.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "gone");
            Gate gate = new Gate();

            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, gate);

            gate.awaitQueued(1);
            assertFalse(ack.durable().isDone(), "the consumer has not been told anything yet");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "and in memory the message is still held");

            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            assertEquals(List.of(), drain(reopened),
                    "the record was forced before the apply was handed over, so recovery must "
                            + "honour it even though the apply never ran");
        }
    }

    @Test
    @DisplayName("a lapsed lease is refused on the caller's thread and costs no force")
    void aLapsedLeaseNeverReachesTheDisk() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            long before = manager.forceCount();

            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(ORDERS, 404L, LogRecord.AUTOCOMMIT, gate);

            assertFalse(ack.accepted(), "nothing was leased, so there was nothing to acknowledge");
            assertTrue(ack.durable().isDone(), "a refusal is final at once; it waits for nothing");
            assertEquals(before, manager.forceCount(), "and nothing was written to force");
            assertEquals(0, gate.queued(), "so no apply was ever scheduled");
        }
    }

    @Test
    @DisplayName("an acknowledgement inside a transaction waits for its commit, not for itself")
    void aTransactionalAcknowledgementIsSettledAtOnce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "pending");
            Gate gate = new Gate();
            long txn = manager.beginTransaction();

            QueueManager.Acknowledgement ack = manager.acknowledgeAsync(ORDERS, id, txn, gate);

            assertTrue(ack.accepted());
            assertTrue(ack.durable().isDone(),
                    "a transactional acknowledgement is made durable by its commit, so it has "
                            + "nothing of its own to wait for");
            assertEquals(0, gate.queued());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "and the message is still held until the transaction resolves");

            manager.commit(txn);
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("an unknown queue is refused on the caller's thread, not through the future")
    void validationThrowsRatherThanFailingTheFuture() throws Exception {
        // The contract the broker's handler is built on. It acts on the answer before it waits, so a
        // refused acknowledgement has to stop it before it gets that far; a failed future would be
        // noticed only afterwards, with the session's lease records already moved.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();

            assertThrows(IllegalArgumentException.class,
                    () -> manager.acknowledgeAsync("NO_SUCH_QUEUE", 1L, LogRecord.AUTOCOMMIT, gate));
            assertThrows(IllegalArgumentException.class,
                    () -> manager.acknowledgeAsync(ORDERS, 1L, 9_999L, gate),
                    "an unknown transaction is refused the same way");
        }
    }

    @Test
    @DisplayName("far more acknowledgements can be in flight than there are threads to run them")
    void acknowledgementsInFlightAreNotBoundedByThreads() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            int messages = 500;
            List<Long> ids = new ArrayList<>(messages);
            for (int i = 0; i < messages; i++) {
                ids.add(inFlight(manager, "m" + i));
            }
            Gate gate = new Gate();
            HeldCommitter committer = new HeldCommitter(gate);
            long forcesBefore = manager.forceCount();

            // One thread, five hundred acknowledgements, none of them holding it. A consumer that
            // acknowledged by blocking would have needed five hundred threads to get this far. The
            // committer is held on the first, so the rest wait together whatever the disk is like.
            List<QueueManager.Acknowledgement> acks = new ArrayList<>(messages);
            for (long id : ids) {
                acks.add(manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, committer));
                if (acks.size() == 1) {
                    committer.awaitHeld();
                }
            }
            committer.release();

            gate.runExactly(messages);
            for (QueueManager.Acknowledgement ack : acks) {
                assertTrue(ack.accepted());
                ack.durable().get(5, TimeUnit.SECONDS);
            }
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());

            assertEquals(2, manager.forceCount() - forcesBefore,
                    "one force for the acknowledgement that went alone and one for the "
                            + (messages - 1) + " that waited together");
        }
    }

    @Test
    @DisplayName("a delete waits for an acknowledgement that is written but not applied")
    void aWholesaleOperationWaitsForAPendingAcknowledgement() throws Exception {
        // The ordering rule the continuation must not break. A delete that landed between an
        // acknowledgement's append and its apply would write its record after it, and the apply --
        // running afterwards -- would be asked to settle a message on a queue that no longer exists.
        // Purge and close are guarded the same way, by the count of writes in flight.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "orphan");
            Gate gate = new Gate();
            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, gate);

            CountDownLatch deleted = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread deleter = new Thread(() -> {
                try {
                    manager.deleteQueue(ORDERS);
                } catch (Throwable e) {
                    failure.set(e);
                } finally {
                    deleted.countDown();
                }
            }, "deleter");
            deleter.start();

            assertFalse(deleted.await(200, TimeUnit.MILLISECONDS),
                    "a delete must not overtake an acknowledgement already in the log");

            gate.runNext();
            ack.durable().get(5, TimeUnit.SECONDS);
            assertTrue(deleted.await(5, TimeUnit.SECONDS),
                    "the delete proceeds once the acknowledgement applies");
            deleter.join();
            assertNull(failure.get());
            assertTrue(manager.queueStats(ORDERS).isEmpty());
        }
    }

    @Test
    @DisplayName("close waits for an acknowledgement that has been written but not applied")
    void closeWaitsForAnUnappliedAcknowledgement() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long id = inFlight(manager, "mid-flight");
            Gate gate = new Gate();
            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, gate);

            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            CountDownLatch closed = new CountDownLatch(1);
            Thread closer = new Thread(() -> {
                try {
                    manager.close();
                } catch (Throwable t) {
                    closeFailure.set(t);
                } finally {
                    closed.countDown();
                }
            }, "closer");
            closer.start();

            assertFalse(closed.await(200, TimeUnit.MILLISECONDS),
                    "close must not finish while a written acknowledgement has not been applied");

            gate.runNext();
            ack.durable().get(5, TimeUnit.SECONDS);
            assertTrue(closed.await(5, TimeUnit.SECONDS),
                    "close must finish once the acknowledgement applies");
            assertNull(closeFailure.get());
        } finally {
            manager.close();
        }
    }

    @Test
    @DisplayName("an executor that will not take the apply still leaves the broker closeable")
    void aRejectedApplyUndoesTheWrite() throws Exception {
        // A shutdown that rejects the apply must not leave the acknowledgement counted as in flight
        // for ever, because that count is what close waits on.
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        long id = inFlight(manager, "rejected");

        QueueManager.Acknowledgement ack = manager.acknowledgeAsync(ORDERS, id,
                LogRecord.AUTOCOMMIT, task -> {
                    throw new RejectedExecutionException("shutting down");
                });

        assertTrue(ack.accepted(), "the decision was made before the executor was asked");
        CompletableFuture<Void> durable = ack.durable();
        assertThrows(java.util.concurrent.ExecutionException.class,
                () -> durable.get(5, TimeUnit.SECONDS),
                "the consumer is told, rather than left waiting for an apply that will never run");
        // The point of the test: this returns instead of waiting for ever.
        manager.close();
    }

    private static List<String> drain(QueueManager manager) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(ORDERS)).isPresent()) {
            bodies.add(new String(next.get().body(), StandardCharsets.UTF_8));
        }
        return bodies;
    }
}
