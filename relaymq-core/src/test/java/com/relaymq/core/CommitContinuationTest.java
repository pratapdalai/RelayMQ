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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A commit that does not hold its thread while its record is forced.
 *
 * <p>This is the sharpest line in the broker. A transaction's puts become visible and its
 * acknowledgements take effect at the instant its commit record is durable -- all of them, together.
 * Before that force a crash discards the whole transaction; after it a crash replays the whole
 * transaction. There is no instant at which it is half done.
 *
 * <p>{@link QueueManager#commitAsync} moves the thread that crosses that line without moving the
 * line, and these tests exist to prove the second half of that sentence. They watch the window a
 * real pool closes in microseconds: after the committing thread has gone, before the transaction has
 * taken effect. In that window the transaction must still look entirely uncommitted, and a crash
 * there must still replay it in full, because its record is already down.
 */
@Timeout(30)
class CommitContinuationTest {

    private static final String ORDERS = "ORDERS";
    private static final String AUDIT = "AUDIT";

    @TempDir
    Path directory;

    private QueueManager open() throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("the committing thread comes back before the transaction takes effect")
    void theThreadIsReturnedBeforeTheApply() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("one"), inTransaction(txn));
            manager.put(ORDERS, bytes("two"), inTransaction(txn));

            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);

            // The commit record is written and forced -- the apply was handed over, which happens
            // only once the log says so -- and still nothing the transaction did is visible.
            assertFalse(committed.isDone(), "the committer must not be finished before its apply");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "a transaction whose apply has not run must look entirely uncommitted");
            assertTrue(manager.get(ORDERS).isEmpty(), "and none of it must be deliverable");

            gate.runNext();

            committed.get(5, TimeUnit.SECONDS);
            assertEquals(2, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and then all of it arrives, together");
        }
    }

    @Test
    @DisplayName("a transaction spanning queues becomes visible everywhere at once")
    void everyQueueChangesTogether() throws Exception {
        // All-or-nothing is the guarantee, so the test watches more than one queue across the
        // window: there must be no instant at which one queue has the transaction and another does
        // not.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(AUDIT));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("order"), inTransaction(txn));
            manager.put(AUDIT, bytes("audit"), inTransaction(txn));

            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.queueStats(AUDIT).orElseThrow().depth());

            gate.runNext();
            committed.get(5, TimeUnit.SECONDS);

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.queueStats(AUDIT).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a commit's puts and acknowledgements take effect together")
    void putsAndAcknowledgementsLandTogether() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(AUDIT));
            // The classic consume-and-produce transaction: take a message off one queue, put the
            // result on another, and let both halves stand or fall together.
            manager.put(ORDERS, bytes("work"));
            long taken = manager.get(ORDERS).orElseThrow().id();
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, taken, txn);
            manager.put(AUDIT, bytes("done"), inTransaction(txn));

            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "the acknowledgement has not taken effect yet");
            assertEquals(0, manager.queueStats(AUDIT).orElseThrow().depth(),
                    "and neither has the put");

            gate.runNext();
            committed.get(5, TimeUnit.SECONDS);

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
            assertEquals(1, manager.queueStats(AUDIT).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a commit whose apply never ran is still replayed in full")
    void anUnappliedCommitIsStillDurable() throws Exception {
        // The line under test, from the dangerous side. The apply is handed over only after the
        // commit record is forced, so a crash at that instant must replay the whole transaction even
        // though not one of its changes had reached memory.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("one"), inTransaction(txn));
            manager.put(ORDERS, bytes("two"), inTransaction(txn));

            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);

            gate.awaitQueued(1);
            assertFalse(committed.isDone(), "the committer has not been told anything yet");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and in memory the transaction has not happened");

            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            assertEquals(List.of("one", "two"), drain(reopened, ORDERS),
                    "the commit record was forced before the apply was handed over, so recovery "
                            + "must replay the whole transaction even though the apply never ran");
        }
    }

    @Test
    @DisplayName("a transaction crashed before its commit record is forced leaves nothing behind")
    void anUnforcedCommitReplaysNothing() throws Exception {
        // The other side of the same line, and the reason the apply may not run early: up to the
        // force, the whole transaction is discarded.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("one"), inTransaction(txn));
            manager.put(ORDERS, bytes("two"), inTransaction(txn));

            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            assertEquals(List.of(), drain(reopened, ORDERS),
                    "an uncommitted transaction must leave nothing on the queue");
        }
    }

    @Test
    @DisplayName("a transaction that logged nothing commits on the calling thread")
    void anEmptyTransactionNeedsNoForce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            long before = manager.forceCount();

            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);

            assertTrue(committed.isDone(),
                    "there is no record to wait for, so there is nothing to hand over");
            assertEquals(0, gate.queued(), "and no apply was scheduled");
            assertEquals(before, manager.forceCount(), "nothing was written, so nothing was forced");
            committed.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @DisplayName("an unknown transaction is refused on the caller's thread, not through the future")
    void validationThrowsRatherThanFailingTheFuture() throws Exception {
        // The contract the broker's handler is built on: it drops the transaction from the session
        // straight after this call, so a commit that was refused has to stop it before it gets
        // there. A failed future would be seen only afterwards.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();

            assertThrows(IllegalArgumentException.class, () -> manager.commitAsync(9_999L, gate));

            long txn = manager.beginTransaction();
            manager.commit(txn);
            assertThrows(IllegalArgumentException.class, () -> manager.commitAsync(txn, gate),
                    "and so is one that has already been committed");
        }
    }

    @Test
    @DisplayName("far more commits can be in flight at once than there are threads to run them")
    void commitsInFlightAreNotBoundedByThreads() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            HeldCommitter committer = new HeldCommitter(gate);
            int transactions = 200;
            List<CompletableFuture<Void>> committed = new ArrayList<>(transactions);
            long forcesBefore = manager.forceCount();

            // One thread, two hundred transactions committing at once. Blocking would have needed
            // two hundred threads, which is the limit this milestone exists to remove. The first
            // goes alone and the committer is held on it, so that the other hundred and
            // ninety-nine are waiting together because they were made to and not because this
            // machine's disk happened to be slower than this loop.
            for (int i = 0; i < transactions; i++) {
                long txn = manager.beginTransaction();
                manager.put(ORDERS, bytes("m" + i), inTransaction(txn));
                committed.add(manager.commitAsync(txn, committer));
                if (i == 0) {
                    committer.awaitHeld();
                }
            }
            committer.release();

            gate.runExactly(transactions);
            for (CompletableFuture<Void> future : committed) {
                future.get(5, TimeUnit.SECONDS);
            }
            assertEquals(transactions, manager.queueStats(ORDERS).orElseThrow().depth());

            assertEquals(2, manager.forceCount() - forcesBefore,
                    "one force for the commit that went alone and one for the "
                            + (transactions - 1) + " that waited together");
        }
    }

    @Test
    @DisplayName("close waits for a commit that has been written but not applied")
    void closeWaitsForAnUnappliedCommit() throws Exception {
        // Closing out from under a forced-but-unapplied commit would answer a committer whose
        // transaction is already on the disk with a failure, and the broker's count of writes in
        // flight is the only thing that stops it.
        QueueManager manager = open();
        try {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("mid-flight"), inTransaction(txn));
            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);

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
                    "close must not finish while a written commit has not been applied");

            gate.runNext();
            committed.get(5, TimeUnit.SECONDS);
            assertTrue(closed.await(5, TimeUnit.SECONDS),
                    "close must finish once the commit applies");
            assertNull(closeFailure.get());
        } finally {
            manager.close();
        }
    }

    @Test
    @DisplayName("an executor that will not take the apply still leaves the broker closeable")
    void aRejectedApplyUndoesTheWrite() throws Exception {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("rejected"), inTransaction(txn));

        CompletableFuture<Void> committed = manager.commitAsync(txn, task -> {
            throw new RejectedExecutionException("shutting down");
        });

        assertThrows(ExecutionException.class, () -> committed.get(5, TimeUnit.SECONDS),
                "the committer is told, rather than left waiting for an apply that will not run");
        // The point of the test: this returns instead of waiting for ever.
        manager.close();
    }

    private static QueueManager.PutOptions inTransaction(long txn) {
        return QueueManager.PutOptions.defaults().inTransaction(txn);
    }

    private static List<String> drain(QueueManager manager, String queue) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(queue)).isPresent()) {
            bodies.add(new String(next.get().body(), StandardCharsets.UTF_8));
        }
        return bodies;
    }
}
