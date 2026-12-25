package com.infymq.core;

import com.infymq.core.queue.Message;
import com.infymq.core.queue.QueueConfig;
import com.infymq.core.wal.SyncPolicy;
import com.infymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A put that does not hold its thread while its record is forced.
 *
 * <p>The guarantee being protected is the same one {@link RecoveryTest} protects, and it is a
 * guarantee about an <em>order</em>: a message becomes visible to consumers only after its record is
 * on the disk. {@link QueueManager#putAsync} crosses that line with a different thread from the one
 * that wrote the record, so these tests are about the line still being crossed in the same place and
 * in the same direction.
 *
 * <p>Most of them drive the apply by hand, through a {@link Gate} that holds tasks until the test
 * runs them. That is the only way to observe the window the whole milestone is about: between the
 * producer returning its thread and the message appearing on the queue.
 */
@Timeout(30)
class PutContinuationTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path directory;

    /**
     * An executor that runs nothing until it is told to.
     *
     * <p>Standing in for the broker's thread pool, so that a test can look at the broker in the
     * moment after a producer has gone and before the message has arrived.
     */
    private static final class Gate implements Executor {
        private final Deque<Runnable> pending = new ArrayDeque<>();

        @Override
        public synchronized void execute(Runnable command) {
            pending.add(command);
            notifyAll();
        }

        synchronized int queued() {
            return pending.size();
        }

        /** Waits for a task to arrive, then runs it. Fails the test rather than hanging for ever. */
        void runNext() throws InterruptedException {
            Runnable task;
            synchronized (this) {
                long deadline = System.currentTimeMillis() + 5_000;
                while (pending.isEmpty()) {
                    long left = deadline - System.currentTimeMillis();
                    assertTrue(left > 0, "no apply was ever handed to the executor");
                    wait(left);
                }
                task = pending.poll();
            }
            task.run();
        }

        /**
         * Runs exactly {@code n} tasks, waiting for each.
         *
         * <p>Not "run what is queued": a put's apply is handed over only once the committer has
         * forced its record, so at any instant the queue holds the applies that are ready and not
         * the ones still at the disk. Draining what happens to be there leaves the rest written and
         * unapplied, which is a broker that cannot shut down.
         */
        void runExactly(int n) throws InterruptedException {
            for (int i = 0; i < n; i++) {
                runNext();
            }
        }

        /** Waits for {@code n} applies to be handed over, without running any of them. */
        synchronized void awaitQueued(int n) throws InterruptedException {
            long deadline = System.currentTimeMillis() + 5_000;
            while (pending.size() < n) {
                long left = deadline - System.currentTimeMillis();
                assertTrue(left > 0, "only " + pending.size() + " of " + n + " applies arrived");
                wait(left);
            }
        }
    }

    private QueueManager open() throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("the producer's thread comes back before the message is on the queue")
    void theThreadIsReturnedBeforeTheApply() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();

            CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("one"),
                    QueueManager.PutOptions.defaults(), gate);

            // This is the whole milestone in three assertions: putAsync has returned, the record is
            // written and forced -- the apply was handed over, which only happens once the log says
            // so -- and the message is not yet anywhere a consumer could reach it.
            assertFalse(accepted.isDone(), "the put must not be finished before its apply runs");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "a message whose apply has not run must not be on the queue");
            assertTrue(manager.get(ORDERS).isEmpty(), "and must not be deliverable");

            gate.runNext();

            assertEquals(1L, accepted.get(5, TimeUnit.SECONDS));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            Message delivered = manager.get(ORDERS).orElseThrow();
            assertEquals("one", new String(delivered.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    @DisplayName("a message is never deliverable before its record is on the disk")
    void nothingIsVisibleBeforeItIsDurable() throws Exception {
        // The ordering guarantee, checked the only way it can be from outside: at every point
        // between the put and its apply, whatever the queue will hand out must already be durable.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            List<CompletableFuture<Long>> accepted = new ArrayList<>();
            for (int i = 1; i <= 20; i++) {
                accepted.add(manager.putAsync(ORDERS, bytes("m" + i),
                        QueueManager.PutOptions.defaults(), gate));
            }

            int applied = 0;
            for (int i = 0; i < 20; i++) {
                gate.runNext();
                applied++;
                // Everything the queue will give out is already forced, because the apply only runs
                // after the log said the record was durable.
                assertTrue(manager.logStats().nextSequence() >= applied);
                assertEquals(applied, manager.queueStats(ORDERS).orElseThrow().depth(),
                        "exactly the applied messages are on the queue");
            }
            assertEquals(20, applied);
            for (CompletableFuture<Long> future : accepted) {
                assertNotNull(future.get(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    @DisplayName("far more puts can be in flight at once than there are threads to run them")
    void writesInFlightAreNotBoundedByThreads() throws Exception {
        // The reason the milestone exists. One thread issues two thousand puts and none of them
        // holds it; a blocking put would have needed two thousand threads to reach the same point.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            int messages = 2_000;
            List<CompletableFuture<Long>> accepted = new ArrayList<>(messages);
            for (int i = 0; i < messages; i++) {
                accepted.add(manager.putAsync(ORDERS, bytes("m" + i),
                        QueueManager.PutOptions.defaults(), gate));
            }

            gate.runExactly(messages);

            Set<Long> ids = new HashSet<>();
            for (CompletableFuture<Long> future : accepted) {
                assertTrue(ids.add(future.get(5, TimeUnit.SECONDS)), "every id must be distinct");
            }
            assertEquals(messages, ids.size());
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a backlog of waiting puts is covered by far fewer forces than there are puts")
    void onePutDoesNotMeanOneForce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            int messages = 1_000;
            long forcesBefore = manager.forceCount();
            List<CompletableFuture<Long>> accepted = new ArrayList<>(messages);
            for (int i = 0; i < messages; i++) {
                accepted.add(manager.putAsync(ORDERS, bytes("m" + i),
                        QueueManager.PutOptions.defaults(), gate));
            }
            gate.runExactly(messages);
            for (CompletableFuture<Long> future : accepted) {
                future.get(5, TimeUnit.SECONDS);
            }

            long forces = manager.forceCount() - forcesBefore;
            assertTrue(forces > 0, "something must have reached the disk");
            assertTrue(forces < messages,
                    "a thousand puts that cost a thousand forces would be no group commit at all, "
                            + "but this run used " + forces);
        }
    }

    @Test
    @DisplayName("a put confirmed through the continuation survives a kill")
    void anAcceptedPutSurvivesAKill() throws Exception {
        long id;
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("durable"),
                    QueueManager.PutOptions.defaults(), gate);
            gate.runNext();
            id = accepted.get(5, TimeUnit.SECONDS);
            // No clean close: whatever is on the disk is what the producer was promised.
            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            Message recovered = reopened.get(ORDERS).orElseThrow();
            assertEquals(id, recovered.id());
            assertEquals("durable", new String(recovered.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    @DisplayName("every put answered before a kill is still there afterwards")
    void everyAnsweredPutSurvivesAKill() throws Exception {
        // The promise, checked where it is cheapest to break. A put is answered when the log says
        // its record is on the disk, and the boundary between "forced" and "appended since the force
        // began" is one comparison wide: a record that arrives while a force is running is NOT
        // covered by it, and answering it anyway would be answering a put whose bytes are still in a
        // buffer. Nothing in memory can tell the difference -- only a kill can.
        //
        // So: write hard, kill in the middle, and insist that every id a producer was given comes
        // back. Ids not yet answered are not asserted either way; they are the at-least-once case.
        Set<Long> answered = new HashSet<>();
        ExecutorService applies = Executors.newFixedThreadPool(4);
        try {
            try (QueueManager manager = open()) {
                manager.defineQueue(QueueConfig.persistent(ORDERS));
                List<CompletableFuture<Long>> issued = new ArrayList<>();
                for (int i = 0; i < 400; i++) {
                    issued.add(manager.putAsync(ORDERS, bytes("m" + i),
                            QueueManager.PutOptions.defaults(), applies));
                }

                // Let a good number of them be answered while the rest are still arriving, so that
                // the kill lands with records in every state at once.
                for (int i = 0; i < 50; i++) {
                    issued.get(i).get(10, TimeUnit.SECONDS);
                }
                for (CompletableFuture<Long> future : issued) {
                    if (future.isDone() && !future.isCompletedExceptionally()) {
                        answered.add(future.getNow(-1L));
                    }
                }

                manager.stopAbruptly();
            }

            assertTrue(answered.size() >= 50, "the test needs answered puts to be worth anything");

            try (QueueManager reopened = open()) {
                Set<Long> recovered = new HashSet<>();
                Optional<Message> next;
                while ((next = reopened.get(ORDERS)).isPresent()) {
                    recovered.add(next.get().id());
                }
                for (long id : answered) {
                    assertTrue(recovered.contains(id),
                            "message " + id + " was answered before the kill and is not in the log; "
                                    + answered.size() + " were answered, " + recovered.size()
                                    + " recovered");
                }
            }
        } finally {
            applies.shutdownNow();
        }
    }

    @Test
    @DisplayName("a record the log called durable survives a kill even if the apply never ran")
    void anUnappliedPutIsStillDurable() throws Exception {
        // The honest other half of the guarantee. Once the log says the record is on the disk, it is
        // on the disk -- whether or not this broker got as far as putting the message on a queue, and
        // whether or not the producer was ever told. Recovery produces it, which is at-least-once and
        // exactly what an unanswered put has always meant.
        //
        // The wait matters: the apply is handed over only after the force, so waiting for it to
        // arrive is how this test knows the record is durable without asking the log directly. Kill
        // before that point and the record is still in a buffer, which a kill is entitled to discard.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("unanswered"),
                    QueueManager.PutOptions.defaults(), gate);

            gate.awaitQueued(1);
            assertFalse(accepted.isDone(), "the producer has not been told anything yet");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and the message is not on the queue");

            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            Message recovered = reopened.get(ORDERS).orElseThrow(
                    () -> new AssertionError("a record the log confirmed was not recovered"));
            assertEquals("unanswered", new String(recovered.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    @DisplayName("a delete waits for a put that is written but not applied, rather than passing it")
    void aWholesaleOperationWaitsForAPendingPut() throws Exception {
        // The ordering rule the continuation must not break. A delete that landed between a put's
        // append and its apply would write its record after the put's, so replay would end with the
        // message gone -- while the apply, running afterwards, would leave it sitting in memory on a
        // queue that no longer exists. Purge and close are guarded the same way.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("orphan"),
                    QueueManager.PutOptions.defaults(), gate);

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
                    "a delete must not overtake a put whose record is already in the log");

            gate.runNext();
            assertEquals(1L, accepted.get(5, TimeUnit.SECONDS),
                    "the put is answered: its record is on the disk and it was accepted");
            assertTrue(deleted.await(5, TimeUnit.SECONDS), "the delete proceeds once the put applies");
            deleter.join();
            assertNull(failure.get());
            assertTrue(manager.queueStats(ORDERS).isEmpty(), "the queue is gone, message and all");
        }
    }

    @Test
    @DisplayName("close waits for a put that has been written but not applied")
    void closeWaitsForAnUnappliedPut() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("mid-flight"),
                    QueueManager.PutOptions.defaults(), gate);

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

            // Closing a broker out from under a written-but-unapplied put would fail a put whose
            // record is already on the disk, so recovery would deliver a message the producer was
            // told had not been accepted.
            assertFalse(closed.await(200, TimeUnit.MILLISECONDS),
                    "close must not finish while a written put has not been applied");

            gate.runNext();
            assertEquals(1L, accepted.get(5, TimeUnit.SECONDS));
            assertTrue(closed.await(5, TimeUnit.SECONDS), "close must finish once the put applies");
            assertNull(closeFailure.get());
        } finally {
            manager.close();
        }
    }

    @Test
    @DisplayName("a put that cannot be confirmed is refused and leaves nothing pinned")
    void aPutThatCannotBeConfirmedIsUndone() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            // An executor that refuses the work, standing in for a broker whose pool has stopped.
            Executor refusing = task -> {
                throw new java.util.concurrent.RejectedExecutionException("pool is shut");
            };

            CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("refused"),
                    QueueManager.PutOptions.defaults(), refusing);

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> accepted.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failure.getCause());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "a message this broker could not confirm must not be deliverable");
            // The counter close() waits on must have come back down, or a shutdown would hang.
            manager.close();
        }
    }

    @Test
    @DisplayName("a put refused before anything is written fails the future rather than throwing")
    void validationFailsTheFuture() throws Exception {
        try (QueueManager manager = open()) {
            Gate gate = new Gate();

            CompletableFuture<Long> missingQueue = manager.putAsync("NO.SUCH.QUEUE", bytes("x"),
                    QueueManager.PutOptions.defaults(), gate);

            assertTrue(missingQueue.isCompletedExceptionally());
            assertEquals(0, gate.queued(), "nothing was written, so there is nothing to apply");
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> missingQueue.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        }
    }

    @Test
    @DisplayName("a put with nothing to force is finished before the call returns")
    void writesWithNothingToForceStayInline() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
            Gate gate = new Gate();

            // Non-persistent: no record, so no force and no continuation.
            CompletableFuture<Long> volatilePut = manager.putAsync("SCRATCH", bytes("fast"),
                    QueueManager.PutOptions.defaults(), gate);
            assertTrue(volatilePut.isDone(), "a message with no log record has nothing to wait for");
            assertEquals(1, manager.queueStats("SCRATCH").orElseThrow().depth());

            // Transactional: the commit is what the producer is told about, not the put.
            long txn = manager.beginTransaction();
            CompletableFuture<Long> inTransaction = manager.putAsync(ORDERS, bytes("later"),
                    QueueManager.PutOptions.defaults().inTransaction(txn), gate);
            assertTrue(inTransaction.isDone(), "a transactional put is settled by its commit");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());

            assertEquals(0, gate.queued(), "neither case should have needed an apply thread");
            manager.commit(txn);
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a resend is answered from the index without touching the disk")
    void aResendIsSettledAtOnce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            com.infymq.core.wal.DeliveryKey key =
                    com.infymq.core.wal.DeliveryKey.of("sender", "link", new byte[] {7});

            CompletableFuture<Long> first = manager.putAsync(ORDERS, bytes("once"),
                    QueueManager.PutOptions.defaults().forDelivery(key), gate);
            gate.runNext();
            long id = first.get(5, TimeUnit.SECONDS);

            CompletableFuture<Long> resent = manager.putAsync(ORDERS, bytes("once"),
                    QueueManager.PutOptions.defaults().forDelivery(key), gate);

            assertTrue(resent.isDone(), "a delivery already stored is answered from memory");
            assertEquals(id, resent.get(5, TimeUnit.SECONDS));
            assertEquals(0, gate.queued());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "a resend must not become a second message");
        }
    }

    @Test
    @DisplayName("blocking and non-blocking puts can run against each other")
    void bothPutsShareTheSameForces() throws Exception {
        // Both paths force through the same lock, so a broker part-way through adopting the
        // continuation -- or one whose AMQP side still blocks -- must behave like one that is not.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            ExecutorService applies = Executors.newFixedThreadPool(2);
            try {
                int each = 200;
                List<CompletableFuture<Long>> accepted = new ArrayList<>();
                CountDownLatch blockingDone = new CountDownLatch(1);
                Thread blocking = new Thread(() -> {
                    try {
                        for (int i = 0; i < each; i++) {
                            manager.put(ORDERS, bytes("blocking-" + i));
                        }
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } finally {
                        blockingDone.countDown();
                    }
                }, "blocking-producer");
                blocking.start();
                for (int i = 0; i < each; i++) {
                    accepted.add(manager.putAsync(ORDERS, bytes("async-" + i),
                            QueueManager.PutOptions.defaults(), applies));
                }
                for (CompletableFuture<Long> future : accepted) {
                    future.get(10, TimeUnit.SECONDS);
                }
                assertTrue(blockingDone.await(10, TimeUnit.SECONDS));
                blocking.join();

                assertEquals(each * 2, manager.queueStats(ORDERS).orElseThrow().depth());
                Set<Long> ids = new HashSet<>();
                for (int i = 0; i < each * 2; i++) {
                    assertTrue(ids.add(manager.get(ORDERS).orElseThrow().id()));
                }
            } finally {
                applies.shutdownNow();
            }
        }
    }

    @Test
    @DisplayName("nothing waits for a force the operator did not ask for")
    void otherSyncPoliciesNeverRegisterAWaiter() throws Exception {
        // Under INTERVAL and NEVER a put has never forced, and the continuation must not invent a
        // wait the operator chose not to pay for.
        for (SyncPolicy policy : new SyncPolicy[] {SyncPolicy.INTERVAL, SyncPolicy.NEVER}) {
            Path dir = directory.resolve("policy-" + policy);
            WriteAheadLog.Config config = new WriteAheadLog.Config(policy, 64L * 1024 * 1024, 50);
            try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
                manager.defineQueue(QueueConfig.persistent(ORDERS));
                Gate gate = new Gate();

                CompletableFuture<Long> accepted = manager.putAsync(ORDERS, bytes("x"),
                        QueueManager.PutOptions.defaults(), gate);

                assertTrue(accepted.isDone(), policy + " does not force on the write path");
                assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
                assertEquals(0, gate.queued(), policy + " should need no apply thread");
            }
        }
    }

    private static void assertNull(Object value) {
        org.junit.jupiter.api.Assertions.assertNull(value);
    }

    private static <T> T assertInstanceOf(Class<T> type, Object value) {
        return org.junit.jupiter.api.Assertions.assertInstanceOf(type, value);
    }
}
