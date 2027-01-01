package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.MessageQueue;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One delivery ends once, however many times its end is asked for and from however many sides.
 *
 * <p>An end is logged, forced and only then applied, and a second one decided in between is a second
 * set of records. For most ends that is waste. For a move to the dead letter queue it was two puts of
 * one message on one queue, which nothing could apply: the operation failed as it happened, and then
 * the broker would not start. {@link Gate} holds the first end between the disk and memory, which is
 * where the second has to come.
 */
class ReturnedOnceTest {

    private static final String ORDERS = "ORDERS";
    private static final String DEAD = "ORDERS.DLQ";
    private static final String CHURN = "CHURN";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration PAST_THE_LEASE = Duration.ofSeconds(31);

    /** A message refused once is dead-lettered; one that is only abandoned never is. */
    private static final QueueConfig REFUSED_ONCE = new QueueConfig(ORDERS, true, 0, DEAD, LEASE);

    /** A message that is refused, or whose lease runs out, is dead-lettered at once. */
    private static final QueueConfig ONE_CHANCE = new QueueConfig(ORDERS, true, 0, 0, DEAD, LEASE);

    @TempDir
    Path tempDir;

    @TempDir
    Path followerDirectory;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);
    private final Gate gate = new Gate();

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static int depth(QueueManager manager, String queue) {
        return manager.queueStats(queue).map(QueueManager.QueueStats::depth).orElse(0);
    }

    /** Puts one message on a queue with these settings and takes it, as a consumer would. */
    private static long deliverOne(QueueManager manager, QueueConfig config) throws IOException {
        manager.defineQueue(config);
        manager.put(ORDERS, bytes("poison"));
        return manager.get(ORDERS).orElseThrow().id();
    }

    private static void assertOneDeadCopy(QueueManager manager) throws IOException {
        assertEquals(0, depth(manager, ORDERS));
        assertEquals(1, depth(manager, DEAD));
        assertEquals("poison", new String(manager.get(DEAD).orElseThrow().body(),
                StandardCharsets.UTF_8));
    }

    /** The same things, of what a broker that stopped where this one did would come back with. */
    private void assertOneDeadCopyAfterRestart() throws IOException {
        try (QueueManager again = open()) {
            assertOneDeadCopy(again);
        }
    }

    private void assertNothingLeftAfterRestart() throws IOException {
        try (QueueManager again = open()) {
            assertEquals(0, depth(again, ORDERS));
            assertEquals(0, depth(again, DEAD));
        }
    }

    // ------------------------------------------------------------------------------------------
    // Moved to the dead letter queue once
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("acknowledged twice in one transaction that is rolled back")
    void twiceInOneTransaction() throws IOException {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            long txn = manager.beginTransaction();
            assertTrue(manager.acknowledge(ORDERS, id, txn));
            long written = manager.nextSequence();
            assertTrue(manager.acknowledge(ORDERS, id, txn), "it is in the transaction, as asked");
            assertEquals(written, manager.nextSequence(), "and was already written there");
            manager.rollback(txn);
            assertEquals(0, manager.openTransactionCount());
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("acknowledged in two transactions that are both rolled back")
    void inTwoTransactions() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            long one = manager.beginTransaction();
            long two = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, one);
            manager.acknowledge(ORDERS, id, two);

            CompletableFuture<Void> first = manager.rollbackAsync(one, gate);
            CompletableFuture<Void> second = manager.rollbackAsync(two, gate);
            gate.runExactly(2);

            assertDoesNotThrow(first::join);
            assertDoesNotThrow(second::join);
            assertEquals(0, manager.openTransactionCount());
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("refused, and the lease runs out before that has taken effect")
    void refusedAsTheLeaseRunsOut() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, ONE_CHANCE);
            CompletableFuture<Void> refused =
                    manager.negativeAcknowledgeAsync(ORDERS, id, gate).durable();
            clock.advance(PAST_THE_LEASE);

            assertEquals(0, manager.runHousekeeping(), "it is going already");
            assertFalse(manager.negativeAcknowledge(ORDERS, id), "and cannot be refused again");
            assertFalse(manager.release(ORDERS, id), "or handed back");
            assertFalse(manager.acknowledge(ORDERS, id), "or acknowledged");
            gate.runExactly(1);

            assertDoesNotThrow(refused::join);
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("refused, and then acknowledged in a transaction before that has taken effect")
    void refusedAndThenPutInATransaction() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            long txn = manager.beginTransaction();
            assertFalse(manager.acknowledge(ORDERS, id, txn));
            manager.commit(txn);
            gate.runExactly(1);
            assertOneDeadCopy(manager);
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("given back to be tried again: the delivery that is over has no more say in it")
    void givenBackAndThenSettled() throws Exception {
        for (String how : List.of("rejected", "rolled back", "rolled back, and not persistent")) {
            boolean byRollback = !how.equals("rejected");
            QueueManager manager = QueueManager.open(tempDir.resolve(how),
                    WriteAheadLog.Config.durable(), clock);
            try {
                manager.defineQueue(new QueueConfig(ORDERS, !how.contains("not"), 5, null, LEASE));
                manager.defineQueue(QueueConfig.persistent(CHURN));
                manager.put(ORDERS, bytes("order"));
                QueueManager.Leased delivery =
                        manager.take(ORDERS, Selector.ALL).orElseThrow().leased();
                if (byRollback) {
                    long first = manager.beginTransaction();
                    assertTrue(manager.acknowledge(delivery, first));
                    manager.put(CHURN, bytes("shipment"),
                            QueueManager.PutOptions.defaults().inTransaction(first));
                    manager.rollbackAsync(first, gate);
                } else {
                    manager.negativeAcknowledgeAsync(delivery, gate);
                }

                // Not in a transaction, which it would be taken out of again; not again, which would
                // count one attempt twice; and not back as if it had not been tried.
                long txn = manager.beginTransaction();
                assertFalse(manager.acknowledge(delivery, txn));
                long end = manager.nextSequence();
                assertFalse(manager.negativeAcknowledge(delivery));
                assertFalse(manager.release(delivery));
                assertEquals(end, manager.nextSequence());
                gate.runExactly(1);

                Message again = manager.get(ORDERS).orElseThrow();
                assertEquals(1, again.redeliveryCount());
                manager.commit(txn);
                assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                        "with whoever has it now, whatever that transaction comes to");
            } finally {
                manager.stopAbruptly();
            }
        }
    }

    @Test
    @DisplayName("given back, and its lease runs out before that has taken effect: back all the same")
    void givenBackAsTheLeaseRunsOut() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, LEASE));
            manager.put(ORDERS, bytes("order"));
            manager.negativeAcknowledgeAsync(
                    manager.take(ORDERS, Selector.ALL).orElseThrow().leased(), gate);
            clock.advance(PAST_THE_LEASE);
            assertEquals(1, manager.runHousekeeping());
            assertEquals(1, depth(manager, ORDERS));
            gate.runExactly(1);
            assertEquals(1, depth(manager, ORDERS));
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("refused, and then held for a consumer or prepared before that has taken effect")
    void refusedAndThenHeldOrPrepared() throws Exception {
        Xid branch = new Xid(1, bytes("global"), bytes("branch"));
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, txn);
            manager.negativeAcknowledgeAsync(ORDERS, id, gate);

            assertFalse(manager.holdDelivery(ORDERS, id, LEASE), "there is nothing to keep");
            manager.prepare(txn, branch);
            assertFalse(manager.acknowledge(ORDERS, id));
            clock.advance(PAST_THE_LEASE);
            assertEquals(0, manager.runHousekeeping());
            manager.rollbackPrepared(branch);
            gate.runExactly(1);
            assertOneDeadCopy(manager);
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("held for a consumer, and the hold is given up before a refusal has taken effect")
    void aHeldDeliveryThatIsEnding() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            assertTrue(manager.holdDelivery(ORDERS, id, LEASE));
            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            assertTrue(manager.resumeDelivery(ORDERS, id).isEmpty(), "it is not there to resume");
            gate.runExactly(1);
            assertEquals(0, manager.heldDeliveryCount());
            assertOneDeadCopy(manager);
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("held for a consumer, and given back to be tried again: held until that has taken effect")
    void aHeldDeliveryThatIsGivenBack() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, new QueueConfig(ORDERS, true, 5, DEAD, LEASE));
            assertTrue(manager.holdDelivery(ORDERS, id, LEASE));
            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            assertEquals(1, manager.heldDeliveryCount(), "in flight, and still with nobody");
            gate.runExactly(1);
            assertEquals(0, manager.heldDeliveryCount());
            assertEquals(1, depth(manager, ORDERS));
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("prepared, and rolled back by its branch from two sides at once")
    void aBranchRolledBackTwiceAtOnce() throws Exception {
        // Straight at the queue, because the core's own rollback of a branch waits for the disk on
        // its caller's thread and leaves nowhere for the second to come in.
        MessageQueue queue = new MessageQueue(REFUSED_ONCE);
        Message message = new Message(7, ORDERS, (byte) 4, true, 0, Message.NEVER_EXPIRES, 0, 0,
                Map.of(), bytes("poison"));
        queue.enqueue(message);
        MessageQueue.Holder branch = MessageQueue.Holder.transaction(3);
        assertTrue(queue.reserve(7, 3));
        assertTrue(queue.heldBy(7, branch).isPresent());
        queue.markEnding(7);

        assertTrue(queue.heldBy(7, branch).isEmpty());
        assertTrue(queue.contains(7), "it has not gone yet");
        assertEquals(1, queue.inFlightCount());
        assertFalse(queue.reserve(7, 3));
        assertTrue(queue.takeBack(7, branch).isEmpty());
        assertTrue(queue.discard(7));
        assertFalse(queue.contains(7));

        // The name is free again afterwards, and a purge frees it too.
        queue.enqueue(message);
        assertTrue(queue.reserve(7, 3));
        assertTrue(queue.heldBy(7, branch).isPresent());
        queue.markEnding(7);
        queue.clear();
        queue.enqueue(message);
        queue.poll(0, 1_000, 1);
        assertTrue(queue.isLeasedUnder(7, 1));
        queue.markEnding(7);
        assertTrue(queue.lapsedLeaseIds(5_000).isEmpty());
        assertTrue(queue.discard(7));
        queue.enqueue(message);
        queue.poll(0, 1_000, 2);
        assertTrue(queue.isLeasedUnder(7, 2));
    }

    // ------------------------------------------------------------------------------------------
    // Acknowledged, and so not moved at all
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("acknowledged, and the lease runs out before that has taken effect")
    void acknowledgedAsTheLeaseRunsOut() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, ONE_CHANCE);
            manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, gate);
            clock.advance(PAST_THE_LEASE);

            assertEquals(0, manager.runHousekeeping());
            assertFalse(manager.negativeAcknowledge(ORDERS, id));
            assertTrue(manager.get(ORDERS).isEmpty(), "nobody else is given it");
            gate.runExactly(1);

            assertEquals(0, depth(manager, DEAD));
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        } finally {
            manager.stopAbruptly();
        }
        assertNothingLeftAfterRestart();
    }

    @Test
    @DisplayName("committed, and the lease runs out before that has taken effect")
    void committedAsTheLeaseRunsOut() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, ONE_CHANCE);
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, txn);
            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);
            clock.advance(PAST_THE_LEASE);

            assertEquals(0, manager.runHousekeeping());
            assertFalse(manager.negativeAcknowledge(ORDERS, id));
            gate.runExactly(1);

            assertDoesNotThrow(committed::join);
            assertEquals(0, depth(manager, DEAD));
        } finally {
            manager.stopAbruptly();
        }
        assertNothingLeftAfterRestart();
    }

    @Test
    @DisplayName("committed after the lease ran out: not offered again while that takes effect")
    void committedAfterTheLeaseRanOut() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, new QueueConfig(ORDERS, true, 5, DEAD, LEASE));
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, txn);
            clock.advance(PAST_THE_LEASE);
            assertEquals(1, manager.runHousekeeping(), "it is back on the queue");

            manager.commitAsync(txn, gate);
            assertTrue(manager.get(ORDERS).isEmpty(), "and is going from there");
            gate.runExactly(1);
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        } finally {
            manager.stopAbruptly();
        }
        assertNothingLeftAfterRestart();
    }

    @Test
    @DisplayName("acknowledged while it is on its way back: gone, not offered again")
    void acknowledgedOnItsWayBack() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, new QueueConfig(ORDERS, true, 5, DEAD, LEASE));
            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            CompletableFuture<Void> acknowledged = manager.acknowledgeAsync(
                    ORDERS, id, LogRecord.AUTOCOMMIT, gate).durable();
            gate.runNext();
            assertTrue(manager.get(ORDERS).isEmpty());
            gate.runNext();
            assertDoesNotThrow(acknowledged::join);
        } finally {
            manager.stopAbruptly();
        }
        assertNothingLeftAfterRestart();
    }

    // ------------------------------------------------------------------------------------------
    // A broker that stops leading in between
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a commit that is in the log takes effect though the broker has stopped leading")
    void aCommitOvertakenByAStepDown() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            manager.defineQueue(QueueConfig.persistent(CHURN));
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, txn);
            manager.put(CHURN, bytes("done"), QueueManager.PutOptions.defaults().inTransaction(txn));
            CompletableFuture<Void> committed = manager.commitAsync(txn, gate);
            manager.demote("another");
            gate.runExactly(1);

            assertDoesNotThrow(committed::join);
            assertEquals(0, manager.openTransactionCount());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, depth(manager, CHURN));
        } finally {
            manager.stopAbruptly();
        }
        try (QueueManager again = open()) {
            assertEquals(0, depth(again, ORDERS));
            assertEquals(1, depth(again, CHURN));
        }
    }

    @Test
    @DisplayName("a rollback that is in the log takes effect though the broker has stopped leading")
    void aRollbackOvertakenByAStepDown() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, txn);
            CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);
            assertThrows(IllegalArgumentException.class, () -> manager.commit(txn),
                    "it has its outcome");
            assertThrows(IllegalArgumentException.class, () -> manager.rollback(txn));
            manager.demote("another");
            gate.runExactly(1);

            assertDoesNotThrow(rolledBack::join);
            assertEquals(0, manager.openTransactionCount());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, depth(manager, DEAD));
        } finally {
            manager.stopAbruptly();
        }
        assertOneDeadCopyAfterRestart();
    }

    @Test
    @DisplayName("a purge or a delete that was waiting is refused if the broker stopped leading")
    void aWaitOvertakenByAStepDown() throws Exception {
        QueueManager manager = open();
        try {
            long id = deliverOne(manager, REFUSED_ONCE);
            manager.createSubscription(new Subscription("news", TopicFilter.parse("news"), "", true));
            manager.acknowledgeAsync(ORDERS, id, LogRecord.AUTOCOMMIT, gate);
            long end = manager.nextSequence();
            List<CompletableFuture<Object>> waiting = List.of(
                    waitingFor(() -> manager.purgeQueue(ORDERS)),
                    waitingFor(() -> manager.deleteQueue(ORDERS)),
                    waitingFor(() -> manager.deleteSubscription("news")),
                    waitingFor(manager::pruneLog));
            manager.demote("another");
            gate.runExactly(1);

            for (CompletableFuture<Object> refused : waiting) {
                CompletionException why = assertThrows(CompletionException.class, refused::join);
                assertInstanceOf(NotLeaderException.class, why.getCause());
            }
            assertEquals(end, manager.nextSequence(), "a follower writes nothing of its own");
        } finally {
            manager.stopAbruptly();
        }
    }

    /** Starts something on a thread of its own and returns once that thread is waiting. */
    private static CompletableFuture<Object> waitingFor(Callable<Object> operation)
            throws InterruptedException {
        CompletableFuture<Object> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                done.complete(operation.call());
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        });
        thread.setDaemon(true);
        thread.start();
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (thread.getState() != Thread.State.WAITING && !done.isDone()) {
            assertTrue(System.nanoTime() < deadline, "it neither waited nor finished");
            Thread.sleep(1);
        }
        assertFalse(done.isDone(), "it did not wait for the write that is still to be applied");
        return done;
    }

    // ------------------------------------------------------------------------------------------
    // One that cannot be moved
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a message whose body cannot be read stays where it is, and holds up no other")
    void aBodyThatCannotBeRead() throws IOException {
        QueueManager before = open();
        before.defineQueue(ONE_CHANCE);
        before.defineQueue(new QueueConfig(CHURN, true, 0, 0, DEAD, LEASE));
        before.put(ORDERS, bytes("poison"));
        before.put(CHURN, bytes("unreadable"));
        before.stopAbruptly();

        // Without a cache, so that the move has to read the log.
        QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.LEADER, 0);
        try {
            manager.get(ORDERS).orElseThrow();
            long unreadable = manager.get(CHURN).orElseThrow().id();
            clock.advance(PAST_THE_LEASE);
            overwrite("unreadable", "unreadablE");
            assertEquals(2, manager.runHousekeeping());
            assertEquals(1, depth(manager, DEAD));
            assertEquals(1, depth(manager, CHURN));

            // And it can be moved once it can be read.
            overwrite("unreadablE", "unreadable");
            assertEquals(unreadable, manager.get(CHURN).orElseThrow().id());
            assertTrue(manager.negativeAcknowledge(CHURN, unreadable));
            assertEquals(2, depth(manager, DEAD));
            assertEquals(0, depth(manager, CHURN));
        } finally {
            manager.stopAbruptly();
        }
        try (QueueManager again = open()) {
            assertEquals(2, depth(again, DEAD));
        }
    }

    @Test
    @DisplayName("nor is it lost by a requeue, which leaves it and takes the others")
    void aBodyThatCannotBeReadIsNotRequeued() throws IOException {
        QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.LEADER, 0);
        try {
            manager.defineQueue(ONE_CHANCE);
            for (String body : List.of("unreadable", "readable")) {
                manager.put(ORDERS, bytes(body));
                assertTrue(manager.negativeAcknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id()));
            }
            // Twice, because the record it was moved from is still in the log as well.
            overwrite("unreadable", "unreadablE");
            overwrite("unreadable", "unreadablE");
            assertEquals(new QueueManager.Requeued(1, 1, 0, 0, 0, 0, 0, 1, ""),
                    manager.requeue(DEAD, null, 10, "", origin -> true));
            assertEquals(1, depth(manager, DEAD));

            overwrite("unreadablE", "unreadable");
            overwrite("unreadablE", "unreadable");
            assertEquals(new QueueManager.Requeued(1, 0, 0, 0, 0, 0, 0, 0, ""),
                    manager.requeue(DEAD, null, 10, "", origin -> true));
            assertEquals(2, depth(manager, ORDERS));
        } finally {
            manager.stopAbruptly();
        }
    }

    /** Changes some bytes of the log where they lie, under a broker that has it open. */
    private void overwrite(String from, String to) throws IOException {
        try (var segments = Files.newDirectoryStream(tempDir.resolve("wal"), "*.seg")) {
            for (Path segment : segments) {
                String content = Files.readString(segment, StandardCharsets.ISO_8859_1);
                int at = content.indexOf(from);
                if (at >= 0) {
                    try (FileChannel channel =
                                 FileChannel.open(segment, StandardOpenOption.WRITE)) {
                        channel.write(ByteBuffer.wrap(bytes(to)), at);
                    }
                    return;
                }
            }
        }
        throw new AssertionError(from + " is not in the log");
    }

    // ------------------------------------------------------------------------------------------
    // What a late acknowledgement may not take with it
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a late commit leaves a dead-lettered message its place in the log")
    void aLateCommitDoesNotUnpinTheDeadLetter() throws IOException {
        WriteAheadLog.Config smallSegments = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0);
        QueueManager manager = QueueManager.open(tempDir, smallSegments, clock);
        try {
            // Traffic before it, for the prune to have something it may remove.
            manager.defineQueue(QueueConfig.persistent(CHURN));
            churn(manager);
            long id = deliverOne(manager, ONE_CHANCE);
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, id, txn);
            clock.advance(PAST_THE_LEASE);
            assertEquals(1, manager.runHousekeeping(), "the lease ran out, and it was moved");
            manager.commit(txn);
            churn(manager);
            assertTrue(manager.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");
        } finally {
            manager.stopAbruptly();
        }
        // Again after a restart, which reads the same acknowledgement after the same move.
        try (QueueManager again = QueueManager.open(tempDir, smallSegments, clock)) {
            churn(again);
            again.pruneLog();
        }
        try (QueueManager last = QueueManager.open(tempDir, smallSegments, clock)) {
            assertOneDeadCopy(last);
        }
    }

    @Test
    @DisplayName("a prune waits for a message on its way to the dead letter queue")
    void aPruneWaitsForAMove() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(new QueueConfig(DEAD, true, 5, null, LEASE));
            long id = deliverOne(manager, new QueueConfig(ORDERS, false, 0, DEAD, LEASE));
            manager.negativeAcknowledgeAsync(ORDERS, id, gate);
            CompletableFuture<Object> prune = waitingFor(manager::pruneLog);
            gate.runExactly(1);
            prune.join();
        } finally {
            manager.stopAbruptly();
        }
        try (QueueManager again = open()) {
            assertEquals("poison", new String(again.get(DEAD).orElseThrow().body(),
                    StandardCharsets.UTF_8));
        }
    }

    private static void churn(QueueManager manager) throws IOException {
        for (int i = 0; i < 50; i++) {
            manager.put(CHURN, bytes("noise-" + i));
            Message noise = manager.get(CHURN).orElseThrow();
            manager.acknowledge(CHURN, noise.id());
        }
    }

    // ------------------------------------------------------------------------------------------
    // A log that already says it twice
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a log in which an earlier release moved a message twice opens, and is replicated")
    void aLogThatSaysItTwice() throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> {
            });
            log.append(new LogRecord.QueueDefine(ORDERS, 0, 100, DEAD, 30_000));
            log.append(new LogRecord.QueueDefine(DEAD, 5, 100, "", 30_000));
            log.append(put(LogRecord.AUTOCOMMIT, ORDERS, Map.of()));
            for (long moveTxn = 10; moveTxn <= 11; moveTxn++) {
                log.append(new LogRecord.Ack(moveTxn, ORDERS, 7));
                log.append(put(moveTxn, DEAD, MOVED));
                log.append(new LogRecord.TxnCommit(moveTxn));
            }
            log.sync();
        }
        try (QueueManager leader =
                     QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
             QueueManager follower = QueueManager.open(followerDirectory,
                     WriteAheadLog.Config.durable(), clock, ReplicationRole.FOLLOWER)) {
            leader.beginEpoch("leader-1");
            follower.applyReplicated(leader.epoch(), 0,
                    leader.readReplicationRecords(0, 100, 1 << 20));
            assertEquals(leader.nextSequence(), follower.nextSequence());
            assertEquals(1, depth(follower, DEAD));

            assertOneDeadCopy(leader);
            assertTrue(leader.acknowledge(DEAD, 7));
        }
        assertNothingLeftAfterRestart();
    }

    @Test
    @DisplayName("two different messages of one id are not taken for one that was moved twice")
    void twoMessagesOfOneIdAreNotOne() throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> {
            });
            log.append(put(LogRecord.AUTOCOMMIT, DEAD, Map.of()));
            log.append(put(LogRecord.AUTOCOMMIT, DEAD, MOVED));
            log.sync();
        }
        // Dropping one would be losing a message without a word.
        assertThrows(IllegalStateException.class, this::open);
    }

    @Test
    @DisplayName("nor are two moves of two messages that share an id")
    void twoMovesOfTwoMessagesAreNotOne() throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> {
            });
            LogRecord.Put moved = put(LogRecord.AUTOCOMMIT, DEAD, MOVED);
            log.append(moved);
            // A message keeps the time it arrived when it is moved, so this is another.
            log.append(new LogRecord.Put(moved.txnId(), moved.messageId(), moved.queue(),
                    moved.priority(), moved.enqueueTime() + 1, moved.expiryTime(),
                    moved.redeliveryCount(), moved.properties(), moved.body()));
            log.sync();
        }
        assertThrows(IllegalStateException.class, this::open);
    }

    /** What a message is marked with when it is moved. */
    private static final Map<String, PropertyValue> MOVED =
            Map.of("RELAYMQ_SourceQueue", PropertyValue.of(ORDERS));

    private static LogRecord.Put put(long txnId, String queue,
                                     Map<String, PropertyValue> properties) {
        return new LogRecord.Put(txnId, 7, queue, (byte) 4, 1_700_000_000_000L,
                Message.NEVER_EXPIRES, 1, properties, bytes("poison"));
    }
}
