package com.relaymq.core;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.DeliveryKey;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A limit on how many messages one queue may hold.
 *
 * <p>Two things are being protected, and they pull against each other. The limit has to hold: a
 * producer that outruns its consumers must be told so before the disk or the heap tells everybody.
 * And the limit must never cost a message the broker already has: a redelivery, a dead-lettering, a
 * commit, a record replayed from the log -- none of those is a producer asking, and refusing any of
 * them would be losing a message to protect a number. Most of what is here is one side or the other
 * of that line.
 */
@Timeout(30)
class QueueDepthLimitTest {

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

    private static ResourceLimitException assertFull(QueueManager manager, String queue) {
        ResourceLimitException refusal = assertThrows(ResourceLimitException.class,
                () -> manager.put(queue, bytes("one too many")));
        assertEquals(ResourceLimitException.Limit.QUEUE_DEPTH, refusal.limit());
        return refusal;
    }

    @Test
    @DisplayName("a full queue refuses the next put, and says which queue, how full and what to do")
    void aFullQueueRefusesAndSaysWhy() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent("PAYMENTS"));
            manager.limitQueueDepth(3);

            for (int i = 0; i < 3; i++) {
                manager.put(ORDERS, bytes("m" + i));
            }
            ResourceLimitException refusal = assertFull(manager, ORDERS);

            assertTrue(refusal.getMessage().contains("queue ORDERS is full"), refusal.getMessage());
            assertTrue(refusal.getMessage().contains("holds 3"), refusal.getMessage());
            assertTrue(refusal.getMessage().contains("allows 3"), refusal.getMessage());
            assertTrue(refusal.getMessage().contains("consumer"), refusal.getMessage());

            assertEquals(3, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "a refused put must leave nothing behind");
            assertEquals(1, manager.limitStats().refusedQueueFull());
            assertEquals(3, manager.limitStats().maxQueueDepth());

            // The limit is per queue. One producer being ahead of its consumers is that producer's
            // problem, and the queue beside it is not part of it.
            manager.put("PAYMENTS", bytes("unaffected"));
        }
    }

    @Test
    @DisplayName("the last place on a queue can be taken: the limit is the number held, not one fewer")
    void theLimitItselfIsReachable() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(1);

            manager.put(ORDERS, bytes("the only one"));
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("acknowledging a message makes room for another")
    void consumingMakesRoom() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(2);
            manager.put(ORDERS, bytes("a"));
            manager.put(ORDERS, bytes("b"));
            assertFull(manager, ORDERS);

            Message taken = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.acknowledge(ORDERS, taken.id()));

            manager.put(ORDERS, bytes("c"));
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("a message a consumer is holding still counts, because it comes back if the consumer fails")
    void aMessageInFlightStillCounts() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(2);
            manager.put(ORDERS, bytes("a"));
            manager.put(ORDERS, bytes("b"));

            // Delivered and not acknowledged. The ready depth is now 1, which is what a limit that
            // counted only ready messages would see -- and a queue whose consumers are slow rather
            // than absent is the queue a limit is for.
            manager.get(ORDERS).orElseThrow();
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());

            ResourceLimitException refusal = assertFull(manager, ORDERS);
            assertTrue(refusal.getMessage().contains("holds 2"), refusal.getMessage());
        }
    }

    @Test
    @DisplayName("a message a prepared transaction has promised away still counts until it is resolved")
    void aMessageInDoubtStillCounts() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(1);
            long id = manager.put(ORDERS, bytes("consumed in a branch"));
            manager.get(ORDERS).orElseThrow();
            long txn = manager.beginTransaction();
            assertTrue(manager.acknowledge(ORDERS, id, txn));
            com.relaymq.api.txn.Xid branch = new com.relaymq.api.txn.Xid(
                    1, bytes("global-transaction"), bytes("branch"));

            // Prepared: the message is neither ready nor in flight, it is held with no deadline
            // until somebody says which way the branch went. A rollback puts it straight back, so
            // its place cannot be given away in the meantime -- and an in-doubt branch can stay
            // that way for as long as a transaction manager stays down. A mutation run found this
            // uncounted case had no test.
            manager.prepare(txn, branch);
            QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
            assertEquals(0, stats.depth());
            assertEquals(1, stats.inDoubt());
            assertFull(manager, ORDERS);

            // Committed, the message is gone and so is its claim on the queue.
            manager.commitPrepared(branch);
            manager.put(ORDERS, bytes("room again"));
        }
    }

    @Test
    @DisplayName("a put whose record is still being forced counts against the limit")
    void aPutStillAtTheDiskCounts() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(1);
            Gate gate = new Gate();

            // Logged, not yet applied: the message is on none of the queue's collections. Under
            // group commit every producer waiting on the same flush is in this state at once, so a
            // limit that did not count them would admit all of them.
            CompletableFuture<Long> first = manager.putAsync(ORDERS, bytes("at the disk"),
                    QueueManager.PutOptions.defaults(), gate);
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());

            // Asked while the first is held, judged once it has been let through. Asserting here
            // would, on failure, leave an apply stranded in the gate, and a manager with a record
            // written and unapplied cannot close: the test would hang where it should fail. A
            // mutation run found that -- the off-by-one this test exists to catch stopped the
            // suite for ten minutes instead of failing it.
            boolean refused = false;
            try {
                manager.putAsync(ORDERS, bytes("behind it"), QueueManager.PutOptions.defaults(),
                        Runnable::run);
            } catch (ResourceLimitException e) {
                refused = true;
            }

            gate.runNext();
            long id = first.get(5, TimeUnit.SECONDS);
            assertTrue(refused, "a put behind one still being forced was let past the limit");

            // Applied now, so it counts as an ordinary message -- once, not twice.
            assertFull(manager, ORDERS);
            manager.get(ORDERS).orElseThrow();
            assertTrue(manager.acknowledge(ORDERS, id));
            manager.put(ORDERS, bytes("room again"));
        }
    }

    @Test
    @DisplayName("a put that could not be confirmed gives its place back")
    void aFailedPutDoesNotLeaveTheQueueShort() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(1);

            // An apply pool that has been shut down: the record is written, the apply is refused,
            // and the put is undone in memory. Its place on the queue has to be undone with it, or
            // every such failure leaves the queue one short of its limit for good.
            Executor stopped = task -> {
                throw new RejectedExecutionException("this pool has been shut down");
            };
            CompletableFuture<Long> failed = manager.putAsync(ORDERS, bytes("never applied"),
                    QueueManager.PutOptions.defaults(), stopped);
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> failed.get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof IOException, String.valueOf(failure.getCause()));

            manager.put(ORDERS, bytes("the place it gave back"));
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("one transaction cannot walk a queue past its limit a message at a time")
    void aTransactionCountsItsOwnPuts() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(3);
            manager.put(ORDERS, bytes("already there"));

            long txn = manager.beginTransaction();
            QueueManager.PutOptions inTxn = QueueManager.PutOptions.defaults().inTransaction(txn);
            manager.put(ORDERS, bytes("t1"), inTxn);
            manager.put(ORDERS, bytes("t2"), inTxn);

            // Nothing of the transaction's is on the queue yet -- its depth is still 1 -- and the
            // third put is refused all the same, because a commit is never refused and this is the
            // last moment at which the answer can still be no.
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            ResourceLimitException refusal = assertThrows(ResourceLimitException.class,
                    () -> manager.put(ORDERS, bytes("t3"), inTxn));
            assertEquals(ResourceLimitException.Limit.QUEUE_DEPTH, refusal.limit());
            assertTrue(refusal.getMessage().contains("holds 3"), refusal.getMessage());

            // The refusal did not break the transaction: what it had already put still commits.
            manager.commit(txn);
            assertEquals(3, manager.queueStats(ORDERS).orElseThrow().depth());
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("a rolled-back transaction leaves the room it was holding")
    void aRollbackHoldsNoPlace() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(2);

            long txn = manager.beginTransaction();
            QueueManager.PutOptions inTxn = QueueManager.PutOptions.defaults().inTransaction(txn);
            manager.put(ORDERS, bytes("t1"), inTxn);
            manager.put(ORDERS, bytes("t2"), inTxn);
            manager.rollback(txn);

            manager.put(ORDERS, bytes("a"));
            manager.put(ORDERS, bytes("b"));
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("a transaction's puts to one queue do not count against another")
    void aTransactionIsCountedPerQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent("PAYMENTS"));
            manager.limitQueueDepth(2);

            long txn = manager.beginTransaction();
            QueueManager.PutOptions inTxn = QueueManager.PutOptions.defaults().inTransaction(txn);
            manager.put(ORDERS, bytes("o1"), inTxn);
            manager.put(ORDERS, bytes("o2"), inTxn);
            manager.put("PAYMENTS", bytes("p1"), inTxn);
            manager.put("PAYMENTS", bytes("p2"), inTxn);
            assertThrows(ResourceLimitException.class,
                    () -> manager.put("PAYMENTS", bytes("p3"), inTxn));
            manager.commit(txn);

            assertEquals(2, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(2, manager.queueStats("PAYMENTS").orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a commit is never refused, even when two transactions between them overfill a queue")
    void aCommitIsNeverRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(2);

            // Each transaction is within the limit by everything it can see. They cannot see each
            // other, and the alternative to letting both commit is a commit that fails for a reason
            // its client could not have known when it put the messages. Written down as a limit
            // that is known and stated, rather than discovered.
            long one = manager.beginTransaction();
            long two = manager.beginTransaction();
            for (long txn : new long[] {one, two}) {
                QueueManager.PutOptions inTxn = QueueManager.PutOptions.defaults().inTransaction(txn);
                manager.put(ORDERS, bytes("x"), inTxn);
                manager.put(ORDERS, bytes("y"), inTxn);
            }
            manager.commit(one);
            manager.commit(two);

            assertEquals(4, manager.queueStats(ORDERS).orElseThrow().depth());
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("a sender asking again about a delivery already stored is answered, however full the queue")
    void aResendIsAnsweredOnAFullQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.limitQueueDepth(1);
            DeliveryKey key = new DeliveryKey("sender-1", "link-1", new byte[] {7});
            QueueManager.PutOptions claimed = QueueManager.PutOptions.defaults().forDelivery(key);

            long stored = manager.put(ORDERS, bytes("once"), claimed);
            assertFull(manager, ORDERS);

            // The sender never heard the first answer. Telling it "the queue is full" now would
            // leave it unable to tell a stored message from a lost one, which is the one question
            // a delivery key exists to answer.
            assertEquals(stored, manager.put(ORDERS, bytes("once"), claimed));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.limitStats().refusedQueueFull(),
                    "and the resend is not counted as a refusal");
        }
    }

    @Test
    @DisplayName("a poison message is dead-lettered onto a full dead letter queue")
    void deadLetteringIsNotRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(DLQ));
            manager.defineQueue(new QueueConfig(ORDERS, true, 0, DLQ, Duration.ofSeconds(30)));
            manager.limitQueueDepth(1);
            manager.put(DLQ, bytes("already here"));
            assertFull(manager, DLQ);

            long poison = manager.put(ORDERS, bytes("poison"));
            manager.get(ORDERS).orElseThrow();
            manager.negativeAcknowledge(ORDERS, poison);

            // Refusing this would be dropping the message: it is off its own queue and has nowhere
            // else to be. A dead letter queue over its limit is a thing for an operator to look at;
            // a poison message that vanished is not something anybody can look at.
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(2, manager.queueStats(DLQ).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a message handed back goes on its queue again whatever the limit has become")
    void aRedeliveryIsNotRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("a"));
            manager.put(ORDERS, bytes("b"));
            Message taken = manager.get(ORDERS).orElseThrow();

            // A limit set below what the queue already holds: nothing is thrown away to meet it.
            manager.limitQueueDepth(1);
            manager.negativeAcknowledge(ORDERS, taken.id());

            assertEquals(2, manager.queueStats(ORDERS).orElseThrow().depth());
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("a publication is delivered to a subscription however deep that subscription is")
    void aPublicationIsNotRefusedForDepth() throws IOException {
        try (QueueManager manager = open()) {
            manager.createSubscription(
                    new Subscription("audit", TopicFilter.parse("orders/#"), "", true));
            manager.limitQueueDepth(1);

            // One subscriber that has stopped reading must not silence the topic for the others,
            // and it must not quietly stop being a durable subscription either. So depth does not
            // apply to a publication at all; the disk is what bounds it.
            for (int i = 0; i < 3; i++) {
                assertEquals(1, manager.publish("orders/created", bytes("p" + i)).messageIds().size());
            }
            assertEquals(3, manager.queueStats(Subscription.queueNameOf("audit"))
                    .orElseThrow().depth());
            assertEquals(0, manager.limitStats().refusedQueueFull());
        }
    }

    @Test
    @DisplayName("a non-persistent queue is limited too, since it is the heap that it fills")
    void aNonPersistentQueueIsLimited() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.nonPersistent(ORDERS));
            manager.limitQueueDepth(2);
            manager.put(ORDERS, bytes("a"));
            manager.put(ORDERS, bytes("b"));
            assertFull(manager, ORDERS);
        }
    }

    @Test
    @DisplayName("a restart recovers everything in the log, limit or no limit, and then enforces it")
    void recoveryIsNotAskedAboutTheLimit() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 5; i++) {
                manager.put(ORDERS, bytes("m" + i));
            }
        }

        try (QueueManager reopened = open()) {
            // The limit is how the broker is being run, not something in the log: these five
            // records were accepted once and are not asked again.
            reopened.limitQueueDepth(2);
            assertEquals(5, reopened.queueStats(ORDERS).orElseThrow().depth());
            assertFull(reopened, ORDERS);

            // It takes nothing more until it has drained below the limit, not merely below what
            // it held.
            for (int i = 0; i < 3; i++) {
                Message taken = reopened.get(ORDERS).orElseThrow();
                reopened.acknowledge(ORDERS, taken.id());
                assertFull(reopened, ORDERS);
            }
            Message taken = reopened.get(ORDERS).orElseThrow();
            reopened.acknowledge(ORDERS, taken.id());
            reopened.put(ORDERS, bytes("room at last"));
        }
    }

    @Test
    @DisplayName("no limit is the default, zero puts it back, and a negative one is a mistake")
    void theLimitCanBeAbsent() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.nonPersistent(ORDERS));
            assertEquals(QueueManager.UNLIMITED_QUEUE_DEPTH, manager.limitStats().maxQueueDepth());

            manager.limitQueueDepth(1);
            manager.put(ORDERS, bytes("a"));
            assertFull(manager, ORDERS);

            manager.limitQueueDepth(QueueManager.UNLIMITED_QUEUE_DEPTH);
            for (int i = 0; i < 50; i++) {
                manager.put(ORDERS, bytes("m" + i));
            }

            assertThrows(IllegalArgumentException.class, () -> manager.limitQueueDepth(-1));
        }
    }
}
