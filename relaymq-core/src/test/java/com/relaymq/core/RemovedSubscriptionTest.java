package com.relaymq.core;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a removed subscription takes with it, where that is not all on its queue or not all in the log.
 *
 * <p>A queue cannot be deleted while a transaction that has used it is unresolved. A subscription can,
 * because its subscriber may be finished with it at any time, so a commit may come to a queue that is no more. And a log
 * that has been pruned may hold the record that removed a subscription without the one that made it.
 * Either way the broker that is running and the broker that has just started have to agree, and
 * neither may make the queue again.
 */
class RemovedSubscriptionTest {

    private static final String ORDERS = "ORDERS";
    private static final Subscription NEWS =
            new Subscription("news", TopicFilter.parse("prices"), "", true);
    private static final Subscription ARCHIVE =
            new Subscription("archive", TopicFilter.parse("prices"), "", true);
    private static final Xid BRANCH = new Xid(1, new byte[] {1}, new byte[] {1});

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        // Segments of a few records, so that pruning has something to take.
        return QueueManager.open(tempDir,
                new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0), clock);
    }

    private QueueManager afterAKill(QueueManager manager) throws IOException {
        manager.stopAbruptly();
        return open();
    }

    private static void publish(QueueManager manager, long txn) throws IOException {
        manager.publish("prices", new byte[64], PutOptions.defaults().inTransaction(txn));
    }

    private static int depth(QueueManager manager, Subscription subscription) {
        return manager.queueStats(subscription.queueName()).orElseThrow().depth();
    }

    /** Nothing in the log is held for a message nobody will ever have. */
    private static void assertNothingPinned(QueueManager manager) throws IOException {
        long end = manager.logStats().nextSequence();
        assertEquals(end, manager.pruneLog().horizonSequence());
    }

    @Test
    @DisplayName("publications in an open transaction go with the subscription they were for")
    void committedAfterwards() throws IOException {
        QueueManager manager = open();
        manager.createSubscription(NEWS);
        long txn = manager.beginTransaction();
        publish(manager, txn);
        manager.put(NEWS.queueName(), new byte[] {1}, PutOptions.defaults().inTransaction(txn));
        manager.deleteSubscription("news");
        manager.commit(txn);
        assertTrue(manager.queueStats(NEWS.queueName()).isEmpty());

        manager = afterAKill(manager);
        assertTrue(manager.queueStats(NEWS.queueName()).isEmpty(),
                "a restart makes no queue for what was thrown away");
        assertNothingPinned(manager);
        manager.close();
    }

    @Test
    @DisplayName("and are not given to another subscription that has its name by then")
    void madeAgainBeforeTheCommit() throws IOException {
        QueueManager manager = open();
        manager.createSubscription(NEWS);
        manager.createSubscription(ARCHIVE);
        long txn = manager.beginTransaction();
        publish(manager, txn);
        manager.deleteSubscription("news");
        manager.createSubscription(NEWS);
        publish(manager, txn);
        manager.commit(txn);
        assertEquals(1, depth(manager, NEWS), "only what was published since");
        assertEquals(2, depth(manager, ARCHIVE), "which has nothing to do with it");

        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(1, depth(reopened, NEWS));
            assertEquals(2, depth(reopened, ARCHIVE));
        }
    }

    @Test
    @DisplayName("the same goes for a branch in doubt, whichever side of a restart it was")
    void inDoubt() throws IOException {
        QueueManager manager = open();
        manager.createSubscription(NEWS);
        manager.createSubscription(ARCHIVE);
        long txn = manager.beginTransaction();
        publish(manager, txn);
        manager.prepare(txn, BRANCH);
        manager.deleteSubscription("news");

        manager = afterAKill(manager);
        assertTrue(manager.queueStats(NEWS.queueName()).isEmpty());
        manager.deleteSubscription("archive");
        manager.commitPrepared(BRANCH);
        assertTrue(manager.queueStats(ARCHIVE.queueName()).isEmpty());
        assertNothingPinned(manager);

        try (QueueManager reopened = afterAKill(manager)) {
            assertTrue(reopened.queueStats(NEWS.queueName()).isEmpty());
            assertTrue(reopened.queueStats(ARCHIVE.queueName()).isEmpty());
        }
    }

    @Test
    @DisplayName("a branch with nothing left in it is still in doubt after a prune and a restart")
    void inDoubtWithNothingLeft() throws IOException {
        QueueManager manager = open();
        manager.createSubscription(NEWS);
        long txn = manager.beginTransaction();
        publish(manager, txn);
        manager.prepare(txn, BRANCH);
        manager.deleteSubscription("news");

        manager = afterAKill(manager);
        manager.pruneLog();
        manager = afterAKill(manager);
        assertEquals(List.of(BRANCH), manager.preparedTransactions());
        manager.commitPrepared(BRANCH);
        assertNothingPinned(manager);
        manager.close();
    }

    @Test
    @DisplayName("a subscription stays removed when the record that made it has been pruned away")
    void withoutTheRecordThatMadeIt() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.createSubscription(NEWS);
        for (int i = 0; i < 20; i++) {
            manager.acknowledge(ORDERS, takeOf(manager, manager.put(ORDERS, new byte[64])));
        }
        manager.put(ORDERS, new byte[64]); // Stays, and with it every record from here on.
        manager.publish("prices", new byte[64]);
        manager.deleteSubscription("news");
        assertTrue(manager.pruneLog().segmentsRemoved() > 0);

        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(1, reopened.queueStats(ORDERS).orElseThrow().depth());
            assertTrue(reopened.queueStats(NEWS.queueName()).isEmpty(),
                    "its queue was made again for the publication, and has to go again");
        }
    }

    @Test
    @DisplayName("two who remove it at the same time remove it once")
    void removedByTwo() throws Exception {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.createSubscription(NEWS);
        // Each waits for this to be on its queue before it removes anything.
        Gate gate = new Gate();
        CompletableFuture<Long> put = manager.putAsync(ORDERS, new byte[] {1},
                PutOptions.defaults(), gate);
        gate.awaitQueued(1);
        List<Thread> threads = new ArrayList<>();
        List<CompletableFuture<Boolean>> removed = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            CompletableFuture<Boolean> answer = new CompletableFuture<>();
            removed.add(answer);
            threads.add(Thread.ofPlatform().daemon().start(() -> {
                try {
                    answer.complete(manager.deleteSubscription("news"));
                } catch (Throwable e) {
                    answer.completeExceptionally(e);
                }
            }));
        }
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (!threads.stream().allMatch(thread -> thread.getState() == Thread.State.WAITING)) {
            assertTrue(System.nanoTime() < deadline, "both should be waiting");
            Thread.onSpinWait();
        }
        gate.runNext();
        put.get(10, TimeUnit.SECONDS);
        assertNotEquals(removed.get(0).get(10, TimeUnit.SECONDS),
                removed.get(1).get(10, TimeUnit.SECONDS));
        manager.close();
    }

    private static long takeOf(QueueManager manager, long id) throws IOException {
        assertEquals(id, manager.get(ORDERS).orElseThrow().id());
        return id;
    }
}
