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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Purging and deleting queues: the two operations that throw messages away on purpose.
 *
 * <p>Both are logged, so both have to survive a kill in the same way an acknowledgement does. A
 * purge that is not durable is worse than no purge at all — the operator sees an empty queue, the
 * broker restarts, and the flood they were clearing comes back.
 */
class QueueAdministrationTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("purging empties a queue and says how much went")
    void purgeEmptiesTheQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 5; i++) {
                manager.put(ORDERS, bytes("message-" + i));
            }

            assertEquals(5, manager.purgeQueue(ORDERS));

            QueueStatsAssert.depthIsZero(manager, ORDERS);
            assertTrue(manager.get(ORDERS).isEmpty());
        }
    }

    @Test
    @DisplayName("a purge is still a purge after a kill")
    void purgeSurvivesACrash() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < 5; i++) {
            manager.put(ORDERS, bytes("message-" + i));
        }
        manager.purgeQueue(ORDERS);
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertTrue(reopened.get(ORDERS).isEmpty(), "purged messages came back after a restart");
            QueueStatsAssert.depthIsZero(reopened, ORDERS);
        }
    }

    @Test
    @DisplayName("a purge takes the in-flight messages too")
    void purgeTakesLeasedMessages() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("leased"));
            Message leased = manager.get(ORDERS).orElseThrow();

            assertEquals(1, manager.purgeQueue(ORDERS));

            // The consumer still holding it is told the same thing it is told about a lapsed lease.
            assertFalse(manager.acknowledge(ORDERS, leased.id()));
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("messages put after a purge are not swept up by it")
    void purgeDoesNotReachForwards() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("before"));
        manager.purgeQueue(ORDERS);
        manager.put(ORDERS, bytes("after"));
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            Message recovered = reopened.get(ORDERS).orElseThrow();
            assertEquals("after", new String(recovered.body(), StandardCharsets.UTF_8));
            assertTrue(reopened.get(ORDERS).isEmpty());
        }
    }

    @Test
    @DisplayName("the queue survives its own purge, settings and all")
    void purgeKeepsTheQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 2, "ORDERS.POISON",
                    QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
            manager.put(ORDERS, bytes("gone"));
            manager.purgeQueue(ORDERS);

            assertTrue(manager.queueNames().contains(ORDERS));
            // Still usable, not merely present.
            manager.put(ORDERS, bytes("fresh"));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("purging a queue that is not there is refused rather than ignored")
    void purgingAnUnknownQueueIsRefused() throws IOException {
        try (QueueManager manager = open()) {
            IllegalArgumentException refused =
                    assertThrows(IllegalArgumentException.class, () -> manager.purgeQueue("NOPE"));
            assertTrue(refused.getMessage().contains("NOPE"));
        }
    }

    @Test
    @DisplayName("deleting takes the queue and its messages")
    void deleteRemovesTheQueue() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("doomed"));

        assertEquals(1, manager.deleteQueue(ORDERS));
        assertFalse(manager.queueNames().contains(ORDERS));
        assertTrue(manager.queueStats(ORDERS).isEmpty());
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertFalse(reopened.queueNames().contains(ORDERS),
                    "a deleted queue came back after a restart");
        }
    }

    @Test
    @DisplayName("a deleted name can be used again, with new settings")
    void aDeletedNameIsFree() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(new QueueConfig(ORDERS, true, 9, "FIRST.POISON",
                QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
        manager.deleteQueue(ORDERS);
        manager.defineQueue(new QueueConfig(ORDERS, true, 1, "SECOND.POISON",
                QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
        manager.put(ORDERS, bytes("poison"));
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            // Two failed attempts with maxRedelivery=1, and it must reach the *second* definition's
            // dead letter queue: replay has to honour the later define, not the one that was deleted.
            for (int attempt = 0; attempt < 2; attempt++) {
                Message delivered = reopened.get(ORDERS).orElseThrow();
                assertTrue(reopened.negativeAcknowledge(ORDERS, delivered.id()));
            }
            assertEquals(1, reopened.queueStats("SECOND.POISON").orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a queue is not deleted out from under an open transaction")
    void deleteIsRefusedWhileTransactionsAreOpen() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("staged"),
                    QueueManager.PutOptions.defaults().inTransaction(txn));

            IllegalStateException refused =
                    assertThrows(IllegalStateException.class, () -> manager.deleteQueue(ORDERS));
            assertTrue(refused.getMessage().contains("transaction"),
                    "the refusal should say why: " + refused.getMessage());

            // And once the transaction resolves, the delete goes through.
            manager.rollback(txn);
            assertEquals(0, manager.deleteQueue(ORDERS));
        }
    }

    @Test
    @DisplayName("nor under an acknowledgement from it, and nothing is said of anybody else's work")
    void deleteWaitsForAcknowledgements() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("taken"));
            manager.beginTransaction();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);

            String refused = assertThrows(IllegalStateException.class,
                    () -> manager.deleteQueue(ORDERS)).getMessage();
            assertFalse(refused.matches(".*[0-9].*"), refused);
            manager.commit(txn);
            assertEquals(0, manager.deleteQueue(ORDERS));
        }
    }

    @Test
    @DisplayName("a transaction that has nothing to do with a queue does not keep it from being deleted")
    void deleteDoesNotWaitForOtherTransactions() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent("OTHER"));
        manager.put(ORDERS, bytes("unwanted"));
        manager.beginTransaction();
        long open = manager.beginTransaction();
        manager.put("OTHER", bytes("a"), QueueManager.PutOptions.defaults().inTransaction(open));
        long inDoubt = manager.beginTransaction();
        manager.put("OTHER", bytes("b"), QueueManager.PutOptions.defaults().inTransaction(inDoubt));
        com.relaymq.api.txn.Xid branch =
                new com.relaymq.api.txn.Xid(1, new byte[] {1}, new byte[] {1});
        manager.prepare(inDoubt, branch);

        assertEquals(1, manager.deleteQueue(ORDERS));
        assertThrows(IllegalStateException.class, () -> manager.deleteQueue("OTHER"));
        manager.commit(open);
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertTrue(reopened.queueStats(ORDERS).isEmpty());
            assertEquals(1, reopened.queueStats("OTHER").orElseThrow().depth());
            reopened.commitPrepared(branch);
            assertEquals(2, reopened.queueStats("OTHER").orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a subscription's queue is not deleted without it, nor given anybody's dead letters")
    void aSubscriptionsQueueIsItsOwn() throws IOException {
        try (QueueManager manager = open()) {
            subscribe(manager);
            String queue = com.relaymq.core.topic.Subscription.queueNameOf("news");
            assertThrows(IllegalArgumentException.class, () -> manager.deleteQueue(queue));
            assertThrows(IllegalArgumentException.class, () -> manager.defineQueue(
                    new QueueConfig(ORDERS, true, 0, queue, QueueConfig.DEFAULT_VISIBILITY_TIMEOUT)));
            assertTrue(manager.queueStats(ORDERS).isEmpty());
            assertEquals(1, manager.publish("prices", bytes("up")).delivered());
        }
    }

    @Test
    @DisplayName("one that an earlier release deleted that way is gone, and stops nobody publishing")
    void aSubscriptionWhoseQueueWasDeleted() throws IOException {
        try (QueueManager manager = open()) {
            subscribe(manager);
            manager.publish("prices", bytes("up"));
        }
        try (WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> { });
            log.append(new com.relaymq.core.wal.LogRecord.QueueDelete(
                    com.relaymq.core.topic.Subscription.queueNameOf("news")));
            log.sync();
        }
        try (QueueManager manager = open()) {
            assertEquals(0, manager.publish("prices", bytes("down")).delivered());
            assertTrue(manager.subscriptions().isEmpty());
            subscribe(manager);
            assertEquals(1, manager.publish("prices", bytes("level")).delivered());
        }
    }

    private static void subscribe(QueueManager manager) throws IOException {
        manager.createSubscription(new com.relaymq.core.topic.Subscription("news",
                com.relaymq.api.topic.TopicFilter.parse("prices"), "", true));
    }

    @Test
    @DisplayName("deleting a queue that is not there is refused rather than ignored")
    void deletingAnUnknownQueueIsRefused() throws IOException {
        try (QueueManager manager = open()) {
            assertThrows(IllegalArgumentException.class, () -> manager.deleteQueue("NOPE"));
        }
    }

    @Test
    @DisplayName("an empty queue reports no outstanding work, however the messages left it")
    void outstandingWorkReturnsToZero() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 0, "ORDERS.POISON",
                    QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));

            // One of each way a message can leave a queue.
            manager.put(ORDERS, bytes("acknowledged"));
            Message acknowledged = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.acknowledge(ORDERS, acknowledged.id()));

            manager.put(ORDERS, bytes("dead lettered"));
            Message poison = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.negativeAcknowledge(ORDERS, poison.id()));

            manager.put(ORDERS, bytes("purged"));
            assertEquals(1, manager.purgeQueue(ORDERS));

            manager.put(ORDERS, bytes("expired"), QueueManager.PutOptions.defaults()
                    .withTimeToLive(java.time.Duration.ofSeconds(1)));
            clock.advance(java.time.Duration.ofSeconds(5));
            manager.runHousekeeping();

            QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
            assertEquals(0, stats.depth());
            assertEquals(0, stats.inFlight());
            // The figure an operator reads as "work still outstanding". It has to come back to
            // zero, or every queue that ever dead-lettered or expired a message looks permanently
            // behind for as long as the broker runs.
            assertEquals(stats.totalEnqueued(), stats.totalAcknowledged(),
                    "an empty queue reports " + (stats.totalEnqueued() - stats.totalAcknowledged())
                            + " message(s) still outstanding");
        }
    }

    /** Keeps the depth check in one place; it reads badly inline. */
    private static final class QueueStatsAssert {
        static void depthIsZero(QueueManager manager, String queue) {
            assertEquals(0, manager.queueStats(queue).orElseThrow().depth());
        }
    }
}
