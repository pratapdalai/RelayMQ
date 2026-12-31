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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What happens when the broker dies.
 *
 * <p>Every test here stops the queue manager with {@link QueueManager#stopAbruptly()}, which writes
 * nothing and forces nothing, so the log on disk is exactly what a {@code kill -9} would have left.
 * A clean shutdown would make all of these pass trivially and prove nothing.
 */
class RecoveryTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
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

    @Test
    @DisplayName("persistent messages are still there after a kill")
    void persistentMessagesSurviveACrash() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        first.put(ORDERS, bytes("order-1"));
        first.put(ORDERS, bytes("order-2"));
        first.put(ORDERS, bytes("order-3"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(3, second.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(List.of("order-1", "order-2", "order-3"), drain(second, ORDERS));
        }
    }

    @Test
    @DisplayName("the queue's own settings survive, not just its messages")
    void queueConfigurationSurvivesACrash() throws IOException {
        QueueManager first = open();
        first.defineQueue(new QueueConfig("AUDIT", true, 2, "AUDIT.DLQ", Duration.ofSeconds(45)));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertTrue(second.queueNames().contains("AUDIT"));
            assertEquals(0, second.queueStats("AUDIT").orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a visibility timeout under a millisecond is one, before the restart and after it")
    void aTimeoutTooShortForTheLogSurvivesACrash() throws IOException {
        QueueManager first = open();
        first.defineQueue(new QueueConfig(ORDERS, true, 5, null, Duration.ofNanos(1)));
        first.put(ORDERS, bytes("order-1"));
        assertHeldForAMillisecond(first);
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertHeldForAMillisecond(second);
        }
        // Nor is there a part of a millisecond more before than after.
        assertEquals(Duration.ofMillis(1), new QueueConfig(ORDERS, true, 5, null,
                Duration.ofNanos(1_999_999)).visibilityTimeout());
    }

    private void assertHeldForAMillisecond(QueueManager manager) throws IOException {
        assertTrue(manager.get(ORDERS).isPresent());
        assertEquals(0, manager.runHousekeeping(), "it has only just been given");
        clock.advance(Duration.ofMillis(1));
        assertEquals(1, manager.runHousekeeping());
    }

    @Test
    @DisplayName("a message acknowledged before the crash does not come back")
    void acknowledgedMessagesDoNotReturn() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        long keep = first.put(ORDERS, bytes("keep"));
        long done = first.put(ORDERS, bytes("done"));
        first.get(ORDERS);
        first.get(ORDERS);
        first.acknowledge(ORDERS, done);
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(List.of("keep"), drain(second, ORDERS),
                    "the acknowledged message must stay gone and the unacknowledged one must return");
            assertNotEquals(done, keep);
        }
    }

    @Test
    @DisplayName("a message a consumer was holding comes back for redelivery")
    void inFlightMessagesReturnAfterACrash() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        first.put(ORDERS, bytes("mid-flight"));
        first.get(ORDERS).orElseThrow();
        // The consumer has it but never acknowledged. The broker dies here.
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(List.of("mid-flight"), drain(second, ORDERS),
                    "work nobody confirmed finishing must be offered again");
        }
    }

    @Test
    @DisplayName("an uncommitted transaction is discarded, because the client was never told it committed")
    void uncommittedTransactionIsDiscarded() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        first.put(ORDERS, bytes("committed-earlier"));

        long txn = first.beginTransaction();
        first.put(ORDERS, bytes("in-flight-txn-1"), QueueManager.PutOptions.defaults().inTransaction(txn));
        first.put(ORDERS, bytes("in-flight-txn-2"), QueueManager.PutOptions.defaults().inTransaction(txn));
        // No commit. The broker dies with the transaction open.
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(1, second.recoveryReport().transactionsDiscarded());
            assertEquals(List.of("committed-earlier"), drain(second, ORDERS),
                    "work from a transaction that never committed must not appear");
        }
    }

    @Test
    @DisplayName("a committed transaction is applied, because the client was told it committed")
    void committedTransactionIsApplied() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));

        long txn = first.beginTransaction();
        first.put(ORDERS, bytes("txn-1"), QueueManager.PutOptions.defaults().inTransaction(txn));
        first.put(ORDERS, bytes("txn-2"), QueueManager.PutOptions.defaults().inTransaction(txn));
        first.commit(txn);
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(0, second.recoveryReport().transactionsDiscarded());
            assertEquals(List.of("txn-1", "txn-2"), drain(second, ORDERS));
        }
    }

    @Test
    @DisplayName("a transactional acknowledgement that committed stays applied after a crash")
    void committedTransactionalAcknowledgementSurvives() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        long id = first.put(ORDERS, bytes("handled"));
        first.get(ORDERS).orElseThrow();

        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, id, txn);
        first.commit(txn);
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(List.of(), drain(second, ORDERS),
                    "an acknowledgement that was committed must not be undone by a crash");
        }
    }

    @Test
    @DisplayName("a transactional acknowledgement that never committed leaves the message in place")
    void uncommittedTransactionalAcknowledgementIsUndone() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        long id = first.put(ORDERS, bytes("unfinished"));
        first.get(ORDERS).orElseThrow();

        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, id, txn);
        // No commit. The broker dies.
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(List.of("unfinished"), drain(second, ORDERS));
        }
    }

    @Test
    @DisplayName("message ids issued after recovery do not collide with ids from before the crash")
    void messageIdsDoNotRestartAfterRecovery() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        long before = first.put(ORDERS, bytes("before"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            long after = second.put(ORDERS, bytes("after"));
            assertTrue(after > before,
                    "ids must keep climbing past " + before + " after recovery, got " + after);
            assertEquals(before, second.recoveryReport().highestMessageId());
        }
    }

    @Test
    @DisplayName("a message's backout count is not reset by a restart")
    void redeliveryCountSurvivesACrash() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        long id = first.put(ORDERS, bytes("poison"));
        first.get(ORDERS).orElseThrow();
        first.negativeAcknowledge(ORDERS, id);
        first.get(ORDERS).orElseThrow();
        first.negativeAcknowledge(ORDERS, id);
        first.stopAbruptly();

        try (QueueManager second = open()) {
            Message recovered = second.get(ORDERS).orElseThrow();
            assertEquals(2, recovered.redeliveryCount(),
                    "resetting the backout count would make a poison message loop forever");
        }
    }

    @Test
    @DisplayName("a non-persistent queue is empty after a restart, as promised")
    void nonPersistentMessagesDoNotSurvive() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
        first.put("SCRATCH", bytes("ephemeral"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertFalse(second.queueNames().contains("SCRATCH"),
                    "a queue that logs nothing cannot be recovered, by design");
        }
    }

    @Test
    @DisplayName("recovery survives many restarts in a row without losing or duplicating anything")
    void repeatedRestartsArestable() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.stopAbruptly();

        for (int round = 0; round < 5; round++) {
            manager = open();
            manager.put(ORDERS, bytes("round-" + round));
            manager.stopAbruptly();
        }

        try (QueueManager finalManager = open()) {
            assertEquals(5, finalManager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(List.of("round-0", "round-1", "round-2", "round-3", "round-4"),
                    drain(finalManager, ORDERS));
        }
    }

    @Test
    @DisplayName("recovery spans segment boundaries when the log has rolled")
    void recoversAcrossMultipleSegments() throws IOException {
        // A segment size small enough that a few hundred messages must roll it several times.
        WriteAheadLog.Config tiny = new WriteAheadLog.Config(
                com.relaymq.core.wal.SyncPolicy.ALWAYS, 4096, 0);

        QueueManager first = QueueManager.open(tempDir, tiny, clock);
        first.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < 300; i++) {
            first.put(ORDERS, bytes("message-" + i));
        }
        first.stopAbruptly();

        try (QueueManager second = QueueManager.open(tempDir, tiny, clock)) {
            assertTrue(second.recoveryReport().recordsReplayed() >= 300);
            assertEquals(300, second.queueStats(ORDERS).orElseThrow().depth());
            assertEquals("message-0", new String(second.get(ORDERS).orElseThrow().body()));
        }
    }
    @Test
    @DisplayName("acknowledged messages are still counted as handled after a recovery")
    void recoveryKeepsTheOutstandingCountHonest() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.persistent(ORDERS));
        long keep = -1;
        for (int i = 0; i < 3; i++) {
            long id = first.put(ORDERS, bytes("message-" + i));
            if (i == 2) {
                keep = id;
            }
        }
        for (int i = 0; i < 2; i++) {
            long id = first.get(ORDERS).orElseThrow().id();
            first.acknowledge(ORDERS, id);
        }
        first.stopAbruptly();

        try (QueueManager second = open()) {
            QueueManager.QueueStats stats = second.queueStats(ORDERS).orElseThrow();
            assertEquals(1, stats.depth());
            // The figure an operator reads as "still outstanding". A replayed acknowledgement that
            // removed its message without counting it left this at 3 on a queue holding 1, on every
            // broker that had ever restarted.
            assertEquals(1, stats.totalEnqueued() - stats.totalAcknowledged(),
                    "one message is left, so one is outstanding");
            assertEquals(keep, second.get(ORDERS).orElseThrow().id());
        }
    }
}
