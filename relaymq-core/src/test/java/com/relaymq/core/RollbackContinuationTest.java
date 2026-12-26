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
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A rollback that does not hold its thread, and no longer forces once per message.
 *
 * <p>The last of the five writes to be split at the disk, and the odd one out, because its force was
 * paying for something other than the thing it is named after. The abort record itself needs no force
 * at all: replay buffers an uncommitted transaction and drops it when it reaches the end of the log,
 * so a crash that loses the abort record arrives at exactly the state the record would have
 * produced, and transaction ids are never reused, so nothing later can claim the buffer. What the
 * force is for is the <em>other</em> records a rollback writes — one per message it hands back,
 * carrying the backout count that decides when a message is poison.
 *
 * <p>Those used to be written one at a time, each with its own {@code fsync}, so a transaction of
 * fifty cost fifty serial forces. The interesting assertions here are therefore about counting:
 * {@code forceCount} is the witness, and it is the thing a clock cannot tell you.
 */
@Timeout(30)
class RollbackContinuationTest {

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

    private static QueueManager.PutOptions inTransaction(long txn) {
        return QueueManager.PutOptions.defaults().inTransaction(txn);
    }

    @Test
    @DisplayName("the rolling-back thread comes back before the messages do")
    void theThreadIsReturnedBeforeTheApply() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("work"));
            long taken = manager.get(ORDERS).orElseThrow().id();
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, taken, txn);

            CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);

            // The records are written and forced -- the apply was handed over, which happens only
            // once the log says so -- and the message has not moved.
            assertFalse(rolledBack.isDone(), "the rollback must not be finished before its apply");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "the message is still in flight until the apply runs");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());

            gate.runNext();
            rolledBack.get(5, TimeUnit.SECONDS);

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and then the message is back, ready to be tried again");
            assertEquals(1, manager.get(ORDERS).orElseThrow().redeliveryCount(),
                    "with its backout count advanced, which is what the force was paying for");
        }
    }

    @Test
    @DisplayName("a rollback's puts and returns take effect together")
    void everythingLandsTogether() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(AUDIT));
            manager.put(ORDERS, bytes("work"));
            long taken = manager.get(ORDERS).orElseThrow().id();
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, taken, txn);
            manager.put(AUDIT, bytes("done"), inTransaction(txn));

            CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "nothing has come back yet");
            assertEquals(0, manager.queueStats(AUDIT).orElseThrow().depth(),
                    "and the transaction's put was never visible in the first place");

            gate.runNext();
            rolledBack.get(5, TimeUnit.SECONDS);

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "the acknowledgement is undone");
            assertEquals(0, manager.queueStats(AUDIT).orElseThrow().depth(),
                    "and the put stays undone, which is the whole of a rollback");
        }
    }

    @Test
    @DisplayName("fifty returned messages cost one force between them, not fifty")
    void theReturnsShareOneForce() throws Exception {
        // The batching half of the change, and the reason it is a core change rather than an AMQP
        // one. Each returned message used to append its redelivery record and force it on the spot.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 50; i++) {
                manager.put(ORDERS, bytes("work-" + i));
            }
            long txn = manager.beginTransaction();
            for (int i = 0; i < 50; i++) {
                manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);
            }
            Gate gate = new Gate();
            long forcesBefore = manager.forceCount();

            CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);
            gate.runNext();
            rolledBack.get(5, TimeUnit.SECONDS);

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "the abort record and all fifty redelivery records share one force");
            assertEquals(50, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and all fifty messages are back");
        }
    }

    @Test
    @DisplayName("a rollback that wrote nothing needs no thread and no force")
    void anEmptyRollbackSettlesInline() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            long forcesBefore = manager.forceCount();

            CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);

            assertTrue(rolledBack.isDone(),
                    "a transaction that logged nothing and held nothing has nothing to wait for");
            assertEquals(forcesBefore, manager.forceCount(), "and nothing to force");
            assertEquals(0, gate.queued(), "and nothing to hand to an executor");
            assertEquals(0, manager.openTransactionCount(), "but it is rolled back all the same");
        }
    }

    @Test
    @DisplayName("an unknown transaction is thrown at the caller, not failed through the future")
    void anUnknownTransactionThrows() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            // Same choice as acknowledgeAsync and commitAsync, for the same reason: a caller that
            // updates its own records before waiting must not do so for a rollback that was refused.
            assertThrows(IllegalArgumentException.class,
                    () -> manager.rollbackAsync(9999, new Gate()));
        }
    }

    @Test
    @DisplayName("the returned messages are on the disk before the apply runs")
    void theRecordsAreDurableBeforeTheApply() throws Exception {
        // The promise the force is actually making. The apply never runs, so in memory nothing was
        // ever handed back -- and the records are down, so replay hands them back with their counts.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("one"));
            manager.put(ORDERS, bytes("two"));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);

            manager.rollbackAsync(txn, gate);
            gate.awaitQueued(1);
            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            List<Message> recovered = new ArrayList<>();
            Optional<Message> next;
            while ((next = reopened.get(ORDERS)).isPresent()) {
                recovered.add(next.get());
            }
            assertEquals(2, recovered.size(),
                    "an acknowledgement inside a transaction that never committed is no "
                            + "acknowledgement, so both messages come back");
            assertTrue(recovered.stream().allMatch(m -> m.redeliveryCount() == 1),
                    "and their redelivery records were forced before the apply was handed over, so "
                            + "the attempt that failed is still counted: "
                            + recovered.stream().map(Message::redeliveryCount).toList());
        }
    }

    @Test
    @DisplayName("a blocking rollback's returns are on the disk before it comes back")
    void theBlockingRollbackForcesTooBeforeItReturns() throws Exception {
        // The same promise on the path that still waits, which is every caller but the AMQP
        // discharge. A rollback that returned has already advanced the backout counts of the
        // messages it handed back, and a crash immediately afterwards must not undo that: a message
        // whose attempt was not counted gets one more try than its queue allows, which on a poison
        // message is a loop a dead letter queue exists to stop.
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("one"));
            manager.put(ORDERS, bytes("two"));
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);

            manager.rollback(txn);

            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            List<Message> recovered = new ArrayList<>();
            Optional<Message> next;
            while ((next = reopened.get(ORDERS)).isPresent()) {
                recovered.add(next.get());
            }
            assertEquals(2, recovered.size(), "both messages come back");
            assertTrue(recovered.stream().allMatch(m -> m.redeliveryCount() == 1),
                    "and the attempt the rollback counted survived the kill, because the rollback "
                            + "forced its records before returning: "
                            + recovered.stream().map(Message::redeliveryCount).toList());
        }
    }

    @Test
    @DisplayName("close waits for a rollback that has not been applied")
    void closeWaitsForAnUnappliedRollback() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("work"));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);

            manager.rollbackAsync(txn, gate);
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
    @DisplayName("a rolled-back message that a lapsed lease already returned is not returned twice")
    void aLapsedLeaseInTheWindowDoesNotDuplicate() throws Exception {
        // Only reachable because the window exists. The rollback decides to hand the message back
        // and writes that down; before the apply runs, the lease lapses and housekeeping hands the
        // same message back itself. Requeueing it again would put one message on the queue twice.
        QueueConfig impatient =
                new QueueConfig(ORDERS, true, 10, null, java.time.Duration.ofMillis(1));
        try (QueueManager manager = open()) {
            manager.defineQueue(impatient);
            manager.put(ORDERS, bytes("work"));
            Gate gate = new Gate();
            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id(), txn);

            CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);
            Thread.sleep(10);
            assertEquals(1, manager.runHousekeeping(),
                    "the lease lapsed inside the window and housekeeping reclaimed the message");

            gate.runNext();
            rolledBack.get(5, TimeUnit.SECONDS);

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "one message went in and one message is on the queue");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }
}
