package com.relaymq.core;

import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.SyncPolicy;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pruning: the only operation in the durable core that deliberately destroys log records.
 *
 * <p>Everything else here is additive, so a bug costs disk. A bug in pruning costs messages, and
 * the loss would not show up until the next recovery — possibly months later, on the one restart
 * that mattered. These tests therefore all end the same way: prune, stop the broker as a kill
 * would, reopen, and check that what comes back is what a broker that had never pruned would have
 * given. A clean {@link QueueManager#close()} in between would prove nothing, since it is the
 * on-disk log that pruning changes.
 *
 * <p>The segment size is deliberately tiny. Pruning can only drop whole segments, so a realistic
 * 64 MiB segment would mean writing 64 MiB to observe a single deletion.
 */
class LogPruningTest {

    private static final String ORDERS = "ORDERS";

    /**
     * Where the filler traffic goes.
     *
     * <p>On its own queue, not on the one under test, because {@link QueueManager#get} serves the
     * oldest message first: filling a queue and draining it again would consume whichever message
     * the test was trying to leave behind. Keeping them apart also states the thing being tested —
     * the log is one log, and acknowledged traffic on any queue is what makes its oldest segments
     * droppable.
     */
    private static final String CHURN = "CHURN";

    /** Small enough that a few messages fill a segment, large enough to hold one. */
    private static final WriteAheadLog.Config SMALL_SEGMENTS =
            new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0);

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, SMALL_SEGMENTS, clock);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(Message message) {
        return new String(message.body(), StandardCharsets.UTF_8);
    }

    /**
     * Writes {@code count} messages and acknowledges every one, filling the log with records that
     * describe nothing still live.
     */
    private static void churn(QueueManager manager, int count) throws IOException {
        for (int i = 0; i < count; i++) {
            manager.put(CHURN, bytes("filler-" + i));
            Message delivered = manager.get(CHURN).orElseThrow();
            assertTrue(manager.acknowledge(CHURN, delivered.id()));
        }
    }

    private static List<String> drain(QueueManager manager, String queue) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(queue)).isPresent()) {
            bodies.add(text(next.get()));
        }
        return bodies;
    }

    @Test
    @DisplayName("a log full of acknowledged work shrinks")
    void acknowledgedWorkIsReclaimed() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        churn(manager, 40);

        QueueManager.LogStats before = manager.logStats();
        assertTrue(before.segments() > 1, "the test needs several segments, got " + before.segments());

        QueueManager.PruneReport report = manager.pruneLog();
        manager.stopAbruptly();

        assertTrue(report.segmentsRemoved() > 0, "nothing was removed");
        assertTrue(report.bytesReclaimed() > 0, "no space was reclaimed");
        assertTrue(report.bytesRemaining() < before.bytes(),
                "the log did not shrink: " + before.bytes() + " -> " + report.bytesRemaining());

        try (QueueManager reopened = open()) {
            assertEquals(0, reopened.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("nothing goes while the messages are still unacknowledged")
    void unacknowledgedMessagesHoldTheLog() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(CHURN));
            // This message is never acknowledged, so the record that describes it — and every
            // segment from it onwards — has to stay, however much resolved traffic follows.
            manager.put(ORDERS, bytes("the one that stays"));
            churn(manager, 40);

            QueueManager.PruneReport report = manager.pruneLog();

            assertTrue(report.removedNothing(),
                    "removed " + report.segmentsRemoved() + " segment(s) that a live message needed");
        }
    }

    @Test
    @DisplayName("a message that was never acknowledged survives a prune and a kill")
    void liveMessagesSurviveAPrune() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        churn(manager, 40);
        manager.put(ORDERS, bytes("the one that stays"));
        // More acknowledged traffic after it, so the surviving message sits in the middle of the
        // log rather than at its end where any implementation would keep it by accident.
        churn(manager, 40);

        QueueManager.PruneReport report = manager.pruneLog();
        manager.stopAbruptly();

        assertTrue(report.segmentsRemoved() > 0, "nothing was removed");

        try (QueueManager reopened = open()) {
            assertEquals(List.of("the one that stays"), drain(reopened, ORDERS));
        }
    }

    @Test
    @DisplayName("queue settings outlive the segment that first recorded them")
    void queueSettingsSurviveAPrune() throws IOException {
        QueueConfig configured = new QueueConfig(
                ORDERS, true, 2, "ORDERS.POISON", Duration.ofSeconds(90));

        QueueManager manager = open();
        manager.defineQueue(configured);
        manager.defineQueue(QueueConfig.persistent(CHURN));
        // Enough traffic that the define record's own segment is long gone.
        churn(manager, 60);

        QueueManager.PruneReport report = manager.pruneLog();
        manager.stopAbruptly();
        assertTrue(report.segmentsRemoved() > 0, "the define record's segment was not reclaimed");

        try (QueueManager reopened = open()) {
            // Proved through behaviour rather than a getter: three failed deliveries with
            // maxRedelivery=2, and the message must land on the configured poison queue.
            reopened.put(ORDERS, bytes("poison"));
            for (int attempt = 0; attempt < 3; attempt++) {
                Message delivered = reopened.get(ORDERS).orElseThrow();
                assertTrue(reopened.negativeAcknowledge(ORDERS, delivered.id()));
            }
            assertEquals(0, reopened.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(List.of("poison"), drain(reopened, "ORDERS.POISON"),
                    "the dead letter target was forgotten when its define record was pruned");
        }
    }

    @Test
    @DisplayName("a dead letter outlives the definition of the queue it is on")
    void deadLettersSurviveAPrune() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(new QueueConfig(
                ORDERS, true, 0, QueueConfig.DEFAULT_DEAD_LETTER_QUEUE, Duration.ofSeconds(30)));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        // The first dead letter has the broker make the queue, whose definition goes with it.
        deadLetter(manager, "the first");
        assertEquals(List.of("the first"), acknowledgeAll(manager));
        churn(manager, 40);
        deadLetter(manager, "the one that stays");
        churn(manager, 40);

        QueueManager.PruneReport report = manager.pruneLog();
        manager.stopAbruptly();
        assertTrue(report.segmentsRemoved() > 0, "nothing was removed");

        try (QueueManager reopened = open()) {
            assertEquals(List.of("the one that stays"), acknowledgeAll(reopened));
        }
    }

    /** Has a message on ORDERS given up on at its first failure. */
    private static void deadLetter(QueueManager manager, String body) throws IOException {
        manager.put(ORDERS, bytes(body));
        assertTrue(manager.negativeAcknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id()));
    }

    /** Takes everything there is off the dead letter queue. */
    private static List<String> acknowledgeAll(QueueManager manager) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(QueueConfig.DEFAULT_DEAD_LETTER_QUEUE)).isPresent()) {
            bodies.add(text(next.get()));
            assertTrue(manager.acknowledge(
                    QueueConfig.DEFAULT_DEAD_LETTER_QUEUE, next.get().id()));
        }
        return bodies;
    }

    @Test
    @DisplayName("a backout count is not reset by pruning")
    void redeliveryCountSurvivesAPrune() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        manager.put(ORDERS, bytes("retried"));
        long id = manager.get(ORDERS).orElseThrow().id();
        assertTrue(manager.negativeAcknowledge(ORDERS, id));
        assertEquals(1, manager.get(ORDERS).orElseThrow().redeliveryCount());
        assertTrue(manager.negativeAcknowledge(ORDERS, id));

        churn(manager, 40);
        manager.pruneLog();
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertEquals(2, reopened.get(ORDERS).orElseThrow().redeliveryCount(),
                    "pruning lost the backout count, so a poison message would loop again");
        }
    }

    @Test
    @DisplayName("an open transaction pins the log it is written into")
    void openTransactionsHoldTheLog() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));

        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("staged"), QueueManager.PutOptions.defaults().inTransaction(txn));
        // Plenty of resolved traffic after the staged put, which is what would tempt a prune to
        // move the horizon past records the open transaction still needs.
        churn(manager, 40);

        QueueManager.PruneReport report = manager.pruneLog();
        assertTrue(report.removedNothing(),
                "pruned " + report.segmentsRemoved() + " segment(s) out from under an open transaction");

        manager.commit(txn);
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertEquals(List.of("staged"), drain(reopened, ORDERS));
        }
    }

    @Test
    @DisplayName("a transaction's number is not given out again, though nothing is left of it")
    void transactionNumbersSurviveAPrune() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        long last = 0;
        for (int i = 0; i < 3; i++) {
            last = manager.beginTransaction();
            manager.put(CHURN, bytes("filler"), PutOptions.defaults().inTransaction(last));
            manager.commit(last);
            assertTrue(manager.acknowledge(CHURN, manager.get(CHURN).orElseThrow().id()));
        }
        churn(manager, 20);
        // Open across the prune, and with the highest number there is.
        long open = manager.beginTransaction();
        manager.put(ORDERS, bytes("in it"), PutOptions.defaults().inTransaction(open));
        assertTrue(manager.pruneLog().segmentsRemoved() > 0);
        manager.commit(open);
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertEquals(List.of("in it"), drain(reopened, ORDERS));
            assertTrue(reopened.beginTransaction() > open);
        }
        // And again, with a prune that leaves none of them in the log.
        manager = open();
        assertTrue(manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id()));
        manager.pruneLog();
        manager.stopAbruptly();
        try (QueueManager reopened = open()) {
            assertTrue(reopened.beginTransaction() > open);
        }
    }

    @Test
    @DisplayName("nor is a message's, which a consumer may be telling them apart by")
    void messageNumbersSurviveAPrune() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        churn(manager, 20);
        long last = manager.put(ORDERS, bytes("still here"));
        assertTrue(manager.pruneLog().segmentsRemoved() > 0);
        manager.stopAbruptly();

        manager = open();
        Message kept = manager.get(ORDERS).orElseThrow();
        assertEquals("still here", text(kept), "the prune ended no message by it");
        assertEquals(last, kept.id());
        assertTrue(manager.acknowledge(ORDERS, last));
        manager.pruneLog(); // With nothing left that has a number of its own.
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            long next = reopened.put(ORDERS, bytes("new"));
            assertTrue(next > last, next + " after " + last);
            assertEquals(List.of("new"), drain(reopened, ORDERS));
        }
    }

    @Test
    @DisplayName("and a broker that has had none has nothing to say of them")
    void noTransactionsToNumber() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long before = manager.nextSequence();
            manager.pruneLog();
            assertEquals(before + 1, manager.nextSequence(), "the queue's definition");
            manager.commit(manager.beginTransaction());
            before = manager.nextSequence();
            manager.pruneLog();
            assertEquals(before + 2, manager.nextSequence(), "and how far they have got");
        }
    }

    @Test
    @DisplayName("a rolled back transaction stops holding the log")
    void rolledBackTransactionsReleaseTheLog() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(CHURN));

            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("abandoned"),
                    QueueManager.PutOptions.defaults().inTransaction(txn));
            manager.rollback(txn);
            churn(manager, 40);

            QueueManager.PruneReport report = manager.pruneLog();

            assertTrue(report.segmentsRemoved() > 0,
                    "an abandoned transaction is still holding the log open");
        }
    }

    @Test
    @DisplayName("pruning twice over is harmless")
    void pruningIsIdempotent() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        churn(manager, 40);

        assertTrue(manager.pruneLog().segmentsRemoved() > 0);
        QueueManager.PruneReport second = manager.pruneLog();
        QueueManager.PruneReport third = manager.pruneLog();
        manager.stopAbruptly();

        // Re-stating the definitions writes a little each time, so a repeat prune is allowed to
        // remove the segment the previous one wrote. What it must not do is grow the log.
        assertTrue(third.segmentsRemaining() <= second.segmentsRemaining() + 1,
                "repeated pruning is accumulating segments: " + second.segmentsRemaining()
                        + " -> " + third.segmentsRemaining());

        try (QueueManager reopened = open()) {
            assertEquals(0, reopened.queueStats(ORDERS).orElseThrow().depth());
            // Still a working queue, not just a surviving one.
            reopened.put(ORDERS, bytes("after"));
            assertEquals(List.of("after"), drain(reopened, ORDERS));
        }
    }

    @Test
    @DisplayName("work continues normally after a prune")
    void theLogIsStillWritableAfterAPrune() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        churn(manager, 40);
        manager.pruneLog();

        manager.put(ORDERS, bytes("first after"));
        manager.put(ORDERS, bytes("second after"));
        manager.stopAbruptly();

        try (QueueManager reopened = open()) {
            assertEquals(List.of("first after", "second after"), drain(reopened, ORDERS));
        }
    }

    @Test
    @DisplayName("losing every segment but one still leaves a readable log")
    void anInterruptedPruneLeavesAReadableLog() throws IOException {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(CHURN));
        churn(manager, 40);
        manager.put(ORDERS, bytes("survivor"));
        manager.stopAbruptly();

        // Stands in for a prune that died partway: the oldest segment is gone, the rest are not.
        // Deleting oldest-first is exactly what pruneBefore does, so this is the state a crash
        // between two of its deletions would leave behind.
        List<Path> segments = new ArrayList<>(
                java.nio.file.Files.list(tempDir.resolve("wal")).sorted().toList());
        assertTrue(segments.size() > 2, "needed several segments, got " + segments.size());
        java.nio.file.Files.delete(segments.get(0));

        try (QueueManager reopened = open()) {
            // The surviving message is in a later segment, so it must still be there. Whether the
            // earlier acknowledged ones come back is not the point: the log must simply be readable
            // and the queue usable.
            assertTrue(drain(reopened, ORDERS).contains("survivor"),
                    "a prefix-truncated log lost a message that was not in the deleted segment");
        }
    }

    @Test
    @DisplayName("the horizon is reported even when nothing can go")
    void theHorizonIsReported() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(CHURN));
            long heldPutSequence = manager.logStats().nextSequence();
            manager.put(ORDERS, bytes("held"));
            churn(manager, 20);

            QueueManager.PruneReport report = manager.pruneLog();

            assertTrue(report.removedNothing());
            assertEquals(heldPutSequence, report.horizonSequence(),
                    "the horizon should name the record that is holding the log open");
            assertFalse(report.bytesRemaining() == 0, "the log cannot be empty");
        }
    }

    @Test
    @DisplayName("statistics describe the log, not just the queues")
    void logStatisticsAreReported() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent(CHURN));
            manager.put(ORDERS, bytes("one"));
            manager.put(ORDERS, bytes("two"));
            long txn = manager.beginTransaction();
            long expectedNextSequence = 4; // two defines, two puts

            QueueManager.LogStats stats = manager.logStats();

            assertEquals(2, stats.liveMessages());
            assertEquals(1, stats.openTransactions());
            assertTrue(stats.segments() >= 1);
            assertTrue(stats.bytes() > 0);
            assertEquals(expectedNextSequence, stats.nextSequence());

            manager.rollback(txn);
        }
    }

    @Test
    @DisplayName("a prune begins no epoch, so a transaction open across it is there after a restart")
    void inALaterEpochThanItsLog(@TempDir Path directory) throws IOException {
        // It voted in an epoch whose leader it never heard from, and was then started by itself.
        try (QueueManager member = QueueManager.open(directory, WriteAheadLog.Config.durable(), clock)) {
            member.beginEpoch("itself");
            member.defineQueue(QueueConfig.persistent(ORDERS));
            member.recordVote(member.epoch() + 1, "another");
        }
        QueueManager alone = QueueManager.open(directory, WriteAheadLog.Config.durable(), clock);
        long txn = alone.beginTransaction();
        alone.put(ORDERS, new byte[] {1}, QueueManager.PutOptions.defaults().inTransaction(txn));
        alone.pruneLog();
        alone.commit(txn);
        assertEquals("itself", alone.lastLeader());
        alone.stopAbruptly();
        try (QueueManager again = QueueManager.open(directory, WriteAheadLog.Config.durable(), clock)) {
            assertEquals(1, again.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a log that never said which epoch it is in is given the one its broker has voted in")
    void inAnEpochWithALogThatNamesNone() throws IOException {
        QueueManager alone = open();
        alone.defineQueue(QueueConfig.persistent(ORDERS));
        alone.put(ORDERS, bytes("held"));
        alone.recordVote(3, "another");
        assertEquals(0, alone.lastEpoch(), "or this shows nothing");
        alone.pruneLog();
        alone.stopAbruptly();

        try (QueueManager again = open()) {
            assertEquals(3, again.lastEpoch(), "none is what a log says that cannot be dated");
            assertEquals(List.of("held"), drain(again, ORDERS));
        }
    }

    @Test
    @DisplayName("nor does it have the log end in an epoch that its broker only voted in")
    void aPruneSaysTheEpochOfTheLog() throws IOException {
        QueueManager voter = open();
        long led = voter.beginEpoch("itself");
        voter.defineQueue(QueueConfig.persistent(ORDERS));
        voter.recordVote(led + 1, "another");
        voter.pruneLog();
        voter.stopAbruptly();

        try (QueueManager again = open()) {
            assertEquals(led + 1, again.epoch(), "it has not forgotten the vote");
            assertEquals(led, again.lastEpoch(), "and has no record from that epoch");
            assertEquals("itself", again.lastLeader());
        }
    }
}
