package com.relaymq.core;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Claims given up before there is anything to give up: while the message is still at the disk, or in
 * a transaction that nobody has committed.
 *
 * <p>A sender may settle a delivery, or close its link, without waiting to be told that the message
 * was stored. What is at stake is the next message under the same tag. If the claim turns up after
 * it was given up, that message is taken for the first one sent again: it is answered as accepted,
 * and it is nowhere. If the claim is given up too late, it is the next message's that goes, and then
 * a resend of that one is stored twice.
 *
 * <p>Every test asks the broker twice, the second time after a kill, because the two answers come
 * from different code.
 */
class ClaimGivenUpEarlyTest {

    private static final String ORDERS = "ORDERS";
    private static final DeliveryKey T1 = key("t1");

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        if (manager.queueStats(ORDERS).isEmpty()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
        }
        return manager;
    }

    private QueueManager afterAKill(QueueManager manager) throws IOException {
        manager.stopAbruptly();
        return open();
    }

    private static DeliveryKey key(String tag) {
        return DeliveryKey.of("sender-1", "link-a", tag.getBytes(StandardCharsets.UTF_8));
    }

    private static PutOptions claimed(DeliveryKey key) {
        return PutOptions.defaults().forDelivery(key);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static int depth(QueueManager manager) {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    /** Lets the applies through until this write has its answer. */
    private static long finish(Gate gate, CompletableFuture<Long> write) throws InterruptedException {
        while (!write.isDone()) {
            gate.runNext();
        }
        return write.join();
    }

    private static void assertStoredAs(long id, QueueManager manager) throws IOException {
        assertEquals(1, manager.unsettledDeliveryCount());
        assertEquals(id, manager.recordedDelivery(T1, ORDERS).orElseThrow());
        int before = depth(manager);
        assertEquals(id, manager.put(ORDERS, bytes("again"), claimed(T1)));
        assertEquals(before, depth(manager));
    }

    // -- at the disk -----------------------------------------------------------------------

    @Test
    @DisplayName("a delivery settled while it is at the disk leaves its tag to the next message")
    void settledAtTheDisk() throws Exception {
        QueueManager manager = open();
        Gate gate = new Gate();
        CompletableFuture<Long> first = manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
        assertTrue(manager.settleDelivery(T1), "there is a claim, although nobody may be told of it");
        CompletableFuture<Long> second = manager.putAsync(ORDERS, bytes("two"), claimed(T1), gate);

        long one = finish(gate, first);
        long two = finish(gate, second);
        assertNotEquals(one, two, "the tag had been given up, so this is another message");
        assertEquals(2, depth(manager));
        assertStoredAs(two, manager);

        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(2, depth(reopened));
            assertStoredAs(two, reopened);
        }
    }

    @Test
    @DisplayName("the second message of a tag is not vouched for because the first is on the disk")
    void theFirstDoesNotVouchForTheSecond() throws Exception {
        QueueManager manager = open();
        try {
            Gate gate = new Gate();
            HeldCommitter held = new HeldCommitter(gate);
            CompletableFuture<Long> first =
                    manager.putAsync(ORDERS, bytes("one"), claimed(T1), held);
            held.awaitHeld();
            manager.settleDelivery(T1);
            CompletableFuture<Long> second =
                    manager.putAsync(ORDERS, bytes("two"), claimed(T1), gate);
            finish(gate, first);
            assertTrue(manager.recordedDelivery(T1, ORDERS).isEmpty());

            held.release();
            assertStoredAs(finish(gate, second), manager);
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("a delivery at the disk is no answer for one going to another queue")
    void onAnotherQueue() throws Exception {
        QueueManager manager = open();
        try {
            manager.defineQueue(QueueConfig.persistent("ELSEWHERE"));
            Gate gate = new Gate();
            CompletableFuture<Long> first =
                    manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
            CompletableFuture<Long> second =
                    manager.putAsync("ELSEWHERE", bytes("two"), claimed(T1), gate);
            finish(gate, first);
            finish(gate, second);
            assertEquals(1, depth(manager));
            assertEquals(1, manager.queueStats("ELSEWHERE").orElseThrow().depth());
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("closing the link gives up what is at the disk, and counts it")
    void forgottenAtTheDisk() throws Exception {
        QueueManager manager = open();
        Gate gate = new Gate();
        CompletableFuture<Long> put = manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
        assertEquals(1, manager.forgetDeliveries("sender-1", "link-a", ORDERS));
        finish(gate, put);

        assertEquals(1, depth(manager), "the message is wanted, whatever becomes of the claim");
        assertEquals(0, manager.unsettledDeliveryCount());
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(1, depth(reopened));
            assertEquals(0, reopened.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a delivery sent again while it is at the disk is stored once, and answered once it is")
    void sentAgainAtTheDisk() throws Exception {
        QueueManager manager = open();
        Gate gate = new Gate();
        HeldCommitter held = new HeldCommitter(gate);
        CompletableFuture<Long> other = manager.putAsync(ORDERS, bytes("other"),
                PutOptions.defaults(), held);
        held.awaitHeld();
        CompletableFuture<Long> first = manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
        CompletableFuture<Long> again = manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);

        assertFalse(again.isDone(), "nobody knows yet that the first one is safe");
        assertTrue(manager.recordedDelivery(T1, ORDERS).isEmpty(), "so nor may anybody be told");
        assertTrue(manager.unsettledDeliveries("sender-1", "link-a", ORDERS).isEmpty());
        held.release();
        finish(gate, other);
        assertEquals(finish(gate, first), finish(gate, again));

        assertEquals(2, depth(manager));
        assertStoredAs(first.join(), manager);
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(2, depth(reopened));
            assertStoredAs(first.join(), reopened);
        }
    }

    @Test
    @DisplayName("and nothing waits for the second one afterwards")
    void nothingIsLeftWaiting() throws Exception {
        QueueManager manager = open();
        try {
            Gate gate = new Gate();
            CompletableFuture<Long> first =
                    manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
            CompletableFuture<Long> again =
                    manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
            finish(gate, first);
            finish(gate, again);
            // A purge waits for every write that has not been applied, and no interrupt ends that.
            assertEquals(1, CompletableFuture.supplyAsync(() -> {
                try {
                    return manager.purgeQueue(ORDERS);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }).get(5, TimeUnit.SECONDS));
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("a message that could not be confirmed is no answer for the same one sent again")
    void neverConfirmed() throws Exception {
        try (QueueManager manager = open()) {
            CompletableFuture<Long> first = manager.putAsync(ORDERS, bytes("one"), claimed(T1),
                    task -> {
                        throw new RejectedExecutionException("shutting down");
                    });
            assertThrows(Exception.class, first::join);
            assertEquals(0, depth(manager));

            long again = manager.put(ORDERS, bytes("one"), claimed(T1));
            assertEquals(1, depth(manager), "it was accepted this time, so it has to be here");
            assertStoredAs(again, manager);
        }
    }

    @Test
    @DisplayName("deliveries at the disk count towards the most there may be")
    void theLimitCountsThem() throws Exception {
        QueueManager manager = open();
        try {
            manager.limitUnsettledDeliveries(1);
            Gate gate = new Gate();
            manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
            assertThrows(IllegalStateException.class,
                    () -> manager.putAsync(ORDERS, bytes("two"), claimed(key("t2")), gate));
        } finally {
            manager.stopAbruptly(); // Not close, which would wait for what the gate is holding.
        }
    }

    // -- in a transaction ------------------------------------------------------------------

    @Test
    @DisplayName("a delivery settled before its transaction commits is not claimed by the commit")
    void settledBeforeTheCommit() throws IOException {
        QueueManager manager = open();
        long txn = manager.beginTransaction();
        PutOptions options = claimed(T1).inTransaction(txn);
        manager.put(ORDERS, bytes("one"), options);
        assertTrue(manager.settleDelivery(T1));
        manager.commit(txn);

        assertEquals(1, depth(manager));
        assertEquals(0, manager.unsettledDeliveryCount());
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(1, depth(reopened));
            assertEquals(0, reopened.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a delivery sent again while its transaction commits is stored once, and answered then")
    void sentAgainDuringTheCommit() throws Exception {
        QueueManager manager = open();
        manager.defineQueue(QueueConfig.persistent("ELSEWHERE"));
        Gate gate = new Gate();
        HeldCommitter held = new HeldCommitter(gate);
        CompletableFuture<Long> other = manager.putAsync(ORDERS, bytes("other"),
                PutOptions.defaults(), held);
        held.awaitHeld();
        long txn = manager.beginTransaction();
        long first = manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
        CompletableFuture<Void> commit = manager.commitAsync(txn, gate);
        CompletableFuture<Long> again = manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);
        CompletableFuture<Long> elsewhere =
                manager.putAsync("ELSEWHERE", bytes("two"), claimed(T1), gate);

        assertFalse(again.isDone(), "nobody knows yet that it was committed");
        held.release();
        finish(gate, other);
        assertEquals(first, finish(gate, again));
        assertNotEquals(first, finish(gate, elsewhere));
        assertTrue(commit.isDone());
        assertEquals(2, depth(manager));
        assertEquals(1, manager.queueStats("ELSEWHERE").orElseThrow().depth());

        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(2, depth(reopened));
        }
    }

    @Test
    @DisplayName("and not answered because its put is on the disk, if the commit is not")
    void sentAgainWithOnlyThePutOnTheDisk() throws Exception {
        QueueManager manager = open();
        try {
            long txn = manager.beginTransaction();
            long first = manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
            Gate gate = new Gate();
            HeldCommitter held = new HeldCommitter(gate);
            CompletableFuture<Long> other = manager.putAsync(ORDERS, bytes("other"),
                    PutOptions.defaults(), held);
            held.awaitHeld(); // Whose force took the put before it along.
            CompletableFuture<Void> commit = manager.commitAsync(txn, gate);
            CompletableFuture<Long> again =
                    manager.putAsync(ORDERS, bytes("one"), claimed(T1), gate);

            assertFalse(again.isDone(), "nobody knows yet that it was committed");
            held.release();
            finish(gate, other);
            assertEquals(first, finish(gate, again));
            while (!commit.isDone()) {
                gate.runNext();
            }
            assertEquals(2, depth(manager));
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("and one settled while its transaction commits leaves its tag to the next message")
    void settledDuringTheCommit() throws Exception {
        QueueManager manager = open();
        Gate gate = new Gate();
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
        manager.commitAsync(txn, gate);
        assertTrue(manager.settleDelivery(T1));
        CompletableFuture<Long> second = manager.putAsync(ORDERS, bytes("two"), claimed(T1), gate);
        long two = finish(gate, second);
        assertEquals(2, depth(manager));
        assertStoredAs(two, manager);
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(2, depth(reopened));
            assertStoredAs(two, reopened);
        }
    }

    @Test
    @DisplayName("a commit that could not be confirmed is no answer for a delivery sent again")
    void committedAndNeverConfirmed() throws Exception {
        QueueManager manager = open();
        try {
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
            CompletableFuture<Void> commit = manager.commitAsync(txn, task -> {
                throw new RejectedExecutionException("shutting down");
            });
            assertThrows(Exception.class, commit::join);
            manager.put(ORDERS, bytes("one"), claimed(T1));
            assertEquals(1, depth(manager), "it was accepted this time, so it has to be here");
        } finally {
            manager.stopAbruptly();
        }
    }

    @Test
    @DisplayName("nor by one whose link was closed first")
    void forgottenBeforeTheCommit() throws IOException {
        QueueManager manager = open();
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
        assertEquals(0, manager.forgetDeliveries("sender-1", "link-a", "ELSEWHERE"));
        assertEquals(1, manager.forgetDeliveries("sender-1", "link-a", ORDERS));
        manager.commit(txn);

        assertEquals(0, manager.unsettledDeliveryCount());
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(0, reopened.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a tag settled and used again in one transaction is the second message's")
    void usedAgainInOneTransaction() throws IOException {
        QueueManager manager = open();
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
        manager.settleDelivery(T1);
        long two = manager.put(ORDERS, bytes("two"), claimed(T1).inTransaction(txn));
        manager.commit(txn);

        assertEquals(2, depth(manager));
        assertStoredAs(two, manager);
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(2, depth(reopened));
            assertStoredAs(two, reopened);
        }
    }

    @Test
    @DisplayName("one settlement is of every delivery under the key, in a transaction or not")
    void bothInAndOutOfATransaction() throws IOException {
        QueueManager manager = open();
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
        manager.put(ORDERS, bytes("one"), claimed(T1));
        manager.settleDelivery(T1);
        manager.commit(txn);

        assertEquals(0, manager.unsettledDeliveryCount());
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(0, reopened.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a claim in a branch that is in doubt can be given up, before a restart or after")
    void inDoubt() throws IOException {
        Xid branch = new Xid(1, new byte[] {1}, new byte[] {1});
        QueueManager manager = open();
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(txn));
        manager.put(ORDERS, bytes("two"), claimed(key("t2")).inTransaction(txn));
        manager.put(ORDERS, bytes("three"), claimed(key("t3")).inTransaction(txn));
        manager.prepare(txn, branch);
        manager.settleDelivery(T1);

        manager = afterAKill(manager);
        assertTrue(manager.settleDelivery(key("t2")));
        manager = afterAKill(manager);
        manager.commitPrepared(branch);
        assertEquals(3, depth(manager));
        assertEquals(List.of(key("t3")), manager.unsettledDeliveries("sender-1", "link-a", ORDERS));
        try (QueueManager reopened = afterAKill(manager)) {
            assertEquals(List.of(key("t3")),
                    reopened.unsettledDeliveries("sender-1", "link-a", ORDERS));
        }
    }

    @Test
    @DisplayName("a claim that a rollback or a crash took away does not hold on to the log")
    void nothingIsPinned() throws IOException {
        QueueManager manager = open();
        manager.beginTransaction();
        long rolledBack = manager.beginTransaction();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(rolledBack));
        manager.rollback(rolledBack);
        try (QueueManager reopened = afterAKill(manager)) {
            long end = reopened.logStats().nextSequence();
            assertEquals(end, reopened.pruneLog().horizonSequence());
        }

        manager = open();
        manager.put(ORDERS, bytes("one"), claimed(T1).inTransaction(manager.beginTransaction()));
        try (QueueManager reopened = afterAKill(manager)) {
            long end = reopened.logStats().nextSequence();
            assertEquals(end, reopened.pruneLog().horizonSequence());
        }
    }
}
