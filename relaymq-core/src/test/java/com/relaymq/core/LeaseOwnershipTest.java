package com.relaymq.core;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.Leased;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Whose delivery a settlement is about.
 *
 * <p>A lease runs out, the message goes to another consumer, and then the first one is heard from. It
 * names the message, and the message is in flight, so by name alone it is settling a delivery: the
 * other consumer's. Work somebody was in the middle of was thrown away as finished or handed to a
 * third. In every test here the slow consumer is a and the one that has the message now is b.
 */
class LeaseOwnershipTest {

    private static final String ORDERS = "ORDERS";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Xid FIRST = new Xid(1, new byte[] {1}, new byte[] {1});
    private static final Xid SECOND = new Xid(1, new byte[] {2}, new byte[] {2});

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);
    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        if (manager.queueStats(ORDERS).isEmpty()) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, LEASE));
        }
    }

    @AfterEach
    void stop() throws IOException {
        manager.stopAbruptly();
    }

    private void restart() throws IOException {
        manager.stopAbruptly();
        open();
    }

    private Leased take() throws IOException {
        return manager.take(ORDERS, Selector.ALL).orElseThrow().leased();
    }

    private boolean nothingToTake() throws IOException {
        return manager.take(ORDERS, Selector.ALL).isEmpty();
    }

    private void lapse() {
        clock.advance(LEASE.plusSeconds(1));
    }

    private int inFlight() {
        return manager.queueStats(ORDERS).orElseThrow().inFlight();
    }

    /** Everything the queue has, whoever has it. */
    private int left() {
        QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
        return stats.depth() + stats.inFlight();
    }

    /** What the next consumer is told about a message: how often it failed, and was given up. */
    private List<Integer> counts(Leased held) throws IOException {
        manager.release(held);
        Message again = manager.take(ORDERS, Selector.ALL).orElseThrow().message();
        return List.of(again.redeliveryCount(), again.abandonedCount());
    }

    @Test
    @DisplayName("nothing said about a delivery that is over reaches the one after it")
    void aLateSettlement() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        Leased b = take();
        assertEquals(a.messageId(), b.messageId());
        assertNotEquals(a.lease(), b.lease());
        long end = manager.nextSequence();

        assertFalse(manager.acknowledge(a, 0));
        assertFalse(manager.acknowledgeAsync(a, 0, Runnable::run).accepted());
        assertFalse(manager.acknowledge(a, manager.beginTransaction()));
        assertFalse(manager.negativeAcknowledge(a));
        assertFalse(manager.negativeAcknowledgeAsync(a, Runnable::run).returned());
        assertFalse(manager.release(a));
        assertEquals(0, manager.abandonAll(List.of(a)));
        assertFalse(manager.holdDelivery(a, Duration.ofMinutes(5)));
        assertTrue(manager.resumeDelivery(a).isEmpty());
        assertEquals(end, manager.nextSequence(), "and nothing is written down about it");

        assertEquals(1, inFlight());
        assertTrue(manager.acknowledge(b, 0));
    }

    @Test
    @DisplayName("no lease at all settles nothing")
    void noLease() throws IOException {
        long id = manager.put(ORDERS, new byte[] {1});
        Leased none = new Leased(ORDERS, id, 0);
        assertFalse(manager.acknowledge(none, 0));
        assertFalse(manager.acknowledge(none, manager.beginTransaction()));
        take();
        assertFalse(manager.acknowledge(none, 0));
        assertFalse(manager.release(none));
        assertThrows(IllegalArgumentException.class, () -> new Leased(ORDERS, id, -1));
    }

    @Test
    @DisplayName("a refusal that is overtaken by the lease running out leaves the next consumer alone")
    void overtakenAtTheDisk() throws Exception {
        manager.put(ORDERS, new byte[] {1});
        Gate gate = new Gate();
        CompletableFuture<Void> refused =
                manager.negativeAcknowledgeAsync(take(), gate).durable();
        gate.awaitQueued(1);
        lapse();
        Leased b = take();
        gate.runNext();
        refused.join();

        assertEquals(1, inFlight(), "b still has it");
        assertEquals(List.of(0, 1), counts(b), "given up once, as the lease ran out");
        restart();
        Message after = manager.take(ORDERS, Selector.ALL).orElseThrow().message();
        assertEquals(List.of(0, 1), List.of(after.redeliveryCount(), after.abandonedCount()));
    }

    @Test
    @DisplayName("nor does a rollback that is")
    void aRollbackOvertakenAtTheDisk() throws Exception {
        manager.put(ORDERS, new byte[] {1});
        long txn = manager.beginTransaction();
        manager.acknowledge(take(), txn);
        Gate gate = new Gate();
        CompletableFuture<Void> rolledBack = manager.rollbackAsync(txn, gate);
        gate.awaitQueued(1);
        lapse();
        Leased b = take();
        gate.runNext();
        rolledBack.join();
        assertEquals(1, inFlight());
        assertTrue(manager.acknowledge(b, 0));
    }

    @Test
    @DisplayName("a transaction rolled back after its lease ran out takes nothing from anybody")
    void rolledBackTooLate() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        long txn = manager.beginTransaction();
        assertTrue(manager.acknowledge(take(), txn));
        lapse();
        Leased b = take();
        manager.rollback(txn);
        assertEquals(1, inFlight());
        assertEquals(List.of(0, 1), counts(b));
    }

    // -- acknowledged late, in a transaction -------------------------------------------------

    @Test
    @DisplayName("a late acknowledgement in a transaction counts while nobody has been given the message")
    void lateButStillReady() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        manager.runHousekeeping();
        long txn = manager.beginTransaction();
        assertTrue(manager.acknowledge(a, txn));
        assertTrue(nothingToTake(), "and nobody is given it from then on");
        manager.commit(txn);
        assertEquals(0, left());
        restart();
        assertTrue(nothingToTake());
    }

    @Test
    @DisplayName("and a rollback gives that one back")
    void lateAndRolledBack() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        manager.runHousekeeping();
        long txn = manager.beginTransaction();
        manager.acknowledge(a, txn);
        assertTrue(manager.acknowledge(a, txn), "said twice, which is once");
        manager.rollback(txn);
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("but not from the consumer that has been given it since")
    void lateAndRolledBackTooLate() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        manager.runHousekeeping();
        long txn = manager.beginTransaction();
        assertTrue(manager.acknowledge(a, txn));
        lapse();
        Leased b = take();
        manager.rollback(txn);
        assertEquals(1, inFlight());
        assertTrue(manager.release(b));
        assertEquals(1, left());
    }

    @Test
    @DisplayName("nor from one that was given it after it had been handed back by its id")
    void lateAndHandedBack() throws IOException {
        long id = manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        manager.runHousekeeping();
        long txn = manager.beginTransaction();
        assertTrue(manager.acknowledge(a, txn));
        assertTrue(manager.release(ORDERS, id));
        Leased b = take();
        manager.rollback(txn);
        assertEquals(1, inFlight(), "b still has it");
        assertTrue(manager.acknowledge(b, 0));
    }

    @Test
    @DisplayName("acknowledged by the second delivery in a transaction that had the first")
    void acknowledgedAgainUnderANewLease() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        long txn = manager.beginTransaction();
        manager.acknowledge(take(), txn);
        lapse();
        Leased again = take();
        long end = manager.nextSequence();
        assertTrue(manager.acknowledge(again, txn));
        assertEquals(end, manager.nextSequence(), "it is in the log already");
        manager.rollback(txn);
        assertEquals(0, inFlight(), "what is given back is the delivery it has now");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    // -- prepared ----------------------------------------------------------------------------

    @Test
    @DisplayName("what a branch in doubt has acknowledged cannot be settled by anybody else")
    void preparedByAnother() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        long txn = manager.beginTransaction();
        Leased b = take();
        manager.acknowledge(b, txn);
        manager.prepare(txn, FIRST);

        for (Leased late : List.of(a, b)) {
            assertFalse(manager.acknowledge(late, 0));
            assertFalse(manager.acknowledge(late, manager.beginTransaction()));
            assertFalse(manager.negativeAcknowledge(late));
            assertFalse(manager.release(late));
            assertEquals(0, manager.abandonAll(List.of(late)));
        }
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inDoubt());
        manager.rollbackPrepared(FIRST);
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("one consumer, two transactions: rolling back the one leaves what the other prepared")
    void twoTransactionsOfOneConsumer() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        long first = manager.beginTransaction();
        long second = manager.beginTransaction();
        manager.acknowledge(a, first);
        manager.acknowledge(a, second);
        manager.prepare(first, FIRST);
        assertThrows(LeaseLostException.class, () -> manager.prepare(second, SECOND));
        manager.rollback(second);

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inDoubt());
        manager.commitPrepared(FIRST);
        assertEquals(0, left());
    }

    @Test
    @DisplayName("a branch is not promised a message that somebody else has been given")
    void preparedTooLate() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        manager.put(ORDERS, new byte[] {2});
        long txn = manager.beginTransaction();
        manager.acknowledge(take(), txn);
        lapse();
        Leased b = take();
        // This one it still has. It must not be left spoken for by a branch there will not be.
        Leased other = take();
        manager.acknowledge(other, txn);
        long end = manager.nextSequence();

        assertThrows(LeaseLostException.class, () -> manager.prepare(txn, FIRST));
        assertEquals(end, manager.nextSequence());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inDoubt());
        assertEquals(List.of(), manager.preparedTransactions());
        manager.rollback(txn);
        assertEquals(1, inFlight(), "b's");
        assertTrue(manager.acknowledge(b, 0));
    }

    @Test
    @DisplayName("a branch may be promised one whose lease ran out and that nobody has been given")
    void preparedLateButStillReady() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        long txn = manager.beginTransaction();
        manager.acknowledge(take(), txn);
        lapse();
        manager.runHousekeeping();
        manager.prepare(txn, FIRST);
        assertTrue(nothingToTake());
        manager.commitPrepared(FIRST);
        assertEquals(0, left());
    }

    // -- held for a consumer that is away -----------------------------------------------------

    @Test
    @DisplayName("a delivery that has been resumed is settled by its new lease and not by its old one")
    void resumed() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased before = take();
        assertTrue(manager.holdDelivery(before, Duration.ofMinutes(5)));
        Leased after = manager.resumeDelivery(before).orElseThrow().leased();
        assertNotEquals(before.lease(), after.lease());
        assertFalse(manager.acknowledge(before, 0));
        assertFalse(manager.release(before));
        assertTrue(manager.resumeDelivery(before).isEmpty());
        assertTrue(manager.acknowledge(after, 0));
    }

    @Test
    @DisplayName("a delivery that is held for one consumer is not handed to the one that had it before")
    void heldForTheNextConsumer() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        lapse();
        Leased b = take();
        assertTrue(manager.holdDelivery(b, Duration.ofMinutes(5)));
        assertTrue(manager.resumeDelivery(a).isEmpty());
        assertEquals(b.messageId(), manager.resumeDelivery(b).orElseThrow().message().id());
    }

    @Test
    @DisplayName("one that is only held is still settled by the lease it has")
    void held() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Leased before = take();
        manager.holdDelivery(before, Duration.ofMinutes(5));
        assertTrue(manager.acknowledge(before, 0), "it was on its way when the connection went");
    }

    // -- numbers -----------------------------------------------------------------------------

    @Test
    @DisplayName("a lease from before this replica rebuilt its log is not one of any message now")
    void afterARebuild() throws IOException {
        manager.beginEpoch("first");
        long before = manager.nextSequence();
        manager.put(ORDERS, new byte[] {1});
        Leased old = take();
        manager.demote("second");
        manager.repairDivergence(manager.epoch(), before);
        manager.promote("first");
        // Ids are handed out again from what the log still says, so this one has the old one's.
        assertEquals(old.messageId(), manager.put(ORDERS, new byte[] {2}));

        assertFalse(manager.acknowledge(old, manager.beginTransaction()));
        assertNotEquals(old.lease(), take().lease());
        assertFalse(manager.acknowledge(old, 0));
        assertEquals(1, inFlight());
    }

    @Test
    @DisplayName("a caller with nothing but the id still settles whatever delivery there is")
    void byIdAlone() throws IOException {
        long id = manager.put(ORDERS, new byte[] {1});
        assertEquals(Optional.of(id), manager.get(ORDERS).map(Message::id));
        assertTrue(manager.release(ORDERS, id));
        manager.get(ORDERS);
        assertTrue(manager.holdDelivery(ORDERS, id, Duration.ofMinutes(5)));
        assertTrue(manager.resumeDelivery(ORDERS, id).isPresent());
        assertTrue(manager.negativeAcknowledge(ORDERS, id));
        manager.get(ORDERS);
        assertTrue(manager.acknowledge(ORDERS, id));
    }

    // -- nothing after the end ----------------------------------------------------------------

    @Test
    @DisplayName("nothing is added to a transaction once the record that ends it is written")
    void addedAfterTheEnd() throws Exception {
        manager.put(ORDERS, new byte[] {1});
        Leased a = take();
        long txn = manager.beginTransaction();
        PutOptions options = PutOptions.defaults().inTransaction(txn);
        manager.put(ORDERS, new byte[] {2}, options);
        Gate gate = new Gate();
        CompletableFuture<Void> committed = manager.commitAsync(txn, gate);
        assertThrows(IllegalArgumentException.class,
                () -> manager.put(ORDERS, new byte[] {3}, options));
        assertThrows(IllegalArgumentException.class, () -> manager.acknowledge(a, txn));
        while (!committed.isDone()) {
            gate.runNext();
        }

        restart();
        assertEquals(2, manager.queueStats(ORDERS).orElseThrow().depth(), "the first and the second");
    }
}
