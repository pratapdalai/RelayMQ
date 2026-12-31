package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.api.txn.Xid;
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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Preparing a transaction, and what that promise costs the broker.
 *
 * <p>The question every test here asks in some form is the only question two-phase commit exists to
 * answer: once this broker has said "prepared", can anything at all make the transaction go away
 * without somebody deciding its outcome? A dropped connection, a lapsed lease, a restart, a
 * promotion. The answer has to be no in every one of them.
 *
 * <p>Restarts are done with {@link QueueManager#stopAbruptly()}, which writes nothing and forces
 * nothing, so the log is exactly what a {@code kill -9} would have left behind.
 */
class TwoPhaseCommitTest {

    private static final String ORDERS = "ORDERS";
    private static final String SHIPPING = "SHIPPING";

    /**
     * Where the filler traffic goes.
     *
     * <p>On a queue of its own, so that a test may purge or drain the queue it is actually about
     * without disturbing the traffic that made the log long enough to prune.
     */
    private static final String CHURN = "CHURN";

    /**
     * Small enough that a few messages fill a segment, large enough to hold one.
     *
     * <p>The default is 64 MiB, which no test here could ever fill, and a prune removes a segment
     * whole or not at all. A pruning test on the default config therefore prunes nothing and proves
     * nothing: it would pass just as well with every pin removed.
     */
    private static final WriteAheadLog.Config SMALL_SEGMENTS =
            new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0);

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    private QueueManager openWithSmallSegments() throws IOException {
        return QueueManager.open(tempDir, SMALL_SEGMENTS, clock);
    }

    /** Enough acknowledged traffic on an unrelated queue to make the oldest segments droppable. */
    private void churn(QueueManager manager) throws IOException {
        for (int i = 0; i < 50; i++) {
            manager.put(CHURN, bytes("noise-" + i));
            manager.acknowledge(CHURN, manager.get(CHURN).orElseThrow().id());
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static QueueManager.PutOptions in(long txnId) {
        return QueueManager.PutOptions.defaults().inTransaction(txnId);
    }

    private static Xid branch(String name) {
        return new Xid(1, bytes("global-transaction"), bytes(name));
    }

    private static List<String> drain(QueueManager manager, String queue) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(queue)).isPresent()) {
            bodies.add(new String(next.get().body(), StandardCharsets.UTF_8));
        }
        return bodies;
    }

    private void defineQueues(QueueManager manager) throws IOException {
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, Duration.ofSeconds(30)));
        manager.defineQueue(new QueueConfig(SHIPPING, true, 5, null, Duration.ofSeconds(30)));
        manager.defineQueue(new QueueConfig(CHURN, true, 5, null, Duration.ofSeconds(30)));
    }

    // ------------------------------------------------------------------------------------------
    // What preparing does while the broker is still running
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a prepared transaction's puts are not visible yet")
    void preparingDoesNotCommit() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            long txn = manager.beginTransaction();
            manager.put(ORDERS, bytes("order-1"), in(txn));
            manager.prepare(txn, branch("a"));

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "prepared is a promise about the future, not a commit");
            assertTrue(manager.get(ORDERS).isEmpty());
            assertEquals(List.of(branch("a")), manager.preparedTransactions());
        }
    }

    @Test
    @DisplayName("committing a prepared transaction applies it, as a commit always did")
    void commitAfterPrepare() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            manager.put(ORDERS, bytes("order-1"));
            long consumed = manager.get(ORDERS).orElseThrow().id();

            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, consumed, txn);
            manager.put(SHIPPING, bytes("shipment-1"), in(txn));
            manager.prepare(txn, branch("a"));
            manager.commitPrepared(branch("a"));

            assertEquals(List.of("shipment-1"), drain(manager, SHIPPING));
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
            assertEquals(List.of(), manager.preparedTransactions(), "resolved, so no longer in doubt");
        }
    }

    @Test
    @DisplayName("rolling back a prepared transaction returns what it acknowledged")
    void rollbackAfterPrepare() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            manager.put(ORDERS, bytes("order-1"));
            long consumed = manager.get(ORDERS).orElseThrow().id();

            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, consumed, txn);
            manager.put(SHIPPING, bytes("shipment-1"), in(txn));
            manager.prepare(txn, branch("a"));
            manager.rollbackPrepared(branch("a"));

            assertEquals(List.of(), drain(manager, SHIPPING), "its put never happened");
            Message returned = manager.get(ORDERS).orElseThrow();
            assertEquals("order-1", new String(returned.body(), StandardCharsets.UTF_8));
            assertEquals(1, returned.redeliveryCount(),
                    "a rollback hands the message back having been tried once");
        }
    }

    @Test
    @DisplayName("a message a prepared transaction acknowledged is not handed to anybody else")
    void aReservedMessageOutlivesItsLease() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            manager.put(ORDERS, bytes("order-1"));
            long consumed = manager.get(ORDERS).orElseThrow().id();

            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, consumed, txn);
            manager.prepare(txn, branch("a"));

            // The consumer that acknowledged it is long gone and its lease has lapsed many times
            // over. For an open transaction this is where the message goes back to the ready set and
            // a second consumer can be given it. A prepared one has been promised an outcome.
            for (int sweep = 0; sweep < 5; sweep++) {
                clock.advance(Duration.ofMinutes(10));
                manager.runHousekeeping();
            }

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "it must not be back in the ready set");
            assertTrue(manager.get(ORDERS).isEmpty(), "and it must not be deliverable");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "it is still outstanding, which is what an operator needs to see");

            manager.commitPrepared(branch("a"));
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
        }
    }

    @Test
    @DisplayName("a reserved message is not redelivered even once its backout limit would allow it")
    void aReservedMessageIsNotDeadLettered() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 1, SHIPPING, Duration.ofSeconds(30)));
            manager.defineQueue(QueueConfig.persistent(SHIPPING));
            manager.put(ORDERS, bytes("order-1"));
            long consumed = manager.get(ORDERS).orElseThrow().id();

            long txn = manager.beginTransaction();
            manager.acknowledge(ORDERS, consumed, txn);
            manager.prepare(txn, branch("a"));

            clock.advance(Duration.ofMinutes(10));
            manager.runHousekeeping();

            // Not dead-lettered either. The sweeper decides that a message whose lease lapsed too
            // often is poison, and a reserved message has no lease to lapse.
            assertEquals(0, manager.queueStats(SHIPPING).orElseThrow().depth(),
                    "a prepared transaction's message is not poison, it is promised");
        }
    }

    @Test
    @DisplayName("a branch identifier that is used again is another branch")
    void theSameNameTwice() throws IOException {
        try (QueueManager manager = open()) {
            assertEquals(0, manager.preparedAs(branch("a")));
            long first = manager.beginTransaction();
            manager.prepare(first, branch("a"));
            assertEquals(first, manager.preparedAs(branch("a")));

            long second = manager.beginTransaction();
            String refused = assertThrows(IllegalArgumentException.class,
                    () -> manager.prepare(second, branch("a"))).getMessage();
            assertFalse(refused.matches(".*transaction " + first + "\\b.*"),
                    "whose it is belongs to somebody else: " + refused);

            manager.rollbackPrepared(branch("a"));
            manager.prepare(second, branch("a"));
            assertThrows(IllegalArgumentException.class,
                    () -> manager.commitPrepared(branch("a"), first));
            assertThrows(IllegalArgumentException.class,
                    () -> manager.rollbackPrepared(branch("a"), first));
            assertEquals(second, manager.preparedAs(branch("a")));
            manager.commitPrepared(branch("a"), second);
            assertEquals(0, manager.preparedAs(branch("a")));
        }
    }

    // ------------------------------------------------------------------------------------------
    // Surviving the broker
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a prepared transaction is still in doubt after a kill")
    void inDoubtSurvivesACrash() throws IOException {
        long consumed;
        QueueManager first = open();
        defineQueues(first);
        first.put(ORDERS, bytes("order-1"));
        consumed = first.get(ORDERS).orElseThrow().id();
        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, consumed, txn);
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(List.of(branch("a")), second.preparedTransactions(),
                    "the promise is what the prepare record is for");
            assertEquals(1, second.recoveryReport().transactionsInDoubt());
            assertEquals(0, second.recoveryReport().transactionsDiscarded(),
                    "a prepared transaction is not an abandoned one");

            // And it is still holding everything it held.
            assertEquals(0, second.queueStats(SHIPPING).orElseThrow().depth());
            assertEquals(0, second.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, second.queueStats(ORDERS).orElseThrow().inFlight());
            assertTrue(second.get(ORDERS).isEmpty());
        }
    }

    @Test
    @DisplayName("committing after a restart applies the work the log was holding")
    void commitAfterARestart() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        first.put(ORDERS, bytes("order-1"));
        long consumed = first.get(ORDERS).orElseThrow().id();
        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, consumed, txn);
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            second.commitPrepared(branch("a"));

            // The body too. It was never on a queue in this process, so it is read back from the
            // record the prepare pinned -- which is the part a pruned log would have taken away.
            assertEquals(List.of("shipment-1"), drain(second, SHIPPING));
            assertEquals(0, second.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(List.of(), second.preparedTransactions());
        }

        try (QueueManager third = open()) {
            assertEquals(List.of(), third.preparedTransactions(), "it was resolved, once");
            assertEquals(0, third.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("rolling back after a restart returns the messages it was holding")
    void rollbackAfterARestart() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        first.put(ORDERS, bytes("order-1"));
        long consumed = first.get(ORDERS).orElseThrow().id();
        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, consumed, txn);
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            second.rollbackPrepared(branch("a"));

            assertEquals(List.of(), drain(second, SHIPPING));
            Message returned = second.get(ORDERS).orElseThrow();
            assertEquals("order-1", new String(returned.body(), StandardCharsets.UTF_8));
            assertEquals(1, returned.redeliveryCount());
        }
    }

    @Test
    @DisplayName("the outcome survives the restart after it, too")
    void aResolutionIsItselfDurable() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        long txn = first.beginTransaction();
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        QueueManager second = open();
        second.commitPrepared(branch("a"));
        second.stopAbruptly();

        try (QueueManager third = open()) {
            assertEquals(List.of(), third.preparedTransactions(),
                    "the commit record resolves it for good");
            assertEquals(List.of("shipment-1"), drain(third, SHIPPING));
        }
    }

    @Test
    @DisplayName("a prepared transaction's messages survive a prune")
    void aPrunedLogKeepsWhatIsInDoubt() throws IOException {
        QueueManager first = openWithSmallSegments();
        defineQueues(first);
        // Acknowledged traffic on both sides of the promise. The traffic before it is what the
        // prune is entitled to remove, so the test can tell a prune that stopped at the right place
        // from one that did nothing at all; the traffic after it is what the prune would reach for
        // if the prepared put were not pinning the log where it sits.
        churn(first);
        long txn = first.beginTransaction();
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        churn(first);

        assertTrue(first.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");
        first.stopAbruptly();

        try (QueueManager second = openWithSmallSegments()) {
            assertEquals(List.of(branch("a")), second.preparedTransactions());
            second.commitPrepared(branch("a"));
            assertEquals(List.of("shipment-1"), drain(second, SHIPPING),
                    "the record the commit needed was still there, body and all");
        }
    }

    @Test
    @DisplayName("a prune after the restart cannot take what is still in doubt either")
    void aPruneAfterARestartKeepsWhatIsInDoubt() throws IOException {
        QueueManager first = openWithSmallSegments();
        defineQueues(first);
        churn(first);
        long txn = first.beginTransaction();
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        try (QueueManager second = openWithSmallSegments()) {
            assertEquals(List.of(branch("a")), second.preparedTransactions());

            // The distinction this draws against the test above: nothing in this broker's lifetime
            // ever logged that put, so the only thing standing between the prune and the segment
            // holding its body is the pin recovery itself installed when it restored the branch.
            churn(second);
            assertTrue(second.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");

            second.commitPrepared(branch("a"));
            assertEquals(List.of("shipment-1"), drain(second, SHIPPING),
                    "a recovered transaction pins its own records, or the commit has nothing to "
                            + "apply");
        }
    }

    @Test
    @DisplayName("a recovered branch pins its own records, even once a purge has taken the rest")
    void aRecoveredBranchPinsItsOwnRecords() throws IOException {
        QueueManager first = openWithSmallSegments();
        defineQueues(first);
        churn(first);
        first.put(ORDERS, bytes("order-1"));
        long consumed = first.get(ORDERS).orElseThrow().id();
        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, consumed, txn);
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        QueueManager second = openWithSmallSegments();
        assertEquals(List.of(branch("a")), second.preparedTransactions());

        // What makes this case different from the two above: both of those prepare a put, and a put
        // that has not been applied yet is pinned by the message index whether the transaction pins
        // it or not. This branch only acknowledges, so its one pin from that index is the put record
        // of the message it acknowledged -- and a purge takes that message, and that pin, away. From
        // here the branch's own records are held in the log by nothing except the pin that restoring
        // it installed.
        second.purgeQueue(ORDERS);
        churn(second);
        assertTrue(second.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");
        second.stopAbruptly();

        try (QueueManager third = openWithSmallSegments()) {
            assertEquals(List.of(branch("a")), third.preparedTransactions(),
                    "pruning a prepare record away is losing a transaction this broker promised an "
                            + "answer about, which no later resolution can undo");
            third.rollbackPrepared(branch("a"));
            assertEquals(List.of(), third.preparedTransactions());
        }
    }

    @Test
    @DisplayName("a rollback of a prepared transaction is as durable as a commit")
    void aRollbackIsItselfDurable() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        first.put(ORDERS, bytes("order-1"));
        long consumed = first.get(ORDERS).orElseThrow().id();
        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, consumed, txn);
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        QueueManager second = open();
        second.rollbackPrepared(branch("a"));
        second.stopAbruptly();

        try (QueueManager third = open()) {
            assertEquals(List.of(), third.preparedTransactions(),
                    "the rollback record resolves it for good, and a replay that put the branch "
                            + "back in doubt would be asking for an outcome already decided");
            assertEquals(List.of(), drain(third, SHIPPING), "its put was never applied");
            assertEquals(List.of("order-1"), drain(third, ORDERS),
                    "and what it acknowledged went back to the queue");
        }
    }

    @Test
    @DisplayName("an open transaction beside a prepared one is still discarded")
    void onlyPreparedTransactionsSurvive() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        long prepared = first.beginTransaction();
        first.put(SHIPPING, bytes("promised"), in(prepared));
        long open = first.beginTransaction();
        first.put(SHIPPING, bytes("not promised"), in(open));
        first.prepare(prepared, branch("a"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(1, second.recoveryReport().transactionsDiscarded());
            assertEquals(1, second.recoveryReport().transactionsInDoubt());

            second.commitPrepared(branch("a"));
            assertEquals(List.of("promised"), drain(second, SHIPPING),
                    "the open transaction's put was never promised to anybody");
        }
    }

    @Test
    @DisplayName("a prepared put's message id is not handed out again after a restart")
    void aPreparedPutKeepsItsMessageId() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        long txn = first.beginTransaction();
        long promised = first.put(SHIPPING, bytes("promised"), in(txn));
        first.prepare(txn, branch("a"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            // The id was never applied to a queue, so nothing in the ordinary replay saw it. If the
            // counter does not learn about it here, the next put gets the same id, and two different
            // messages share one -- after which an acknowledgement settles whichever the index found.
            long next = second.put(SHIPPING, bytes("new"));
            assertNotEquals(promised, next, "a prepared message's id was handed out twice");
            assertTrue(next > promised, "ids move forward: " + next + " after " + promised);

            second.commitPrepared(branch("a"));
            // The prepared one first, even though it was enqueued second: a transactional put keeps
            // the time it was produced, not the time its transaction resolved, and order within a
            // priority follows that. The same thing a local transaction has always done.
            assertEquals(List.of("promised", "new"), drain(second, SHIPPING),
                    "both messages are there, and both are themselves");
        }
    }

    @Test
    @DisplayName("branches come back in the order they were prepared")
    void recoverListsBranchesInPrepareOrder() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        for (String name : List.of("c", "a", "b")) {
            long txn = first.beginTransaction();
            first.put(SHIPPING, bytes(name), in(txn));
            first.prepare(txn, branch(name));
        }
        assertEquals(List.of(branch("c"), branch("a"), branch("b")), first.preparedTransactions());
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(List.of(branch("c"), branch("a"), branch("b")),
                    second.preparedTransactions(),
                    "a transaction manager reading a list of these should see a stable order");
        }
    }

    @Test
    @DisplayName("two prepared transactions resolve independently")
    void branchesAreResolvedSeparately() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        long one = first.beginTransaction();
        first.put(SHIPPING, bytes("one"), in(one));
        first.prepare(one, branch("a"));
        long two = first.beginTransaction();
        first.put(SHIPPING, bytes("two"), in(two));
        first.prepare(two, branch("b"));
        first.stopAbruptly();

        try (QueueManager second = open()) {
            second.commitPrepared(branch("a"));
            second.rollbackPrepared(branch("b"));

            assertEquals(List.of("one"), drain(second, SHIPPING));
            assertEquals(List.of(), second.preparedTransactions());
        }
    }

    // ------------------------------------------------------------------------------------------
    // What the broker refuses
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a branch is forgotten once resolved, so a second answer is refused")
    void resolvingTwiceIsRefused() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            long txn = manager.beginTransaction();
            manager.put(SHIPPING, bytes("shipment-1"), in(txn));
            manager.prepare(txn, branch("a"));
            manager.commitPrepared(branch("a"));

            // The same answer a branch that was never prepared gets, deliberately: a transaction
            // manager recovering from its own crash asks about branches it may already have
            // finished, and this broker keeps no record of which of the two happened.
            assertThrows(IllegalArgumentException.class, () -> manager.commitPrepared(branch("a")));
            assertThrows(IllegalArgumentException.class, () -> manager.rollbackPrepared(branch("a")));
            assertThrows(IllegalArgumentException.class, () -> manager.commitPrepared(branch("z")));
        }
    }

    @Test
    @DisplayName("a prepared transaction is not rolled back when its client disappears")
    void aPreparedTransactionIsNotResolvedById() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            long txn = manager.beginTransaction();
            manager.put(SHIPPING, bytes("shipment-1"), in(txn));
            manager.prepare(txn, branch("a"));

            // This is what a departing session does to every transaction it owned. For a prepared
            // one it would be the broker breaking its promise because a socket went away.
            IllegalStateException refused =
                    assertThrows(IllegalStateException.class, () -> manager.rollback(txn));
            assertTrue(refused.getMessage().contains(branch("a").canonical()), refused.getMessage());
            assertThrows(IllegalStateException.class, () -> manager.commit(txn));

            assertEquals(List.of(branch("a")), manager.preparedTransactions());
            manager.commitPrepared(branch("a"));
            assertEquals(List.of("shipment-1"), drain(manager, SHIPPING));
        }
    }

    @Test
    @DisplayName("preparing something that is not an open transaction is refused")
    void refusesToPrepareWhatItCannotFind() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            assertThrows(IllegalArgumentException.class, () -> manager.prepare(99L, branch("a")));

            long txn = manager.beginTransaction();
            assertThrows(IllegalArgumentException.class, () -> manager.prepare(txn, null));

            manager.commit(txn);
            assertThrows(IllegalArgumentException.class, () -> manager.prepare(txn, branch("a")),
                    "a committed transaction is no longer open");
        }
    }

    @Test
    @DisplayName("one branch cannot name two transactions")
    void refusesToReuseABranch() throws IOException {
        try (QueueManager manager = open()) {
            defineQueues(manager);
            long one = manager.beginTransaction();
            manager.put(SHIPPING, bytes("one"), in(one));
            manager.prepare(one, branch("a"));

            long two = manager.beginTransaction();
            manager.put(SHIPPING, bytes("two"), in(two));
            IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                    () -> manager.prepare(two, branch("a")));
            assertTrue(refused.getMessage().contains(Long.toString(one)), refused.getMessage());
        }
    }

    @Test
    @DisplayName("preparing the same branch again is accepted and changes nothing")
    void preparingTwiceIsHarmless() throws IOException {
        QueueManager first = open();
        defineQueues(first);
        long txn = first.beginTransaction();
        first.put(SHIPPING, bytes("shipment-1"), in(txn));
        first.prepare(txn, branch("a"));
        first.prepare(txn, branch("a"));

        assertEquals(List.of(branch("a")), first.preparedTransactions());
        assertThrows(IllegalArgumentException.class, () -> first.prepare(txn, branch("b")),
                "a prepared transaction already has a branch and cannot be given another");
        first.stopAbruptly();

        try (QueueManager second = open()) {
            // The point of refusing to write a second record: a replay that read two prepares for
            // one transaction would have to reconcile them, and the obvious reading of the second
            // -- that the transaction's work is whatever followed it -- is nothing at all.
            second.commitPrepared(branch("a"));
            assertEquals(List.of("shipment-1"), drain(second, SHIPPING));
        }
    }

    @Test
    @DisplayName("a transaction that logged nothing prepares without a record, and says so by vanishing")
    void aTransactionWithNoDurableWorkKeepsNoPromise() throws IOException {
        QueueManager first = open();
        first.defineQueue(QueueConfig.nonPersistent(ORDERS));
        long txn = first.beginTransaction();
        first.put(ORDERS, bytes("order-1"), in(txn));
        first.prepare(txn, branch("a"));

        assertEquals(List.of(branch("a")), first.preparedTransactions());
        first.stopAbruptly();

        try (QueueManager second = open()) {
            // Not a broken promise: there is nothing left to promise about. The message this
            // transaction would have committed was on a non-persistent queue and did not survive
            // either, so a branch that came back in doubt would be in doubt over nothing.
            assertEquals(List.of(), second.preparedTransactions());
        }
    }

    // ------------------------------------------------------------------------------------------
    // Failover
    // ------------------------------------------------------------------------------------------

    @Test
    @DisplayName("a promoted replica inherits what is in doubt and can resolve it")
    void aNewLeaderInheritsTheDoubt() throws IOException {
        QueueManager leader = open();
        defineQueues(leader);
        long txn = leader.beginTransaction();
        leader.put(SHIPPING, bytes("shipment-1"), in(txn));
        leader.prepare(txn, branch("a"));
        leader.stopAbruptly();

        // The same log, read by a replica. It buffers the transaction rather than resolving it,
        // because a follower decides nothing.
        try (QueueManager follower = QueueManager.open(tempDir, WriteAheadLog.Config.durable(),
                clock, ReplicationRole.FOLLOWER)) {
            assertEquals(List.of(branch("a")), follower.preparedTransactions(),
                    "a replica has to know what it will owe an answer for if it is promoted");

            follower.promote("replica-2");

            assertEquals(List.of(branch("a")), follower.preparedTransactions(),
                    "a promotion drops open transactions; this one was promised");
            follower.commitPrepared(branch("a"));
            assertEquals(List.of("shipment-1"), drain(follower, SHIPPING));
        }
    }

    @Test
    @DisplayName("a follower cannot answer for a branch; a leader can")
    void onlyALeaderResolves() throws IOException {
        QueueManager leader = open();
        defineQueues(leader);
        long txn = leader.beginTransaction();
        leader.put(SHIPPING, bytes("shipment-1"), in(txn));
        leader.prepare(txn, branch("a"));
        leader.stopAbruptly();

        try (QueueManager follower = QueueManager.open(tempDir, WriteAheadLog.Config.durable(),
                clock, ReplicationRole.FOLLOWER)) {
            assertThrows(IllegalStateException.class, () -> follower.commitPrepared(branch("a")));
            assertThrows(IllegalStateException.class, () -> follower.rollbackPrepared(branch("a")));
            assertFalse(follower.preparedTransactions().isEmpty(),
                    "refused, not resolved: the branch is still in doubt");
        }
    }
}
