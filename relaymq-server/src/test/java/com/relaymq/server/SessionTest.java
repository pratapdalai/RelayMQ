package com.relaymq.server;

import com.relaymq.core.QueueManager.Leased;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CyclicBarrier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a session remembers it is holding.
 *
 * <p>Tested directly rather than through the handler because one of these properties cannot be
 * reached from outside: message ids come from one broker-wide counter, so a given id lives on
 * exactly one queue and no arrangement of commands can present this class with the same id on two.
 * The queue is part of the question anyway, and a lease set that answered without it would be one
 * line away from vouching for a message on another queue the day ids become per-queue.
 */
@Timeout(60)
class SessionTest {

    private static Leased delivery(String queue, long messageId) {
        return new Leased(queue, messageId, 1);
    }

    private static boolean holds(Session session, String queue, long messageId) {
        return session.leaseOn(queue, messageId).isPresent();
    }

    @Test
    @DisplayName("a lease is remembered against its queue, not against the broker at large")
    void aLeaseBelongsToItsQueue() {
        Session session = new Session();
        session.addLease(delivery("ORDERS", 5L));

        assertTrue(holds(session, "ORDERS", 5L));
        assertFalse(holds(session, "SHIPMENTS", 5L),
                "a lease on one queue must not vouch for the same id on another");
        assertFalse(holds(session, "ORDERS", 6L));
    }

    @Test
    @DisplayName("a session holds nothing it was never handed, and nothing it has given back")
    void holdsOnlyWhatItWasHanded() {
        Session session = new Session();
        assertFalse(holds(session, "ORDERS", 1L), "a fresh session holds nothing");

        session.addLease(delivery("ORDERS", 1L));
        session.removeLease(delivery("ORDERS", 1L));
        assertFalse(holds(session, "ORDERS", 1L), "a settled message is no longer held");
        assertEquals(0, session.leaseCount());
    }

    @Test
    @DisplayName("of two deliveries of one message it is the later that is held")
    void theLaterDeliveryIsTheOneHeld() {
        Session session = new Session();
        Leased first = new Leased("ORDERS", 1, 10);
        Leased second = new Leased("ORDERS", 1, 11);
        session.addLease(second);
        session.addLease(first); // Noted late, by the thread that finished a waiting get.
        assertEquals(second, session.leaseOn("ORDERS", 1).orElseThrow());
        assertEquals(List.of(second), session.leases());

        session.removeLease(first);
        assertEquals(second, session.leaseOn("ORDERS", 1).orElseThrow(),
                "settling the first says nothing about the second");
        session.removeLease(second);
        assertFalse(holds(session, "ORDERS", 1));
    }

    @Test
    @DisplayName("a purge or delete drops that queue's leases and leaves the others alone")
    void forgettingOneQueueLeavesTheRest() {
        Session session = new Session();
        session.addLease(delivery("ORDERS", 1L));
        session.addLease(delivery("SHIPMENTS", 2L));

        session.forgetLeases("ORDERS");

        assertFalse(holds(session, "ORDERS", 1L));
        assertTrue(holds(session, "SHIPMENTS", 2L));
        assertEquals(1, session.leaseCount());
    }

    @Test
    @DisplayName("a session survives several threads using it at once")
    void concurrentUseDoesNotCorruptIt() throws Exception {
        // Not a hypothetical. Two of the broker's paths reach a session from a thread other than the
        // connection's own: a parked Get retried by whichever thread the arriving message woke, and
        // the in-memory half of a write that waited for the disk. Before this class was locked, both
        // were writing to plain collections while the connection's thread read them.
        //
        // A data race has no reliable symptom, so this does not try to catch one occurrence; it does
        // enough concurrent work that a broken implementation fails often -- a lost lease, a count
        // that does not add up, or a ConcurrentModificationException out of the disconnect path.
        int threads = 8;
        int perThread = 2_000;
        Session session = new Session();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CyclicBarrier start = new CyclicBarrier(threads);
        try {
            List<Callable<Void>> work = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                String queue = "Q" + t;
                work.add(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    for (int i = 0; i < perThread; i++) {
                        long id = i;
                        session.addLease(delivery(queue, id));
                        assertTrue(holds(session, queue, id),
                                "a lease must be visible to the thread that took it");
                        // Reads that walk the whole structure while the other threads change it.
                        session.leaseCount();
                        session.leases();
                        session.removeLease(delivery(queue, id));
                    }
                    return null;
                });
            }
            for (Future<Void> done : pool.invokeAll(work, 50, TimeUnit.SECONDS)) {
                done.get();
            }
        } finally {
            pool.shutdownNow();
        }

        assertEquals(0, session.leaseCount(),
                "every lease taken was given back, so none may be left behind");
        assertEquals(List.of(), session.leases());
    }

    @Test
    @DisplayName("a transaction resolved on one thread releases its leases while another works")
    void concurrentTransactionResolutionKeepsItsAccounting() throws Exception {
        // removeTransaction is compound: it forgets the transaction and then releases every lease
        // acknowledged inside it. A reader that saw half of that would believe a message was still
        // leased to a session that had let it go.
        int rounds = 2_000;
        Session session = new Session();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Void> other = pool.submit(() -> {
                for (int i = 0; i < rounds; i++) {
                    session.addLease(delivery("OTHER", i));
                    holds(session, "OTHER", i);
                    session.removeLease(delivery("OTHER", i));
                }
                return null;
            });
            for (int i = 0; i < rounds; i++) {
                long txn = i;
                session.addTransaction(txn);
                session.addLease(delivery("ORDERS", txn));
                session.addTransactionalAck(txn, delivery("ORDERS", txn));
                assertTrue(session.ownsTransaction(txn));

                session.removeTransaction(txn);

                assertFalse(session.ownsTransaction(txn), "the transaction is gone");
                assertFalse(holds(session, "ORDERS", txn),
                        "and so is the lease it had acknowledged");
            }
            other.get(50, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertEquals(0, session.leaseCount());
        assertEquals(List.of(), session.openTransactions());
    }
}
