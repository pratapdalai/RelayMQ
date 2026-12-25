package com.infymq.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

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
class SessionTest {

    @Test
    @DisplayName("a lease is remembered against its queue, not against the broker at large")
    void aLeaseBelongsToItsQueue() {
        Session session = new Session();
        session.addLease("ORDERS", 5L);

        assertTrue(session.holdsLease("ORDERS", 5L));
        assertFalse(session.holdsLease("SHIPMENTS", 5L),
                "a lease on one queue must not vouch for the same id on another");
        assertFalse(session.holdsLease("ORDERS", 6L));
    }

    @Test
    @DisplayName("a session holds nothing it was never handed, and nothing it has given back")
    void holdsOnlyWhatItWasHanded() {
        Session session = new Session();
        assertFalse(session.holdsLease("ORDERS", 1L), "a fresh session holds nothing");

        session.addLease("ORDERS", 1L);
        session.removeLease("ORDERS", 1L);
        assertFalse(session.holdsLease("ORDERS", 1L), "a settled message is no longer held");
        assertEquals(0, session.leaseCount());
    }

    @Test
    @DisplayName("a purge or delete drops that queue's leases and leaves the others alone")
    void forgettingOneQueueLeavesTheRest() {
        Session session = new Session();
        session.addLease("ORDERS", 1L);
        session.addLease("SHIPMENTS", 2L);

        session.forgetLeases("ORDERS");

        assertFalse(session.holdsLease("ORDERS", 1L));
        assertTrue(session.holdsLease("SHIPMENTS", 2L));
        assertEquals(1, session.leaseCount());
    }
}
