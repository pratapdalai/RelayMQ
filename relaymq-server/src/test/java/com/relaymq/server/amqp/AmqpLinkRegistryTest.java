package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.core.QueueManager.Leased;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The map from a suspended link to the deliveries being kept for it.
 *
 * <p>Small and bounded on purpose. Everything here is about the two ways a suspension ends badly --
 * the hold running out, and too many links holding at once -- because those are what keep a feature
 * that deliberately withholds messages from other consumers from becoming a way to stop a queue.
 *
 * <p>Every method hands back the deliveries it dropped rather than dropping them silently. That is
 * the contract these tests spend most of their assertions on: a delivery this class forgets is a
 * message nobody would ever put back.
 */
class AmqpLinkRegistryTest {

    private static final String ORDERS = "ORDERS";
    private static final Duration HOLD = Duration.ofSeconds(60);
    private static final long NOW = 1_700_000_000_000L;

    private final AmqpLinkRegistry registry = new AmqpLinkRegistry();

    private static AmqpLinkRegistry.LinkId link(String container, String name) {
        return new AmqpLinkRegistry.LinkId("app", container, name, ORDERS);
    }

    private static AmqpLinkRegistry.HeldDelivery delivery(String tag, long messageId) {
        return new AmqpLinkRegistry.HeldDelivery(
                new Binary(tag.getBytes(StandardCharsets.UTF_8)), new Leased(ORDERS, messageId, 1));
    }

    @Test
    @DisplayName("a suspended link gets its own deliveries back")
    void resumeReturnsWhatWasHeld() {
        AmqpLinkRegistry.LinkId id = link("shipping", "orders-consumer");
        assertTrue(registry.suspend(id, List.of(delivery("a", 1), delivery("b", 2)), HOLD, NOW)
                .isEmpty(), "nothing was displaced");
        assertEquals(1, registry.suspendedLinkCount());

        List<AmqpLinkRegistry.HeldDelivery> resumed = registry.resume(id, NOW + 1_000);

        assertEquals(List.of(delivery("a", 1), delivery("b", 2)), resumed,
                "same deliveries, same tags, same order");
        assertEquals(0, registry.suspendedLinkCount(), "resuming takes the suspension away");
        assertTrue(registry.resume(id, NOW + 1_000).isEmpty(), "and it cannot be resumed twice");
    }

    @Test
    @DisplayName("links are told apart by container as well as by name")
    void linksAreKeyedByContainerAndName() {
        registry.suspend(link("shipping", "consumer"), List.of(delivery("a", 1)), HOLD, NOW);
        registry.suspend(link("billing", "consumer"), List.of(delivery("b", 2)), HOLD, NOW);

        assertEquals(2, registry.suspendedLinkCount(),
                "two containers may use the same link name, and often will");
        assertEquals(List.of(delivery("b", 2)), registry.resume(link("billing", "consumer"), NOW));
        assertEquals(List.of(delivery("a", 1)), registry.resume(link("shipping", "consumer"), NOW));
    }

    @Test
    @DisplayName("a link neither half of which is known is not a link")
    void aLinkIdNeedsBothHalves() {
        assertThrows(NullPointerException.class, () -> link(null, "consumer"));
        assertThrows(NullPointerException.class, () -> link("shipping", null));
    }

    @Test
    @DisplayName("a hold that has run out reports nothing, because the core has already let go")
    void anExpiredSuspensionIsNotResumed() {
        AmqpLinkRegistry.LinkId id = link("shipping", "consumer");
        registry.suspend(id, List.of(delivery("a", 1)), HOLD, NOW);

        // On the boundary, not past it. The core reclaims a lease whose deadline has arrived, so
        // reporting the delivery here would have the client wait for something already requeued.
        assertTrue(registry.resume(id, NOW + HOLD.toMillis()).isEmpty());
        assertEquals(0, registry.suspendedLinkCount(),
                "a suspension that has run out is gone whether or not anyone asked for it");
    }

    @Test
    @DisplayName("a sweep hands back what ran out and leaves what has not")
    void sweepReturnsOnlyWhatExpired() {
        registry.suspend(link("a", "short"), List.of(delivery("s", 1)), Duration.ofSeconds(10), NOW);
        registry.suspend(link("b", "long"), List.of(delivery("l", 2)), Duration.ofMinutes(10), NOW);

        assertTrue(registry.sweep(NOW + 5_000).isEmpty(), "neither has run out yet");

        List<AmqpLinkRegistry.HeldDelivery> expired = registry.sweep(NOW + 20_000);

        assertEquals(List.of(delivery("s", 1)), expired,
                "the caller has to put these back; nothing else will");
        assertEquals(1, registry.suspendedLinkCount());
        assertEquals(List.of(delivery("l", 2)), registry.resume(link("b", "long"), NOW + 20_000));
    }

    @Test
    @DisplayName("forgetting a link hands back what it was holding")
    void forgetReturnsTheDeliveries() {
        AmqpLinkRegistry.LinkId id = link("shipping", "consumer");
        registry.suspend(id, List.of(delivery("a", 1)), HOLD, NOW);

        assertEquals(List.of(delivery("a", 1)), registry.forget(id),
                "a link closed for good leaves messages that must go back on the queue");
        assertEquals(0, registry.suspendedLinkCount());
        assertTrue(registry.forget(id).isEmpty(), "forgetting what is not there is not an error");
        assertTrue(registry.forget(link("nobody", "nothing")).isEmpty());
    }

    @Test
    @DisplayName("suspending a link twice gives up the first suspension's deliveries")
    void aSecondSuspensionDisplacesTheFirst() {
        AmqpLinkRegistry.LinkId id = link("shipping", "consumer");
        registry.suspend(id, List.of(delivery("first", 1)), HOLD, NOW);

        // The same container reattached this link name and then dropped again. Whatever the first
        // suspension was holding can never be asked for now -- the second attach already reported
        // what it is holding -- so it is handed back to be requeued.
        List<AmqpLinkRegistry.HeldDelivery> displaced =
                registry.suspend(id, List.of(delivery("second", 2)), HOLD, NOW + 1_000);

        assertEquals(List.of(delivery("first", 1)), displaced);
        assertEquals(1, registry.suspendedLinkCount());
        assertEquals(List.of(delivery("second", 2)), registry.resume(id, NOW + 2_000));
    }

    @Test
    @DisplayName("suspending nothing still clears what the link had")
    void suspendingAnEmptyListIsNotASuspension() {
        AmqpLinkRegistry.LinkId id = link("shipping", "consumer");
        registry.suspend(id, List.of(delivery("a", 1)), HOLD, NOW);

        List<AmqpLinkRegistry.HeldDelivery> displaced =
                registry.suspend(id, List.of(), HOLD, NOW + 1_000);

        assertEquals(List.of(delivery("a", 1)), displaced);
        assertEquals(0, registry.suspendedLinkCount(),
                "a link holding nothing takes up no room: there is nothing to come back for");
    }

    @Test
    @DisplayName("past the limit the oldest suspension is given up")
    void theLimitEvictsTheOldest() {
        for (int i = 0; i < AmqpLinkRegistry.MAX_SUSPENDED_LINKS; i++) {
            assertTrue(registry.suspend(link("c" + i, "consumer"),
                    List.of(delivery("t" + i, i)), HOLD, NOW).isEmpty());
        }
        assertEquals(AmqpLinkRegistry.MAX_SUSPENDED_LINKS, registry.suspendedLinkCount());

        List<AmqpLinkRegistry.HeldDelivery> displaced = registry.suspend(
                link("newcomer", "consumer"), List.of(delivery("new", 9_999)), HOLD, NOW);

        assertEquals(List.of(delivery("t0", 0)), displaced,
                "the link that has been waiting longest is the one that loses its place");
        assertEquals(AmqpLinkRegistry.MAX_SUSPENDED_LINKS, registry.suspendedLinkCount(),
                "the limit is a limit, not a starting point");
        assertTrue(registry.resume(link("c0", "consumer"), NOW).isEmpty(),
                "and the evicted link finds nothing when it comes back");
        assertEquals(List.of(delivery("new", 9_999)),
                registry.resume(link("newcomer", "consumer"), NOW),
                "the link that arrived is the one that is kept, not the one that left");
    }
}
