package com.relaymq.client;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record a subscription listing is made of.
 *
 * <p>Worth its own tests because it is public: {@link RelayMqClient} normalises an absent selector
 * to null before building one, but nothing stops a caller constructing one for themselves, and
 * {@link SubscriptionStatistics#hasSelector()} is what they will ask. A convenience that is right
 * only for the values one producer happens to pass is not a convenience.
 */
class SubscriptionStatisticsTest {

    private static SubscriptionStatistics with(String selector) {
        return new SubscriptionStatistics("shipping", "orders/#", selector, true,
                "RelayMQ.SUB.shipping", 0, 0);
    }

    @Test
    @DisplayName("a selector is present when there is one")
    void aSelectorIsPresent() {
        assertTrue(with("amount > 1000").hasSelector());
    }

    @Test
    @DisplayName("no selector is no selector")
    void nullIsNoSelector() {
        assertFalse(with(null).hasSelector());
    }

    @Test
    @DisplayName("an empty selector is no selector either")
    void emptyIsNoSelector() {
        // The case the client cannot produce and a caller can. An empty string is not a selector
        // that matches nothing; it is a selector that was never written, and reading it as the
        // former would have a console display a filter nobody can see.
        assertFalse(with("").hasSelector());
    }
}
