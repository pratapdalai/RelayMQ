package com.relaymq.client;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The backoff arithmetic, which is easier to get subtly wrong than it looks. */
class ReconnectPolicyTest {

    @Test
    @DisplayName("backoff grows by the multiplier and then stops at the ceiling")
    void backoffGrowsThenCaps() {
        ReconnectPolicy policy = new ReconnectPolicy(true, ReconnectPolicy.UNLIMITED,
                Duration.ofMillis(100), Duration.ofSeconds(30), 2.0);

        assertEquals(Duration.ofMillis(100), policy.backoffFor(1));
        assertEquals(Duration.ofMillis(200), policy.backoffFor(2));
        assertEquals(Duration.ofMillis(400), policy.backoffFor(3));
        assertEquals(Duration.ofMillis(800), policy.backoffFor(4));
        assertEquals(Duration.ofSeconds(30), policy.backoffFor(20),
                "the ceiling is what stops a fleet of clients becoming a thundering herd");
        assertEquals(Duration.ofSeconds(30), policy.backoffFor(1000),
                "and it must hold however many attempts have been made");
    }

    @Test
    @DisplayName("an enormous attempt count does not overflow into a tiny backoff")
    void doesNotOverflow() {
        ReconnectPolicy policy = ReconnectPolicy.defaultPolicy();

        assertEquals(policy.maxBackoff(), policy.backoffFor(Integer.MAX_VALUE));
    }

    @Test
    @DisplayName("a limited policy stops after its last attempt")
    void stopsAfterMaxAttempts() {
        ReconnectPolicy policy = new ReconnectPolicy(true, 3,
                Duration.ofMillis(10), Duration.ofMillis(100), 2.0);

        assertTrue(policy.shouldRetry(0));
        assertTrue(policy.shouldRetry(2));
        assertFalse(policy.shouldRetry(3));
        assertFalse(policy.shouldRetry(4));
    }

    @Test
    @DisplayName("an unlimited policy never stops")
    void unlimitedNeverStops() {
        assertTrue(ReconnectPolicy.defaultPolicy().shouldRetry(1_000_000));
    }

    @Test
    @DisplayName("a disabled policy never retries")
    void disabledNeverRetries() {
        assertFalse(ReconnectPolicy.none().shouldRetry(0));
    }

    @Test
    @DisplayName("a multiplier below one is refused, since it would shrink the backoff")
    void refusesShrinkingMultiplier() {
        assertThrows(IllegalArgumentException.class, () -> new ReconnectPolicy(
                true, 3, Duration.ofMillis(10), Duration.ofMillis(100), 0.5));
    }

    @Test
    @DisplayName("a ceiling below the starting backoff is refused")
    void refusesCeilingBelowFloor() {
        assertThrows(IllegalArgumentException.class, () -> new ReconnectPolicy(
                true, 3, Duration.ofSeconds(10), Duration.ofSeconds(1), 2.0));
    }

    @Test
    @DisplayName("a disabled policy accepts values that would be nonsense if it were enabled")
    void disabledPolicySkipsValidation() {
        ReconnectPolicy.none();
        new ReconnectPolicy(false, 0, Duration.ZERO, Duration.ZERO, 0.0);
    }
}
