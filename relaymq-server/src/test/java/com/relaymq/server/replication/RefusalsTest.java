package com.relaymq.server.replication;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RefusalsTest {

    private final AtomicLong now = new AtomicLong(-5);
    private final Refusals refusals = new Refusals(now::get);

    @Test
    @DisplayName("a refusal is news once, and again when a minute has passed")
    void isNewsOnceAMinute() {
        assertTrue(refusals.isNews("broker-2", "too old"));
        assertFalse(refusals.isNews("broker-2", "too old"));
        now.addAndGet(Refusals.REPEAT_NANOS - 1);
        assertFalse(refusals.isNews("broker-2", "too old"));
        now.addAndGet(1);
        assertTrue(refusals.isNews("broker-2", "too old"));
        assertFalse(refusals.isNews("broker-2", "too old"), "and the minute starts again");
    }

    @Test
    @DisplayName("another reason, or another broker, is news at once")
    void aDifferentRefusalIsNews() {
        assertTrue(refusals.isNews("broker-2", "too old"));
        assertTrue(refusals.isNews("broker-3", "too old"));
        assertTrue(refusals.isNews("broker-2", "not permitted"));
        assertFalse(refusals.isNews("broker-3", "too old"));
        assertEquals("not permitted", refusals.of("broker-2"));
    }

    @Test
    @DisplayName("a refusal that was put right is news if it happens again")
    void aForgottenRefusalIsNewsAgain() {
        refusals.isNews("broker-2", "too old");
        refusals.isNews("broker-3", "too old");
        refusals.forget("broker-2");
        assertNull(refusals.of("broker-2"));
        assertTrue(refusals.isNews("broker-2", "too old"));

        refusals.forgetAll();
        assertNull(refusals.of("broker-3"));
    }
}
