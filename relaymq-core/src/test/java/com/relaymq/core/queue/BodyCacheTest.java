package com.relaymq.core.queue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The body cache's own promises, which are deliberately few.
 *
 * <p>It may forget anything at any time without telling anybody, so almost nothing here is about
 * what it keeps. What it must not do is exceed its budget, hand back the wrong body, or keep
 * charging for a body it has let go -- a leak in the accounting would be a cache that shrinks to
 * nothing while reporting itself full.
 */
class BodyCacheTest {

    private static byte[] body(int size) {
        byte[] bytes = new byte[size];
        java.util.Arrays.fill(bytes, (byte) size);
        return bytes;
    }

    @Test
    @DisplayName("a body offered and not yet pushed out comes back")
    void keepsWhatItIsGiven() {
        BodyCache cache = new BodyCache(1024);
        cache.offer(1L, body(16));

        assertArrayEquals(body(16), cache.get(1L));
        assertEquals(1, cache.hits());
        assertEquals(16, cache.bytes());
    }

    @Test
    @DisplayName("a miss is reported as a miss, not as an empty body")
    void missesAreNull() {
        BodyCache cache = new BodyCache(1024);

        assertNull(cache.get(99L), "a caller must be able to tell 'not here' from 'empty'");
        assertEquals(1, cache.misses());
    }

    @Test
    @DisplayName("the budget is never exceeded, however much is offered")
    void staysInsideItsBudget() {
        BodyCache cache = new BodyCache(1000);
        for (int i = 1; i <= 100; i++) {
            cache.offer(i, body(100));
            assertTrue(cache.bytes() <= 1000,
                    "over budget after " + i + " offers: " + cache.bytes());
        }
        assertTrue(cache.evictions() > 0);
    }

    @Test
    @DisplayName("the oldest use goes first, so a queue drained in order keeps finding its bodies")
    void evictsLeastRecentlyUsed() {
        // Exactly full at eight, because a body has to be small against the budget to be admitted
        // at all -- one message may not be allowed to clear the cache.
        BodyCache cache = new BodyCache(800);
        for (int id = 1; id <= 8; id++) {
            cache.offer(id, body(100));
        }
        assertEquals(800, cache.bytes(), "all eight should have been admitted");

        // Touching 1 makes 2 the oldest use, so the next admission should take 2 and not 1.
        cache.get(1L);
        cache.offer(9L, body(100));

        assertNull(cache.get(2L), "the least recently used body should have gone");
        assertArrayEquals(body(100), cache.get(1L), "the one just used should have stayed");
    }

    @Test
    @DisplayName("a body too large for the budget to be worth spending is not admitted")
    void refusesBodiesThatWouldEvictEverything() {
        BodyCache cache = new BodyCache(1000);
        cache.offer(1L, body(100));

        cache.offer(2L, body(900));

        assertNull(cache.get(2L), "one body must not be allowed to clear the cache");
        assertArrayEquals(body(100), cache.get(1L), "and must not have cleared it on the way");
    }

    @Test
    @DisplayName("forgetting a body stops it being charged for")
    void forgettingReleasesTheBytes() {
        BodyCache cache = new BodyCache(1024);
        cache.offer(1L, body(64));
        cache.forget(1L);

        assertEquals(0, cache.bytes(), "a forgotten body must not still be charged for");
        assertEquals(0, cache.size());
        assertNull(cache.get(1L));
        // Forgetting what is not there is ordinary: a non-persistent message was never offered.
        cache.forget(1L);
        assertEquals(0, cache.bytes());
    }

    @Test
    @DisplayName("offering the same message twice is charged once")
    void replacingABodyDoesNotDoubleCount() {
        BodyCache cache = new BodyCache(1024);
        cache.offer(1L, body(64));
        cache.offer(1L, body(64));

        assertEquals(64, cache.bytes(), "the second offer replaced the first, it did not add to it");
        assertEquals(1, cache.size());
    }

    @Test
    @DisplayName("a cache of no size holds nothing and still answers")
    void zeroBudgetHoldsNothing() {
        BodyCache cache = new BodyCache(0);
        cache.offer(1L, body(8));

        assertNull(cache.get(1L));
        assertEquals(0, cache.bytes());
    }

    @Test
    @DisplayName("a negative budget is a mistake worth refusing")
    void refusesANegativeBudget() {
        assertThrows(IllegalArgumentException.class, () -> new BodyCache(-1));
    }

    @Test
    @DisplayName("clearing empties it and stops the charge")
    void clearingEmptiesIt() {
        BodyCache cache = new BodyCache(1024);
        cache.offer(1L, body(64));
        cache.offer(2L, body(64));

        cache.clear();

        assertEquals(0, cache.bytes());
        assertEquals(0, cache.size());
    }
}
