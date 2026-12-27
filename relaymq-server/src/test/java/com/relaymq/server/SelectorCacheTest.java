package com.relaymq.server;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.selector.SelectorException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The compiled-selector cache: that it reuses, that it is bounded, and what it will not keep. */
class SelectorCacheTest {

    @Test
    @DisplayName("the same selector text compiles once")
    void reusesACompiledSelector() {
        SelectorCache cache = new SelectorCache();

        Selector first = cache.get("region = 'EU'");
        Selector again = cache.get("region = 'EU'");

        // The same object, not merely an equal one: a polling consumer sends this string thousands
        // of times a second and parsing is the expensive half.
        assertSame(first, again);
        assertEquals(1, cache.size());
    }

    @Test
    @DisplayName("no selector needs no entry")
    void blankIsNotCached() {
        SelectorCache cache = new SelectorCache();

        assertSame(Selector.ALL, cache.get(null));
        assertSame(Selector.ALL, cache.get(""));
        assertEquals(0, cache.size(), "the selector that matches everything is a constant");
    }

    @Test
    @DisplayName("the cache is bounded, because its keys are text a client chose")
    void isBounded() {
        SelectorCache cache = new SelectorCache(4);

        for (int i = 0; i < 100; i++) {
            cache.get("n = " + i);
        }

        // Without a bound this loop is a client-controlled allocation. With one, the worst case is a
        // cache that never hits, which costs what having no cache would cost.
        assertEquals(4, cache.size());
    }

    @Test
    @DisplayName("the least recently used entry is the one dropped")
    void evictsLeastRecentlyUsed() {
        SelectorCache cache = new SelectorCache(2);

        Selector kept = cache.get("a = 1");
        cache.get("b = 2");
        cache.get("a = 1");     // touching it makes b the eldest
        cache.get("c = 3");     // evicts b

        assertEquals(2, cache.size());
        assertSame(kept, cache.get("a = 1"), "the selector in use should have survived");
    }

    @Test
    @DisplayName("a selector that will not parse is refused and not remembered")
    void failuresAreNotCached() {
        SelectorCache cache = new SelectorCache(2);

        assertThrows(SelectorException.class, () -> cache.get("n ="));
        assertThrows(SelectorException.class, () -> cache.get("m ="));
        assertThrows(SelectorException.class, () -> cache.get("o ="));

        // Caching failures would let a client fill the cache with rubbish as easily as with
        // selectors, which is the thing the bound exists to prevent.
        assertEquals(0, cache.size());
    }

    @Test
    @DisplayName("a capacity below one is refused")
    void capacityMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> new SelectorCache(0));
        assertThrows(IllegalArgumentException.class, () -> new SelectorCache(-1));
    }

    @Test
    @DisplayName("a cache of one still works, which is the smallest it may be")
    void capacityOfOne() {
        SelectorCache cache = new SelectorCache(1);

        Selector first = cache.get("a = 1");
        assertSame(first, cache.get("a = 1"));
        cache.get("b = 2");

        assertEquals(1, cache.size());
    }

    @Test
    @DisplayName("the default capacity is generous next to the consumers a broker has")
    void defaultCapacityIsStated() {
        assertTrue(SelectorCache.DEFAULT_CAPACITY >= 64,
                "the point of the number is that there is one, but it should not bind in practice");

        SelectorCache cache = new SelectorCache();
        for (int i = 0; i < SelectorCache.DEFAULT_CAPACITY * 2; i++) {
            cache.get("n = " + i);
        }

        assertEquals(SelectorCache.DEFAULT_CAPACITY, cache.size(),
                "the default must bind like any other capacity");
    }
}
