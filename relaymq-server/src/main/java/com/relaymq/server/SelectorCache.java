package com.relaymq.server;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.selector.SelectorException;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Compiled selectors, kept so that a polling consumer parses its selector once rather than once a
 * message.
 *
 * <p>A selector arrives as text on every {@code Get}, because the protocol is deliberately stateless
 * about consumers: a get says everything about itself, so a client that reconnects needs no
 * re-establishment and a broker needs no per-consumer state to lose. The cost of that is the same
 * string arriving thousands of times a second, and parsing is far dearer than matching.
 *
 * <h2>Why bounded, and why this bound</h2>
 *
 * <p>The keys are text a client chose, so an unbounded cache is a client-controlled allocation: a
 * loop sending {@code n = 1}, {@code n = 2}, {@code n = 3} would fill the heap. The bound makes the
 * worst case a cache that never hits, which costs what no cache at all would cost.
 *
 * <p>Least-recently-used, because the access pattern is a handful of distinct selectors used over and
 * over -- one per consumer -- and LRU keeps exactly those. Not thread safe; the caller holds a lock.
 */
final class SelectorCache {

    /**
     * How many compiled selectors to keep.
     *
     * <p>Generous next to the number of consumers a broker has, and small next to the heap: a
     * compiled selector is a short tree. The point of the number is that there is one.
     */
    static final int DEFAULT_CAPACITY = 256;

    private final int capacity;
    private final Map<String, Selector> compiled;

    SelectorCache() {
        this(DEFAULT_CAPACITY);
    }

    SelectorCache(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be at least 1, got " + capacity);
        }
        this.capacity = capacity;
        this.compiled = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Selector> eldest) {
                return size() > SelectorCache.this.capacity;
            }
        };
    }

    /**
     * The compiled form of this selector text.
     *
     * <p>A parse failure is not cached. Failures are rare, cheap to repeat, and caching them would
     * let a client fill the cache with rubbish as easily as with selectors -- which is the thing the
     * bound exists to prevent.
     *
     * @throws SelectorException if the text cannot be parsed
     */
    Selector get(String text) {
        if (text == null || text.isEmpty()) {
            return Selector.ALL;
        }
        Selector hit = compiled.get(text);
        if (hit != null) {
            return hit;
        }
        Selector parsed = Selector.parse(text);
        compiled.put(text, parsed);
        return parsed;
    }

    int size() {
        return compiled.size();
    }
}
