package com.relaymq.core.queue;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Recently used message bodies, bounded by their total size.
 *
 * <h2>Why this exists rather than a body on every queued message</h2>
 *
 * <p>A persistent message's body is in the log before the producer is told the put succeeded. The
 * copy this broker used to keep on the heap for as long as the message sat undelivered was a second
 * copy of something already durable, and it is what put a ceiling on how deep a queue could get: a
 * backlog nobody drained was a backlog that eventually exhausted the heap, whatever the disk had
 * room for.
 *
 * <p>So the queues hold no logged bodies at all, and this sits in front of the log. It is an
 * accelerator and nothing more. Everything it holds can be read back from the log at any time, so
 * dropping an entry is always safe, and nothing that decides what the broker does may consult it:
 * if this class were deleted the broker would be slower and would behave identically. That is the
 * property that makes a cache safe to have on a path that must not lose messages.
 *
 * <h2>What it buys</h2>
 *
 * <p>The ordinary case is a queue that drains: a message is put and taken moments later, so the
 * body is still here and the delivery costs nothing. The case it does not help is the deep backlog
 * -- a million messages put before anything is consumed -- which is exactly the case that used to
 * run out of memory, and which now pays a read per delivery instead. Paying for the pathological
 * case and not for the ordinary one is the whole point.
 *
 * <p>Least recently used is evicted first, which suits delivery order: the oldest message on a
 * queue is both the next to go out and the first to have been admitted. A queue drained in order
 * therefore finds its bodies here even while the cache is far smaller than the backlog.
 *
 * <p>Not thread safe. The queue manager holds its lock across every call.
 */
public final class BodyCache {

    /** What a broker holds by default: enough for a working set, far short of a deep backlog. */
    public static final long DEFAULT_MAX_BYTES = 64L * 1024 * 1024;

    /**
     * A body larger than this fraction of the budget is not admitted at all.
     *
     * <p>Without it, one message a quarter of the budget wide would evict a great many ordinary
     * ones to sit in a cache that may never be read, and a handful of them would evict everything.
     * A large body is also the case where the read costs least relative to the message: the record
     * is mostly payload, so there is little overhead to amortise.
     */
    private static final int ADMISSION_DIVISOR = 8;

    private final long maxBytes;
    private final Map<Long, byte[]> bodies = new LinkedHashMap<>(256, 0.75f, true);

    private long bytes;
    private long hits;
    private long misses;
    private long evictions;

    public BodyCache(long maxBytes) {
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must not be negative, got " + maxBytes);
        }
        this.maxBytes = maxBytes;
    }

    /**
     * Offers a body for keeping. Declining is always allowed and never reported.
     *
     * <p>Admitted on the way in rather than on the way out, so that a put followed by a get finds
     * the body here. That is the common case and the one worth the memory.
     */
    public void offer(long messageId, byte[] body) {
        if (body == null || body.length > maxBytes / ADMISSION_DIVISOR) {
            return;
        }
        byte[] replaced = bodies.put(messageId, body);
        if (replaced != null) {
            bytes -= replaced.length;
        }
        bytes += body.length;
        evictDownToBudget();
    }

    /**
     * The body, if it is still here. A miss is not a failure: the caller reads the log instead.
     *
     * <p>The array itself, not a copy. Every caller here hands it to {@link Message#withBody}, which
     * copies, so the cached array is never the one that escapes.
     */
    public byte[] get(long messageId) {
        byte[] body = bodies.get(messageId);
        if (body == null) {
            misses++;
        } else {
            hits++;
        }
        return body;
    }

    /**
     * Drops a message's body, for a message that has gone for good.
     *
     * <p>An acknowledged message's body will never be read again, and leaving it to age out would
     * spend the budget on messages that no longer exist -- on a queue that drains quickly, most of
     * the budget. Not required for correctness, only for the cache being worth its size.
     */
    public void forget(long messageId) {
        byte[] removed = bodies.remove(messageId);
        if (removed != null) {
            bytes -= removed.length;
        }
    }

    /** Empties the cache, for a purge, a delete, or a log the broker is about to re-read. */
    public void clear() {
        bodies.clear();
        bytes = 0;
    }

    private void evictDownToBudget() {
        Iterator<Map.Entry<Long, byte[]>> oldest = bodies.entrySet().iterator();
        while (bytes > maxBytes && oldest.hasNext()) {
            Map.Entry<Long, byte[]> entry = oldest.next();
            bytes -= entry.getValue().length;
            oldest.remove();
            evictions++;
        }
    }

    public long maxBytes() {
        return maxBytes;
    }

    public long bytes() {
        return bytes;
    }

    public int size() {
        return bodies.size();
    }

    public long hits() {
        return hits;
    }

    public long misses() {
        return misses;
    }

    public long evictions() {
        return evictions;
    }
}
