package com.infymq.core.queue;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A message as the broker holds it.
 *
 * <p>Immutable. The body and properties are defensively copied on construction and on access, so a
 * producer cannot mutate a message the broker has already accepted, and a consumer cannot mutate
 * one still queued for another consumer. For large bodies this copying is the obvious thing to
 * revisit, but correctness first: a shared mutable body would let one client corrupt another's
 * delivery.
 *
 * @param id              broker-assigned, unique within a queue manager and monotonically increasing
 * @param queue           the queue this message currently belongs to
 * @param priority        0 (lowest) to 9 (highest), following the convention MQ clients expect
 * @param persistent      whether this message is logged, and so survives a restart
 * @param enqueueTime     epoch millis at which the broker accepted it
 * @param expiryTime      epoch millis after which it must not be delivered, or {@link #NEVER_EXPIRES}
 * @param redeliveryCount how many delivery attempts have already failed or lapsed
 */
public record Message(
        long id,
        String queue,
        byte priority,
        boolean persistent,
        long enqueueTime,
        long expiryTime,
        int redeliveryCount,
        Map<String, String> properties,
        byte[] body) {

    /** Sentinel {@link #expiryTime} meaning the message is never discarded for age. */
    public static final long NEVER_EXPIRES = 0L;

    public static final byte MIN_PRIORITY = 0;
    public static final byte MAX_PRIORITY = 9;
    public static final byte DEFAULT_PRIORITY = 4;

    public Message {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(properties, "properties");
        Objects.requireNonNull(body, "body");
        if (priority < MIN_PRIORITY || priority > MAX_PRIORITY) {
            throw new IllegalArgumentException(
                    "priority must be " + MIN_PRIORITY + ".." + MAX_PRIORITY + ", got " + priority);
        }
        if (redeliveryCount < 0) {
            throw new IllegalArgumentException("redeliveryCount must not be negative, got " + redeliveryCount);
        }
        properties = Map.copyOf(properties);
        body = body.clone();
    }

    /** The body. A copy, so the caller may do as it likes with it. */
    @Override
    public byte[] body() {
        return body.clone();
    }

    /**
     * The body without copying, for internal read-only paths such as the log writer.
     * Callers must not retain or mutate the returned array.
     */
    public byte[] bodyNoCopy() {
        return body;
    }

    public int bodyLength() {
        return body.length;
    }

    public boolean isExpired(long nowMillis) {
        return expiryTime != NEVER_EXPIRES && nowMillis >= expiryTime;
    }

    /** This message with its delivery-failure count advanced by one. */
    public Message withOneMoreRedelivery() {
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount + 1, properties, body);
    }

    /** This message re-addressed to another queue, as happens when it is dead-lettered. */
    public Message movedTo(String targetQueue) {
        Map<String, String> annotated = new LinkedHashMap<>(properties);
        annotated.put("INFYMQ_SourceQueue", queue);
        annotated.put("INFYMQ_RedeliveryCount", Integer.toString(redeliveryCount));
        return new Message(id, targetQueue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, annotated, body);
    }

    // Records compare array components by reference, which would make two messages with identical
    // bodies unequal. Compared by value instead, so equality means what a caller would assume.

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof Message m
                && id == m.id
                && priority == m.priority
                && persistent == m.persistent
                && enqueueTime == m.enqueueTime
                && expiryTime == m.expiryTime
                && redeliveryCount == m.redeliveryCount
                && queue.equals(m.queue)
                && properties.equals(m.properties)
                && Arrays.equals(body, m.body);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, properties, Arrays.hashCode(body));
    }

    @Override
    public String toString() {
        return "Message[id=" + id + ", queue=" + queue + ", priority=" + priority
                + ", persistent=" + persistent + ", redeliveries=" + redeliveryCount
                + ", bodyBytes=" + body.length + "]";
    }
}
