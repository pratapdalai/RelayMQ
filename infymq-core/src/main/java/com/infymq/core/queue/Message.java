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
 * @param redeliveryCount how many consumers have said they tried this message and could not --
 *                        a rejection, a {@code modified} that blames the delivery, a negative
 *                        acknowledgement or a rolled back transaction. The count a queue's
 *                        {@code maxRedelivery} is measured against, because it is the one that
 *                        means the message itself is the problem
 * @param abandonedCount  how many deliveries of this message ended with nothing said about it at
 *                        all: the consumer's connection went, or its lease ran out, without any
 *                        outcome. Counted separately because the broker does not know whether such
 *                        a delivery was ever looked at -- a consumer with a thousand-message
 *                        prefetch loses its whole buffer when its socket drops, and calling that a
 *                        thousand failed attempts would dead-letter work nobody had touched. It is
 *                        still counted, because a consumer that crashes on the same message forever
 *                        must not keep its queue forever; the limit is just a much larger one
 */
public record Message(
        long id,
        String queue,
        byte priority,
        boolean persistent,
        long enqueueTime,
        long expiryTime,
        int redeliveryCount,
        int abandonedCount,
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
        if (abandonedCount < 0) {
            throw new IllegalArgumentException("abandonedCount must not be negative, got " + abandonedCount);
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

    /**
     * Whether this message has been delivered before, by any route and for any reason.
     *
     * <p>What a consumer needs in order to treat a delivery as possibly a duplicate, and what JMS's
     * {@code JMSRedelivered} means. Either count being non-zero says the message has been out
     * before, which is why both are here: a message returned by a dropped connection has been
     * delivered even though nobody failed at it.
     */
    public boolean isRedelivered() {
        return redeliveryCount > 0 || abandonedCount > 0;
    }

    /** Every delivery of this message so far that did not end in an acknowledgement. */
    public int deliveryAttempts() {
        return redeliveryCount + abandonedCount;
    }

    /** This message with its delivery-failure count advanced by one. */
    public Message withOneMoreRedelivery() {
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount + 1, abandonedCount, properties, body);
    }

    /**
     * This message with its abandonment count advanced by one.
     *
     * <p>For a delivery that came back with nothing said about it. The redelivery count is left
     * exactly where it was, because nobody reported a failure and the broker must not invent one.
     */
    public Message withOneMoreAbandonment() {
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount + 1, properties, body);
    }

    /** This message re-addressed to another queue, as happens when it is dead-lettered. */
    public Message movedTo(String targetQueue) {
        Map<String, String> annotated = new LinkedHashMap<>(properties);
        annotated.put("INFYMQ_SourceQueue", queue);
        annotated.put("INFYMQ_RedeliveryCount", Integer.toString(redeliveryCount));
        // Both counts, because which limit was reached is the first question an operator asks of a
        // message on a dead letter queue: consumers kept failing at it, or consumers kept vanishing
        // while holding it. Those have different causes and different fixes.
        annotated.put("INFYMQ_AbandonedCount", Integer.toString(abandonedCount));
        return new Message(id, targetQueue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, annotated, body);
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
                && abandonedCount == m.abandonedCount
                && queue.equals(m.queue)
                && properties.equals(m.properties)
                && Arrays.equals(body, m.body);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, properties, Arrays.hashCode(body));
    }

    @Override
    public String toString() {
        return "Message[id=" + id + ", queue=" + queue + ", priority=" + priority
                + ", persistent=" + persistent + ", redeliveries=" + redeliveryCount
                + ", abandoned=" + abandonedCount
                + ", bodyBytes=" + body.length + "]";
    }
}
