package com.relaymq.core.queue;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.wal.WriteAheadLog;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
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
 * <h2>Where the body is</h2>
 *
 * <p>A persistent message's body is written to the log before the producer is told the put
 * succeeded, so the log already holds it. Keeping a second copy on the heap for as long as the
 * message is undelivered is what bounded how deep a queue could get, and it bought nothing: the
 * authoritative copy is the one on disk. So a message may be holding its body or may be holding
 * only {@link #bodyLocation}, which says where in the log to read it from.
 *
 * <p>Which of the two it is, is not this class's decision and not visible to anybody outside the
 * queue manager: a message handed to a caller always has its body. Ask {@link #hasResidentBody}
 * before {@link #body}, or be certain the manager materialised it -- {@link #body} on a message
 * whose body is in the log throws rather than returning something wrong.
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
 * @param body            the body, or {@code null} when it is in the log and {@code bodyLocation}
 *                        says where
 * @param bodyLocation    where the log record carrying this message's body sits, or {@code null}
 *                        for a message whose body cannot be read back -- one on a non-persistent
 *                        queue, which was never written down, or one not yet logged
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
        Map<String, PropertyValue> properties,
        byte[] body,
        WriteAheadLog.Location bodyLocation) {

    /**
     * A message holding its own body and nothing to read it back from.
     *
     * <p>Every message starts like this: a put has the bytes in hand, and the log location does not
     * exist until the record is written. A non-persistent message stays like this for life.
     */
    public Message(long id, String queue, byte priority, boolean persistent, long enqueueTime,
                   long expiryTime, int redeliveryCount, int abandonedCount,
                   Map<String, PropertyValue> properties, byte[] body) {
        this(id, queue, priority, persistent, enqueueTime, expiryTime, redeliveryCount,
                abandonedCount, properties, body, null);
    }

    /** Sentinel {@link #expiryTime} meaning the message is never discarded for age. */
    public static final long NEVER_EXPIRES = 0L;

    /**
     * The property that says which queue a dead-lettered message came from.
     *
     * <p>Only the broker's to say. One in a message that a client sends is dropped. This is what
     * {@code QueueManager.requeue} goes by, so a client that may write to a dead letter queue could
     * otherwise have the broker write to any queue it liked. And it is what has the counts beside it
     * believed, which would give a message more attempts than its queue allows.
     */
    public static final String SOURCE_QUEUE = "RELAYMQ_SourceQueue";

    private static final String REDELIVERIES_WHEN_MOVED = "RELAYMQ_RedeliveryCount";
    private static final String ABANDONMENTS_WHEN_MOVED = "RELAYMQ_AbandonedCount";

    /**
     * The id of a message that has not been given one.
     *
     * <p>Only a publication being routed has this: it is a real message with real properties, being
     * asked which subscriptions want it, before any of the copies it will become has an id. Ids
     * start at one, so zero is free to mean "not yet".
     */
    public static final long UNASSIGNED_ID = 0L;

    public static final byte MIN_PRIORITY = 0;
    public static final byte MAX_PRIORITY = 9;
    public static final byte DEFAULT_PRIORITY = 4;

    public Message {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(properties, "properties");
        if (body == null && bodyLocation == null) {
            throw new IllegalArgumentException("message " + id + " on " + queue
                    + " has neither a body nor anywhere to read one from");
        }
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
        body = body == null ? null : body.clone();
    }

    /** Whether the body is on the heap, as opposed to being in the log and nowhere else. */
    public boolean hasResidentBody() {
        return body != null;
    }

    /** The body. A copy, so the caller may do as it likes with it. */
    @Override
    public byte[] body() {
        return requireResident().clone();
    }

    /**
     * The body without copying, for internal read-only paths such as the log writer.
     * Callers must not retain or mutate the returned array.
     */
    public byte[] bodyNoCopy() {
        return requireResident();
    }

    public int bodyLength() {
        return requireResident().length;
    }

    private byte[] requireResident() {
        if (body == null) {
            throw new IllegalStateException("the body of message " + id + " on " + queue
                    + " is in the log at " + bodyLocation + " and not on the heap;"
                    + " the queue manager materialises a message before handing it to anybody,"
                    + " so reaching here means one was taken from a queue and used directly");
        }
        return body;
    }

    /**
     * This message with its body in hand, having been read back from the log.
     *
     * <p>The location is kept: a materialised message may be evicted again, and having been read
     * once does not make the log copy any less authoritative.
     */
    public Message withBody(byte[] loaded) {
        Objects.requireNonNull(loaded, "loaded");
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, properties, loaded, bodyLocation);
    }

    /**
     * This message with its body dropped, to be read from the log when it is next needed.
     *
     * @throws IllegalStateException if there is nowhere to read it back from, which would make this
     *                               message loss rather than eviction
     */
    public Message withoutBody() {
        if (bodyLocation == null) {
            throw new IllegalStateException("message " + id + " on " + queue
                    + " has no log record to read its body back from, so dropping it would lose it");
        }
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, properties, null, bodyLocation);
    }

    /** This message with the log location its body was just written to. */
    public Message at(WriteAheadLog.Location location) {
        Objects.requireNonNull(location, "location");
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, properties, body, location);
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
                redeliveryCount + 1, abandonedCount, properties, body, bodyLocation);
    }

    /**
     * This message with its abandonment count advanced by one.
     *
     * <p>For a delivery that came back with nothing said about it. The redelivery count is left
     * exactly where it was, because nobody reported a failure and the broker must not invent one.
     */
    public Message withOneMoreAbandonment() {
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount + 1, properties, body, bodyLocation);
    }

    /**
     * This message with the counts the log says it has, and everything else left alone.
     *
     * <p>For recovery, which meets a message's put record and its returns as separate records and
     * has to re-seat the one with the other. Everything else is left alone deliberately, the body's
     * whereabouts included: a replayed return says what happened to a delivery, not where the
     * message is kept.
     */
    public Message withCountsInLog(int redeliveries, int abandonments) {
        return new Message(id, queue, priority, persistent, enqueueTime, expiryTime,
                sinceTheStart(redeliveries, REDELIVERIES_WHEN_MOVED),
                sinceTheStart(abandonments, ABANDONMENTS_WHEN_MOVED), properties, body, bodyLocation);
    }

    /**
     * A count from the log that is less than the message arrived with was begun again at its arrival. Up to
     * 0.3.4 the abandonments were, and both were for a copy that a client had put back.
     */
    private int sinceTheStart(int count, String property) {
        int whenMoved = countWhenMoved(property);
        return count < whenMoved ? whenMoved + count : count;
    }

    /**
     * A copy of this message for one subscription's queue, with its own id.
     *
     * <p>A publication becomes one message per matching subscription, and each of those is a message
     * in its own right: it has its own id, its own queue, and from the moment it exists its own
     * acknowledgement state and redelivery counts. Two subscribers to the same topic can fail at
     * "the same" message a different number of times, and each one's count is about its own copy.
     *
     * <p>The body is not duplicated on the persistent path. The copy keeps {@code bodyLocation},
     * which points at the one publication record holding the body, so a publication to five durable
     * subscriptions writes the body once and the five copies all read it back from there. That is
     * also why the topic and the subscription are recorded as properties rather than inferred: a
     * subscriber whose filter holds a wildcard has to be able to tell which topic this message was
     * actually published to, and its own queue's name does not say.
     *
     * @param newId        the copy's own message id
     * @param subscription the subscription whose queue it goes on
     * @param topic        the topic it was published to
     */
    public Message copyForSubscription(long newId, String subscription, String topic) {
        Map<String, PropertyValue> annotated = new LinkedHashMap<>(properties);
        annotated.put("RELAYMQ_Topic", PropertyValue.of(topic));
        annotated.put("RELAYMQ_Subscription", PropertyValue.of(subscription));
        return new Message(newId, com.relaymq.core.topic.Subscription.queueNameOf(subscription),
                priority, persistent, enqueueTime, expiryTime, redeliveryCount, abandonedCount,
                annotated, body, bodyLocation);
    }

    /** This message re-addressed to another queue, as happens when it is dead-lettered. */
    public Message movedTo(String targetQueue) {
        Map<String, PropertyValue> annotated = new LinkedHashMap<>(properties);
        annotated.put(SOURCE_QUEUE, PropertyValue.of(queue));
        annotated.put(REDELIVERIES_WHEN_MOVED, PropertyValue.of(redeliveryCount));
        // Both counts, because which limit was reached is the first question an operator asks of a
        // message on a dead letter queue: consumers kept failing at it, or consumers kept vanishing
        // while holding it. Those have different causes and different fixes.
        annotated.put(ABANDONMENTS_WHEN_MOVED, PropertyValue.of(abandonedCount));
        // The location is deliberately not carried over. The body is about to be written again,
        // under the dead letter queue's name, and the old record is about to be acknowledged away:
        // pointing at it would be pointing at a record that is no longer this message's.
        return new Message(id, targetQueue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, annotated, body, null);
    }

    /**
     * This message on its way back from a dead letter queue, with nothing left on it to say that it was
     * ever there: a new start, with every attempt still to come.
     *
     * <p>It keeps its id and the time it was first put, so it takes its old place in the queue.
     *
     * @param persistent whether the queue it goes to is
     */
    public Message requeuedTo(String targetQueue, boolean persistent) {
        Map<String, PropertyValue> cleaned = new LinkedHashMap<>(properties);
        cleaned.keySet().removeAll(
                List.of(SOURCE_QUEUE, REDELIVERIES_WHEN_MOVED, ABANDONMENTS_WHEN_MOVED));
        return new Message(id, targetQueue, priority, persistent, enqueueTime, expiryTime, 0, 0,
                cleaned, body, null);
    }

    /** The queue this was dead-lettered from, or null if it was not. */
    public String sourceQueue() {
        return properties.get(SOURCE_QUEUE) instanceof PropertyValue.StringValue source
                ? source.value() : null;
    }

    /** How often a consumer has reported failure since this reached the queue it is on. */
    public int redeliveriesHere() {
        return redeliveryCount - countWhenMoved(REDELIVERIES_WHEN_MOVED);
    }

    /** How often a delivery has ended with nothing said since this reached the queue it is on. */
    public int abandonmentsHere() {
        return abandonedCount - countWhenMoved(ABANDONMENTS_WHEN_MOVED);
    }

    /** Asked only of a message the broker moved: a client may have a property of the same name. */
    private int countWhenMoved(String property) {
        return sourceQueue() != null && properties.get(property) instanceof PropertyValue.IntValue count
                ? count.value() : 0;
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
                && Arrays.equals(body, m.body)
                && Objects.equals(bodyLocation, m.bodyLocation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, queue, priority, persistent, enqueueTime, expiryTime,
                redeliveryCount, abandonedCount, properties, Arrays.hashCode(body), bodyLocation);
    }

    @Override
    public String toString() {
        return "Message[id=" + id + ", queue=" + queue + ", priority=" + priority
                + ", persistent=" + persistent + ", redeliveries=" + redeliveryCount
                + ", abandoned=" + abandonedCount
                + ", bodyBytes=" + (body == null ? "(in the log)" : body.length) + "]";
    }
}
