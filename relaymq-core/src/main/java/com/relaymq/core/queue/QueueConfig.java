package com.relaymq.core.queue;

import java.time.Duration;
import java.util.Objects;

/**
 * The settings a queue is created with.
 *
 * <p>These are fixed at definition time and recorded in the log, so a queue recovers with the same
 * behaviour it was created with rather than with whatever the current defaults happen to be.
 *
 * @param name              queue name, unique within the queue manager
 * @param persistent        whether messages on this queue are logged and survive restart
 * @param maxRedelivery     failed attempts tolerated before a message is dead-lettered; 0 means
 *                          dead-letter on the first failure. Counts only the attempts a consumer
 *                          reported as failures
 * @param maxAbandoned      deliveries that ended with nothing said -- a dropped connection, a lease
 *                          that ran out -- tolerated before a message is dead-lettered. Much higher
 *                          than {@code maxRedelivery} on purpose: the broker cannot tell such a
 *                          delivery from one that was never looked at, so this is a bound on a
 *                          consumer that fails forever rather than a judgement on the message
 * @param deadLetterQueue   where poison messages go, or {@code null} to discard them instead
 * @param visibilityTimeout how long a consumer may hold a message before it is handed to someone else
 */
public record QueueConfig(
        String name,
        boolean persistent,
        int maxRedelivery,
        int maxAbandoned,
        String deadLetterQueue,
        Duration visibilityTimeout) {

    public static final String DEFAULT_DEAD_LETTER_QUEUE = "RelayMQ.DEAD.LETTER.QUEUE";
    public static final int DEFAULT_MAX_REDELIVERY = 5;

    /**
     * How many unanswered deliveries a message survives by default.
     *
     * <p>High, and deliberately. A consumer with a large prefetch loses its whole buffer every time
     * its socket drops, and none of those messages has been tried; at the redelivery limit a few
     * reconnections would dead-letter a queue's worth of untouched work. It is not unlimited,
     * because a consumer that crashes on the same message every time it starts would otherwise keep
     * its queue stopped forever. A hundred restarts with nothing ever acknowledged is not a flap --
     * it is a consumer that is never going to succeed.
     *
     * <p>{@code Protocol.DEFAULT_MAX_ABANDONED} is the same number on the wire side, which this
     * module cannot see. They are checked against each other by a test in the server module.
     */
    public static final int DEFAULT_MAX_ABANDONED = 100;
    public static final Duration DEFAULT_VISIBILITY_TIMEOUT = Duration.ofSeconds(30);

    /** The longest timeout the log can hold, which is in milliseconds. */
    private static final Duration LONGEST_VISIBILITY_TIMEOUT = Duration.ofMillis(Long.MAX_VALUE);

    public QueueConfig {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(visibilityTimeout, "visibilityTimeout");
        if (name.isBlank()) {
            throw new IllegalArgumentException("queue name must not be blank");
        }
        if (maxRedelivery < 0) {
            throw new IllegalArgumentException("maxRedelivery must not be negative, got " + maxRedelivery);
        }
        if (maxAbandoned < 0) {
            throw new IllegalArgumentException("maxAbandoned must not be negative, got " + maxAbandoned);
        }
        if (visibilityTimeout.isNegative() || visibilityTimeout.isZero()) {
            throw new IllegalArgumentException(
                    "visibilityTimeout must be positive, got " + visibilityTimeout);
        }
        if (visibilityTimeout.compareTo(LONGEST_VISIBILITY_TIMEOUT) > 0) {
            // Here and not as it is logged, so that the queue is what it will be after a restart.
            visibilityTimeout = LONGEST_VISIBILITY_TIMEOUT;
        }
        if (name.equals(deadLetterQueue)) {
            throw new IllegalArgumentException(
                    "queue " + name + " cannot be its own dead letter queue, which would loop forever");
        }
    }

    /**
     * A queue with the standard tolerance for unanswered deliveries.
     *
     * <p>Here so that naming a redelivery limit does not oblige a caller to have an opinion about
     * the other one, which almost nobody does.
     */
    public QueueConfig(String name, boolean persistent, int maxRedelivery,
                       String deadLetterQueue, Duration visibilityTimeout) {
        this(name, persistent, maxRedelivery, DEFAULT_MAX_ABANDONED,
                deadLetterQueue, visibilityTimeout);
    }

    /** A persistent queue with the standard redelivery and dead-letter behaviour. */
    public static QueueConfig persistent(String name) {
        return new QueueConfig(name, true, DEFAULT_MAX_REDELIVERY, DEFAULT_MAX_ABANDONED,
                DEFAULT_DEAD_LETTER_QUEUE, DEFAULT_VISIBILITY_TIMEOUT);
    }

    /** A queue held only in memory; its messages are lost on restart, by design. */
    public static QueueConfig nonPersistent(String name) {
        return new QueueConfig(name, false, DEFAULT_MAX_REDELIVERY, DEFAULT_MAX_ABANDONED,
                DEFAULT_DEAD_LETTER_QUEUE, DEFAULT_VISIBILITY_TIMEOUT);
    }

    public boolean hasDeadLetterQueue() {
        return deadLetterQueue != null && !deadLetterQueue.isBlank();
    }

    public long visibilityTimeoutMillis() {
        return visibilityTimeout.toMillis();
    }
}
