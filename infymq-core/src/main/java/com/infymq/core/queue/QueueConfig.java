package com.infymq.core.queue;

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
 *                          dead-letter on the first failure
 * @param deadLetterQueue   where poison messages go, or {@code null} to discard them instead
 * @param visibilityTimeout how long a consumer may hold a message before it is handed to someone else
 */
public record QueueConfig(
        String name,
        boolean persistent,
        int maxRedelivery,
        String deadLetterQueue,
        Duration visibilityTimeout) {

    public static final String DEFAULT_DEAD_LETTER_QUEUE = "INFYMQ.DEAD.LETTER.QUEUE";
    public static final int DEFAULT_MAX_REDELIVERY = 5;
    public static final Duration DEFAULT_VISIBILITY_TIMEOUT = Duration.ofSeconds(30);

    public QueueConfig {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(visibilityTimeout, "visibilityTimeout");
        if (name.isBlank()) {
            throw new IllegalArgumentException("queue name must not be blank");
        }
        if (maxRedelivery < 0) {
            throw new IllegalArgumentException("maxRedelivery must not be negative, got " + maxRedelivery);
        }
        if (visibilityTimeout.isNegative() || visibilityTimeout.isZero()) {
            throw new IllegalArgumentException(
                    "visibilityTimeout must be positive, got " + visibilityTimeout);
        }
        if (name.equals(deadLetterQueue)) {
            throw new IllegalArgumentException(
                    "queue " + name + " cannot be its own dead letter queue, which would loop forever");
        }
    }

    /** A persistent queue with the standard redelivery and dead-letter behaviour. */
    public static QueueConfig persistent(String name) {
        return new QueueConfig(name, true, DEFAULT_MAX_REDELIVERY,
                DEFAULT_DEAD_LETTER_QUEUE, DEFAULT_VISIBILITY_TIMEOUT);
    }

    /** A queue held only in memory; its messages are lost on restart, by design. */
    public static QueueConfig nonPersistent(String name) {
        return new QueueConfig(name, false, DEFAULT_MAX_REDELIVERY,
                DEFAULT_DEAD_LETTER_QUEUE, DEFAULT_VISIBILITY_TIMEOUT);
    }

    public boolean hasDeadLetterQueue() {
        return deadLetterQueue != null && !deadLetterQueue.isBlank();
    }

    public long visibilityTimeoutMillis() {
        return visibilityTimeout.toMillis();
    }
}
