package com.infymq.client;

import java.time.Duration;
import java.util.Objects;

/**
 * The settings a queue is created with.
 *
 * @param name              queue name
 * @param persistent        whether messages survive a broker restart
 * @param maxRedelivery     failed attempts tolerated before a message is dead-lettered
 * @param deadLetterQueue   where poison messages go, or {@code null} to discard them
 * @param visibilityTimeout how long a consumer may hold a message before it is offered to another
 */
public record QueueDefinition(
        String name,
        boolean persistent,
        int maxRedelivery,
        String deadLetterQueue,
        Duration visibilityTimeout) {

    public QueueDefinition {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(visibilityTimeout, "visibilityTimeout");
        if (name.isBlank()) {
            throw new IllegalArgumentException("queue name must not be blank");
        }
        if (maxRedelivery < 0) {
            throw new IllegalArgumentException("maxRedelivery must not be negative");
        }
        if (visibilityTimeout.isNegative() || visibilityTimeout.isZero()) {
            throw new IllegalArgumentException("visibilityTimeout must be positive");
        }
    }

    /** A durable queue that dead-letters after five failures, with a 30 second lease. */
    public static QueueDefinition persistent(String name) {
        return new QueueDefinition(name, true, 5, name + ".DLQ", Duration.ofSeconds(30));
    }

    /** A queue held only in memory; its messages are lost on restart, by design. */
    public static QueueDefinition nonPersistent(String name) {
        return new QueueDefinition(name, false, 5, null, Duration.ofSeconds(30));
    }

    public QueueDefinition withDeadLetterQueue(String deadLetterQueue) {
        return new QueueDefinition(name, persistent, maxRedelivery, deadLetterQueue, visibilityTimeout);
    }

    public QueueDefinition withMaxRedelivery(int maxRedelivery) {
        return new QueueDefinition(name, persistent, maxRedelivery, deadLetterQueue, visibilityTimeout);
    }

    public QueueDefinition withVisibilityTimeout(Duration visibilityTimeout) {
        return new QueueDefinition(name, persistent, maxRedelivery, deadLetterQueue, visibilityTimeout);
    }
}
