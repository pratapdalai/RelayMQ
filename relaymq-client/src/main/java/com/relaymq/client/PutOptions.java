package com.relaymq.client;

import java.time.Duration;
import java.util.Map;

/**
 * Options for a single {@code put}.
 *
 * <p>Transactions are not here: a transactional put is made through
 * {@link ClientTransaction#put}, so that a transaction id can never be passed to a put by mistake
 * or borrowed from another session.
 *
 * @param priority   0 (lowest) to 9 (highest); 4 by default
 * @param properties application properties carried with the message
 * @param timeToLive how long the message stays deliverable; {@link Duration#ZERO} means forever
 */
public record PutOptions(int priority, Map<String, String> properties, Duration timeToLive) {

    public static final int DEFAULT_PRIORITY = 4;
    public static final int MIN_PRIORITY = 0;
    public static final int MAX_PRIORITY = 9;

    public PutOptions {
        if (priority < MIN_PRIORITY || priority > MAX_PRIORITY) {
            throw new IllegalArgumentException(
                    "priority must be " + MIN_PRIORITY + ".." + MAX_PRIORITY + ", got " + priority);
        }
        properties = Map.copyOf(properties);
        if (timeToLive.isNegative()) {
            throw new IllegalArgumentException("timeToLive must not be negative, got " + timeToLive);
        }
    }

    public static PutOptions defaults() {
        return new PutOptions(DEFAULT_PRIORITY, Map.of(), Duration.ZERO);
    }

    public PutOptions withPriority(int priority) {
        return new PutOptions(priority, properties, timeToLive);
    }

    public PutOptions withProperties(Map<String, String> properties) {
        return new PutOptions(priority, properties, timeToLive);
    }

    public PutOptions withProperty(String name, String value) {
        Map<String, String> merged = new java.util.LinkedHashMap<>(properties);
        merged.put(name, value);
        return new PutOptions(priority, merged, timeToLive);
    }

    public PutOptions withTimeToLive(Duration timeToLive) {
        return new PutOptions(priority, properties, timeToLive);
    }
}
