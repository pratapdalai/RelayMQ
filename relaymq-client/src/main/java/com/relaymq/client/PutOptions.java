package com.relaymq.client;

import com.relaymq.api.PropertyValue;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Options for a single {@code put}.
 *
 * <p>Transactions are not here: a transactional put is made through
 * {@link ClientTransaction#put}, so that a transaction id can never be passed to a put by mistake
 * or borrowed from another session.
 *
 * @param priority   0 (lowest) to 9 (highest); 4 by default
 * @param properties application properties carried with the message, each with its type. The type
 *                   is not decoration: the broker evaluates message selectors against these values,
 *                   and {@code "2" > 1} is false where {@code 2 > 1} is true. Use the typed
 *                   {@code withProperty} overloads and a number stays a number
 * @param timeToLive how long the message stays deliverable; {@link Duration#ZERO} means forever
 */
public record PutOptions(int priority, Map<String, PropertyValue> properties, Duration timeToLive) {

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

    public PutOptions withProperties(Map<String, PropertyValue> properties) {
        return new PutOptions(priority, properties, timeToLive);
    }

    public PutOptions withProperty(String name, String value) {
        return withProperty(name, PropertyValue.of(value));
    }

    public PutOptions withProperty(String name, boolean value) {
        return withProperty(name, PropertyValue.of(value));
    }

    public PutOptions withProperty(String name, int value) {
        return withProperty(name, PropertyValue.of(value));
    }

    public PutOptions withProperty(String name, long value) {
        return withProperty(name, PropertyValue.of(value));
    }

    public PutOptions withProperty(String name, double value) {
        return withProperty(name, PropertyValue.of(value));
    }

    public PutOptions withProperty(String name, PropertyValue value) {
        Map<String, PropertyValue> merged = new LinkedHashMap<>(properties);
        merged.put(name, value);
        return new PutOptions(priority, merged, timeToLive);
    }

    public PutOptions withTimeToLive(Duration timeToLive) {
        return new PutOptions(priority, properties, timeToLive);
    }
}
