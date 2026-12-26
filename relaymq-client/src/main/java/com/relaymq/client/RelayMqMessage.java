package com.relaymq.client;

import com.relaymq.api.PropertyValue;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

/**
 * A message received from a broker, leased to this client until it is acknowledged.
 *
 * <p>Not a record, because it carries one piece of state callers have no business seeing: the
 * session it arrived on. {@link RelayMqClient#acknowledge} checks that, so that acknowledging a
 * message received before a reconnection fails loudly instead of silently acknowledging nothing
 * while another consumer processes it.
 */
public final class RelayMqMessage {

    private final long id;
    private final String queue;
    private final byte priority;
    private final long enqueueTime;
    private final long expiryTime;
    private final int redeliveryCount;
    private final int abandonedCount;
    private final Map<String, PropertyValue> properties;
    private final byte[] body;
    private final long sessionEpoch;

    RelayMqMessage(long id, String queue, byte priority, long enqueueTime, long expiryTime,
                  int redeliveryCount, int abandonedCount,
                  Map<String, PropertyValue> properties, byte[] body,
                  long sessionEpoch) {
        this.id = id;
        this.queue = queue;
        this.priority = priority;
        this.enqueueTime = enqueueTime;
        this.expiryTime = expiryTime;
        this.redeliveryCount = redeliveryCount;
        this.abandonedCount = abandonedCount;
        this.properties = Map.copyOf(properties);
        this.body = body;
        this.sessionEpoch = sessionEpoch;
    }

    /** Broker-assigned and stable across redeliveries, so it is what to deduplicate on. */
    public long id() {
        return id;
    }

    public String queue() {
        return queue;
    }

    /** 0 (lowest) to 9 (highest). */
    public byte priority() {
        return priority;
    }

    public Instant enqueueTime() {
        return Instant.ofEpochMilli(enqueueTime);
    }

    /** When this message stops being deliverable, if it ever does. */
    public Optional<Instant> expiryTime() {
        return expiryTime == 0L ? Optional.empty() : Optional.of(Instant.ofEpochMilli(expiryTime));
    }

    /**
     * How many previous delivery attempts failed or lapsed.
     *
     * <p>Zero on a first delivery. Anything higher means some consumer had this message and did not
     * finish with it, so work may already have been done — the reason a consumer that is not
     * idempotent should check this.
     */
    /** How many consumers have reported that they tried this message and could not. */
    public int redeliveryCount() {
        return redeliveryCount;
    }

    /**
     * How many deliveries of this message ended with nothing said about it at all.
     *
     * <p>A consumer whose connection dropped, or whose lease ran out, without reporting an outcome.
     * Counted apart from {@link #redeliveryCount()} because the broker cannot tell such a delivery
     * from one that was never looked at: a client holding a large prefetch loses the whole buffer
     * when its socket goes, and none of those messages has been tried.
     */
    public int abandonedCount() {
        return abandonedCount;
    }

    /** True if this message has been delivered before. */
    /**
     * Whether this message may have been delivered before, by any route.
     *
     * <p>Either count, because both mean the message has been out: a consumer that failed at it, or
     * one that vanished while holding it. This is what {@code JMSRedelivered} is asking.
     */
    public boolean isRedelivered() {
        return redeliveryCount > 0 || abandonedCount > 0;
    }

    public Map<String, PropertyValue> properties() {
        return properties;
    }

    /** One property, with its type. */
    public Optional<PropertyValue> property(String name) {
        return Optional.ofNullable(properties.get(name));
    }

    /**
     * One property rendered as text, whatever its type.
     *
     * <p>For showing a property to somebody. A caller that is going to compare it should take
     * {@link #property} and ask the value's type, because the broker's selectors do.
     */
    public Optional<String> propertyText(String name) {
        return property(name).map(PropertyValue::text);
    }

    /** The body. A copy, so the caller may do as it likes with it. */
    public byte[] body() {
        return body.clone();
    }

    public int bodyLength() {
        return body.length;
    }

    public String bodyAsString() {
        return bodyAsString(StandardCharsets.UTF_8);
    }

    public String bodyAsString(Charset charset) {
        return new String(body, charset);
    }

    /** Which connection generation this arrived on; see the class note. */
    long sessionEpoch() {
        return sessionEpoch;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RelayMqMessage m
                && id == m.id
                && queue.equals(m.queue)
                && redeliveryCount == m.redeliveryCount
                && abandonedCount == m.abandonedCount
                && Arrays.equals(body, m.body);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(id) * 31 + queue.hashCode();
    }

    @Override
    public String toString() {
        return "RelayMqMessage[id=" + id + ", queue=" + queue + ", priority=" + priority
                + ", redeliveries=" + redeliveryCount + ", abandoned=" + abandonedCount
                + ", bodyBytes=" + body.length + "]";
    }
}
