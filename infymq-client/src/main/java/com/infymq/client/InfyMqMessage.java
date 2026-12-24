package com.infymq.client;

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
 * session it arrived on. {@link InfyMqClient#acknowledge} checks that, so that acknowledging a
 * message received before a reconnection fails loudly instead of silently acknowledging nothing
 * while another consumer processes it.
 */
public final class InfyMqMessage {

    private final long id;
    private final String queue;
    private final byte priority;
    private final long enqueueTime;
    private final long expiryTime;
    private final int redeliveryCount;
    private final Map<String, String> properties;
    private final byte[] body;
    private final long sessionEpoch;

    InfyMqMessage(long id, String queue, byte priority, long enqueueTime, long expiryTime,
                  int redeliveryCount, Map<String, String> properties, byte[] body,
                  long sessionEpoch) {
        this.id = id;
        this.queue = queue;
        this.priority = priority;
        this.enqueueTime = enqueueTime;
        this.expiryTime = expiryTime;
        this.redeliveryCount = redeliveryCount;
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
    public int redeliveryCount() {
        return redeliveryCount;
    }

    /** True if this message has been delivered before. */
    public boolean isRedelivered() {
        return redeliveryCount > 0;
    }

    public Map<String, String> properties() {
        return properties;
    }

    public Optional<String> property(String name) {
        return Optional.ofNullable(properties.get(name));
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
        return other instanceof InfyMqMessage m
                && id == m.id
                && queue.equals(m.queue)
                && redeliveryCount == m.redeliveryCount
                && Arrays.equals(body, m.body);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(id) * 31 + queue.hashCode();
    }

    @Override
    public String toString() {
        return "InfyMqMessage[id=" + id + ", queue=" + queue + ", priority=" + priority
                + ", redeliveries=" + redeliveryCount + ", bodyBytes=" + body.length + "]";
    }
}
