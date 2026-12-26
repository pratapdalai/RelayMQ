package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UInt;

import java.util.List;
import java.util.Map;

/**
 * One end of a link: a {@code source} or a {@code target}.
 *
 * <p>The two have different field lists in the specification but the same shape, and the only field
 * this broker reads is {@code address} — the queue name. They are one record here because keeping
 * them apart would mean two near-identical codecs for no gain; which descriptor it was is carried in
 * {@link #isSource()} so a frame is re-encoded as what it arrived as.
 *
 * <p>{@code dynamic} is refused rather than ignored. A client that sets it is asking the broker to
 * create a node and tell it the name, and a broker that quietly attached it to nothing would look
 * like it had worked until the first message went missing.
 */
public record Terminus(
        boolean isSource,
        String address,
        UInt durable,
        Symbol expiryPolicy,
        UInt timeoutSeconds,
        Boolean dynamic,
        Map<Symbol, Object> dynamicNodeProperties,
        Symbol distributionMode,
        Map<Symbol, Object> filter,
        Object defaultOutcome,
        List<Symbol> outcomes,
        List<Symbol> capabilities) {

    public static final long SOURCE_CODE = 0x28L;
    public static final long TARGET_CODE = 0x29L;

    /**
     * The descriptor of a transaction coordinator, which arrives where a target belongs.
     *
     * <p>A coordinator is not a terminus: it is a different described type that a client puts in
     * the {@code target} field of an attach when it wants to declare and discharge transactions.
     * A broker that does not support them still has to <em>read</em> one, because refusing to
     * decode the frame takes the whole connection down with an {@code amqp:decode-error} -- and the
     * client then reports a codec failure where the truth is "this broker has no transactions",
     * which is a one-line answer somebody could act on.
     */
    public static final long COORDINATOR_CODE = 0x30L;

    /** The capability this broker uses to mark a decoded coordinator; see {@link #COORDINATOR_CODE}. */
    public static final Symbol COORDINATOR = Symbol.of("amqp:coordinator");

    /**
     * The expiry policies: when a terminus, and the unsettled state it holds, is thrown away.
     *
     * <p>{@link #EXPIRY_SESSION_END} is the default when a peer names none. A dropped connection
     * satisfies that one, {@link #EXPIRY_LINK_DETACH} and {@link #EXPIRY_CONNECTION_CLOSE} alike,
     * so under any of the three a broker may discard what the link was holding. Only
     * {@link #EXPIRY_NEVER} asks to be waited for.
     */
    public static final Symbol EXPIRY_LINK_DETACH = Symbol.of("link-detach");

    /** @see #EXPIRY_LINK_DETACH */
    public static final Symbol EXPIRY_SESSION_END = Symbol.of("session-end");

    /** @see #EXPIRY_LINK_DETACH */
    public static final Symbol EXPIRY_CONNECTION_CLOSE = Symbol.of("connection-close");

    /** @see #EXPIRY_LINK_DETACH */
    public static final Symbol EXPIRY_NEVER = Symbol.of("never");

    /**
     * A coordinator, modelled as the target it arrived in the place of.
     *
     * <p>Carrying its capabilities, so a broker can refuse the link with a reason rather than
     * failing to parse the frame it came in.
     */
    public static Terminus coordinator(java.util.List<Symbol> capabilities) {
        java.util.List<Symbol> marked = new java.util.ArrayList<>();
        marked.add(COORDINATOR);
        if (capabilities != null) {
            marked.addAll(capabilities);
        }
        return new Terminus(false, null, null, null, null, null, null, null, null, null, null,
                java.util.List.copyOf(marked));
    }

    /** Whether this is a transaction coordinator rather than a queue. */
    public boolean isCoordinator() {
        return capabilities != null && capabilities.contains(COORDINATOR);
    }

    /**
     * A coordinator's real capabilities, without the marker this broker added to recognise it.
     *
     * <p>Stripped on the way out so that a coordinator read and written again is the frame it
     * arrived as. Leaving the marker in would send a client a capability it never heard of, in the
     * one field it reads to find out what the broker supports.
     */
    public List<Symbol> coordinatorCapabilities() {
        if (capabilities == null) {
            return List.of();
        }
        return capabilities.stream().filter(symbol -> !COORDINATOR.equals(symbol)).toList();
    }

    /** A plain source or target naming one queue, which is all this broker ever sends. */
    public static Terminus of(boolean isSource, String address) {
        return new Terminus(isSource, address, null, null, null, null, null, null, null, null,
                null, null);
    }

    public boolean isDynamic() {
        return Boolean.TRUE.equals(dynamic);
    }

    public long descriptor() {
        return isSource ? SOURCE_CODE : TARGET_CODE;
    }
}
