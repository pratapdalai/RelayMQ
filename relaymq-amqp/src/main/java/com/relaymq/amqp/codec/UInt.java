package com.relaymq.amqp.codec;

/**
 * An AMQP {@code uint}: handles, delivery ids, window sizes, link credit.
 *
 * <h2>Why unsigned types are their own Java types</h2>
 *
 * <p>Because AMQP's are different types on the wire, and a peer checks. Encoding a handle as
 * {@code int} rather than {@code uint} produces a frame some clients accept and others reject,
 * which is the worst kind of protocol bug: it works against whatever was tested first.
 *
 * <p>They also wrap. Delivery ids and transfer numbers are {@code RFC 1982} serial numbers that
 * count up and roll over at 2^32, so a comparison has to be done in the unsigned domain. Holding
 * them as a plain {@code int} invites {@code <} to be used on them, which is wrong exactly once
 * every four billion messages.
 */
public record UInt(int value) {

    public static final UInt ZERO = new UInt(0);

    public static UInt of(long value) {
        return new UInt((int) value);
    }

    /** The value widened without sign, so arithmetic and comparison behave. */
    public long longValue() {
        return Integer.toUnsignedLong(value);
    }

    public UInt plus(long increment) {
        return new UInt((int) (value + increment));
    }

    @Override
    public String toString() {
        return Long.toString(longValue());
    }
}
