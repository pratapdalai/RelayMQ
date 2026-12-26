package com.relaymq.amqp.codec;

/**
 * An AMQP {@code ulong}: descriptors, and the millisecond durations in a message header.
 *
 * <p>See {@link UInt} for why the unsigned types are kept distinct from the signed ones.
 */
public record ULong(long value) {

    public static ULong of(long value) {
        return new ULong(value);
    }

    @Override
    public String toString() {
        return Long.toUnsignedString(value);
    }
}
