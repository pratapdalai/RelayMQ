package com.relaymq.amqp.codec;

/**
 * An AMQP {@code ushort}: channel numbers.
 *
 * <p>See {@link UInt} for why the unsigned types are kept distinct from the signed ones.
 */
public record UShort(short value) {

    public static UShort of(int value) {
        return new UShort((short) value);
    }

    public int intValue() {
        return value & 0xFFFF;
    }

    @Override
    public String toString() {
        return Integer.toString(intValue());
    }
}
