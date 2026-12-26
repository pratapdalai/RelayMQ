package com.relaymq.amqp.codec;

/**
 * An AMQP {@code ubyte}. The settlement modes on an {@code attach} are the ones that matter here.
 *
 * <p>See {@link UInt} for why the unsigned types are kept distinct from the signed ones.
 */
public record UByte(byte value) {

    public static UByte of(int value) {
        return new UByte((byte) value);
    }

    public int intValue() {
        return value & 0xFF;
    }

    @Override
    public String toString() {
        return Integer.toString(intValue());
    }
}
