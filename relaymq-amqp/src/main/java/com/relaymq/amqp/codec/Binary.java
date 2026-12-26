package com.relaymq.amqp.codec;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * An AMQP {@code binary}: a byte string.
 *
 * <p>Wrapped rather than passed as a bare {@code byte[]} so that it has value equality. Delivery
 * tags are binary and are looked up in maps, and an array compares by identity, which would make
 * every lookup miss.
 */
public record Binary(byte[] bytes) {

    public Binary {
        Objects.requireNonNull(bytes, "bytes");
    }

    public static Binary of(byte... bytes) {
        return new Binary(bytes.clone());
    }

    public int length() {
        return bytes.length;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Binary binary && Arrays.equals(bytes, binary.bytes);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bytes);
    }

    @Override
    public String toString() {
        return "Binary(" + HexFormat.of().formatHex(bytes) + ")";
    }
}
