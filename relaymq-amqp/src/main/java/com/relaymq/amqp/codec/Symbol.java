package com.relaymq.amqp.codec;

import java.util.Objects;

/**
 * An AMQP {@code symbol}: a short ASCII name drawn from a fixed vocabulary.
 *
 * <p>A type of its own rather than a {@link String} because AMQP draws the distinction on the wire
 * and peers rely on it: capabilities, error conditions and SASL mechanism names are symbols, and a
 * client sent a string where it expected a symbol will reject the frame. Keeping them apart in Java
 * is what stops that being a runtime surprise.
 */
public record Symbol(String value) implements Comparable<Symbol> {

    public Symbol {
        Objects.requireNonNull(value, "value");
    }

    public static Symbol of(String value) {
        return new Symbol(value);
    }

    @Override
    public int compareTo(Symbol other) {
        return value.compareTo(other.value);
    }

    @Override
    public String toString() {
        return value;
    }
}
