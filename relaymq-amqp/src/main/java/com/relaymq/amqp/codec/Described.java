package com.relaymq.amqp.codec;

import java.util.Objects;

/**
 * A value with a descriptor in front of it: AMQP's one extension point.
 *
 * <p>Every performative, every message section and every delivery state is a described type — a
 * descriptor (a {@code ulong} code, or a symbolic name) followed by a value, almost always a list
 * whose positions are the fields. A peer that does not know a descriptor can still skip the value,
 * which is how the protocol is extended without breaking anybody.
 */
public record Described(Object descriptor, Object value) {

    public Described {
        Objects.requireNonNull(descriptor, "descriptor");
    }

    /** The descriptor as a numeric code, or -1 if it was sent symbolically. */
    public long code() {
        return descriptor instanceof ULong ulong ? ulong.value() : -1L;
    }
}
