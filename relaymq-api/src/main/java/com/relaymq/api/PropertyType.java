package com.relaymq.api;

/**
 * The type of a message property's value.
 *
 * <p>These eight are not an arbitrary set: they are exactly the property types JMS defines, because
 * a provider has to be able to tell a consumer which one it was given. {@code getIntProperty} on a
 * property set with {@code setLongProperty} must fail, and a broker that stored both as "7" cannot
 * tell them apart.
 *
 * <h2>Why the broker cares at all</h2>
 *
 * <p>For most of this broker's life properties were text and nothing was lost by it: a property was
 * written by a producer and read by a consumer, and the two ends agreed what it meant. Message
 * selectors ended that. A selector is evaluated <em>by the broker</em>, against a message whose
 * producer is long gone, and its result depends on the type:
 *
 * <pre>{@code
 * message.setStringProperty("NumberOfOrders", "2");   // selector "NumberOfOrders > 1" is FALSE
 * message.setIntProperty("NumberOfOrders", 2);        // selector "NumberOfOrders > 1" is TRUE
 * }</pre>
 *
 * <p>That is the JMS specification's own worked example, and the two messages are byte-identical
 * once the type is dropped. So the type travels with the value, in the protocol and in the log.
 *
 * <h2>The codes are the format</h2>
 *
 * <p>{@link #code()} is written into the log and onto the wire. A code is never reused for another
 * type and never renumbered; a type that is one day withdrawn leaves its number behind it.
 */
public enum PropertyType {

    BOOLEAN((byte) 1, false, false),
    BYTE((byte) 2, true, true),
    SHORT((byte) 3, true, true),
    INT((byte) 4, true, true),
    LONG((byte) 5, true, true),
    FLOAT((byte) 6, true, false),
    DOUBLE((byte) 7, true, false),
    STRING((byte) 8, false, false);

    private final byte code;
    private final boolean numeric;
    private final boolean exact;

    PropertyType(byte code, boolean numeric, boolean exact) {
        this.code = code;
        this.numeric = numeric;
        this.exact = exact;
    }

    /** The number this type is written as, in the log and on the wire. */
    public byte code() {
        return code;
    }

    /**
     * Whether a value of this type may be used in arithmetic and in an ordering comparison.
     *
     * <p>A string is not numeric however numeric it looks. That is the whole point of carrying the
     * type: {@code "2" > 1} is not true-with-a-conversion, it is a comparison that cannot be made.
     */
    public boolean isNumeric() {
        return numeric;
    }

    /**
     * Whether this is an <em>exact</em> numeric type, in the SQL sense -- an integer -- as opposed to
     * an approximate one.
     *
     * <p>The distinction decides which way a mixed comparison goes. SQL-92, and JMS after it, widen
     * an exact value to approximate when the two meet, so {@code 3 < 3.5} compares as doubles. It
     * also decides what division does: whether {@code 7 / 2} is 3 or 3.5.
     */
    public boolean isExact() {
        return exact;
    }

    /**
     * The type a code names.
     *
     * @throws IllegalArgumentException if no type has that code, which in a decoder means the bytes
     *                                 are damaged or were written by a newer broker
     */
    public static PropertyType ofCode(byte code) {
        for (PropertyType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("no property type has code " + code);
    }
}
