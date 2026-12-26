package com.relaymq.api;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One message property's value, carrying its type.
 *
 * <p>Immutable, and one record per {@link PropertyType}. The types are not collapsed into a single
 * record holding a type tag and a string, because that representation permits values that cannot
 * exist -- an {@code INT} whose text is {@code "oops"} -- and every reader would have to re-parse
 * and re-handle the failure. Here a {@link IntValue} holds an {@code int}, so a decoded property is
 * correct by construction and the selector evaluator never parses anything.
 *
 * <h2>Reading one</h2>
 *
 * <p>{@link #text()} renders any value as text, which is what the paths that only ever wanted to
 * show a property to somebody use. {@link #boxed()} gives the Java object JMS's
 * {@code getObjectProperty} must return. For comparisons, ask {@link PropertyType#isNumeric()}
 * first and then {@link #asExact()} or {@link #asApproximate()}.
 *
 * @see PropertyType for why the type is carried at all
 */
public sealed interface PropertyValue {

    /** What kind of value this is. */
    PropertyType type();

    /**
     * This value as text.
     *
     * <p>Locale-independent for every type: Java's {@code toString} for the primitive types does not
     * consult a locale, so a property written on a machine with a comma decimal separator reads back
     * the same everywhere. Do not replace these with a formatter.
     */
    String text();

    /** This value as the Java object a JMS client expects back from {@code getObjectProperty}. */
    Object boxed();

    record BooleanValue(boolean value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.BOOLEAN; }
        @Override public String text() { return Boolean.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record ByteValue(byte value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.BYTE; }
        @Override public String text() { return Byte.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record ShortValue(short value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.SHORT; }
        @Override public String text() { return Short.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record IntValue(int value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.INT; }
        @Override public String text() { return Integer.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record LongValue(long value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.LONG; }
        @Override public String text() { return Long.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record FloatValue(float value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.FLOAT; }
        @Override public String text() { return Float.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record DoubleValue(double value) implements PropertyValue {
        @Override public PropertyType type() { return PropertyType.DOUBLE; }
        @Override public String text() { return Double.toString(value); }
        @Override public Object boxed() { return value; }
    }

    record StringValue(String value) implements PropertyValue {

        public StringValue {
            Objects.requireNonNull(value, "a string property's value");
        }

        @Override public PropertyType type() { return PropertyType.STRING; }
        @Override public String text() { return value; }
        @Override public Object boxed() { return value; }
    }

    // ----------------------------------------------------------------------------------------
    // Making one
    // ----------------------------------------------------------------------------------------

    static PropertyValue of(boolean value) {
        return new BooleanValue(value);
    }

    static PropertyValue of(byte value) {
        return new ByteValue(value);
    }

    static PropertyValue of(short value) {
        return new ShortValue(value);
    }

    static PropertyValue of(int value) {
        return new IntValue(value);
    }

    static PropertyValue of(long value) {
        return new LongValue(value);
    }

    static PropertyValue of(float value) {
        return new FloatValue(value);
    }

    static PropertyValue of(double value) {
        return new DoubleValue(value);
    }

    static PropertyValue of(String value) {
        return new StringValue(value);
    }

    /**
     * The value for a boxed object, as JMS's {@code setObjectProperty} is handed one.
     *
     * @throws IllegalArgumentException if the object is not one of the eight property types, which is
     *                                 what JMS requires a provider to refuse
     */
    static PropertyValue ofObject(Object value) {
        Objects.requireNonNull(value, "value");
        return switch (value) {
            case Boolean v -> of(v.booleanValue());
            case Byte v -> of(v.byteValue());
            case Short v -> of(v.shortValue());
            case Integer v -> of(v.intValue());
            case Long v -> of(v.longValue());
            case Float v -> of(v.floatValue());
            case Double v -> of(v.doubleValue());
            case String v -> of(v);
            default -> throw new IllegalArgumentException(value.getClass().getName()
                    + " cannot be a message property value; use a String, a Boolean or one of the"
                    + " six numeric types");
        };
    }

    // ----------------------------------------------------------------------------------------
    // Comparing one
    // ----------------------------------------------------------------------------------------

    /**
     * This value as an exact integer.
     *
     * @throws IllegalStateException if this is not an exact numeric type. Ask
     *                               {@link PropertyType#isExact()} first; reaching here is a bug in
     *                               the caller rather than bad data, because the type was known
     */
    default long asExact() {
        return switch (this) {
            case ByteValue v -> v.value();
            case ShortValue v -> v.value();
            case IntValue v -> v.value();
            case LongValue v -> v.value();
            default -> throw new IllegalStateException(
                    type() + " is not an exact numeric type, so it has no integer value");
        };
    }

    /**
     * This value as a double, for comparison with an approximate number.
     *
     * <p>Defined for the exact types too, because that is how SQL-92 compares an integer with a
     * decimal: the integer widens. A {@code long} beyond 2^53 loses precision in the process, which
     * is the behaviour the standard asks for rather than a shortcoming here.
     *
     * @throws IllegalStateException if this is not a numeric type at all
     */
    default double asApproximate() {
        return switch (this) {
            case ByteValue v -> v.value();
            case ShortValue v -> v.value();
            case IntValue v -> v.value();
            case LongValue v -> v.value();
            case FloatValue v -> v.value();
            case DoubleValue v -> v.value();
            default -> throw new IllegalStateException(
                    type() + " is not a numeric type, so it has no numeric value");
        };
    }

    // ----------------------------------------------------------------------------------------
    // Whole maps
    // ----------------------------------------------------------------------------------------

    /**
     * Renders a property map as text, losing the types.
     *
     * <p>For the paths whose business is display: an administrator's message browse, a diagnostic.
     * Not for anything that will be put back on a queue -- the types would be gone, and with them
     * the answer to every selector that mentions those properties.
     */
    static Map<String, String> toText(Map<String, ? extends PropertyValue> values) {
        Map<String, String> text = new LinkedHashMap<>(Math.max(4, values.size() * 2));
        values.forEach((name, value) -> text.put(name, value.text()));
        return text;
    }

    /**
     * Reads a map of genuinely textual properties as properties.
     *
     * <p>Every value comes back a {@link StringValue}, which is the honest reading of a map that
     * never had types: a caller that knows a value is a number should say so with {@link #of(long)}
     * rather than hand the text in here and hope.
     */
    static Map<String, PropertyValue> ofText(Map<String, String> text) {
        Map<String, PropertyValue> values = new LinkedHashMap<>(Math.max(4, text.size() * 2));
        text.forEach((name, value) -> values.put(name, of(value)));
        return values;
    }
}
