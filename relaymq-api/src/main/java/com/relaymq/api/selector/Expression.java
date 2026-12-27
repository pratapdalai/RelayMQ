package com.relaymq.api.selector;

import com.relaymq.api.PropertyValue;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * A parsed selector, as a tree.
 *
 * <h2>Three answers, not two</h2>
 *
 * <p>Every node evaluates to a {@link PropertyValue} or to {@code null}, and for the boolean nodes
 * {@code null} means <em>unknown</em> -- SQL's third truth value. A selector that mentions a property
 * a message has not got is not false, it is unknown, and the difference shows the moment somebody
 * writes {@code NOT}: {@code NOT (region = 'EU')} is unknown for a message with no region, so such a
 * message is not delivered to that consumer either. A consumer asking for everything that is not
 * {@code EU} and a consumer asking for everything that is {@code EU} between them leave the
 * region-less messages on the queue. That surprises people, and it is what the specification says,
 * and the alternative -- treating absent as false -- would make the two consumers' selectors overlap
 * and deliver some messages twice.
 *
 * <p>A comparison between two values of unlike type is a different case, and the specification is
 * explicit that it is <em>false</em> rather than unknown. That is the rule behind the worked example
 * in {@link com.relaymq.api.PropertyType}: with {@code NumberOfOrders} a string, {@code
 * NumberOfOrders > 1} compares unlike types and is false.
 *
 * <p>Only a selector that evaluates to exactly true selects a message. False and unknown both leave
 * it where it is.
 */
sealed interface Expression {

    /** This expression's value for one message, or null when it cannot be known. */
    PropertyValue evaluate(PropertyResolver resolver);

    PropertyValue TRUE = PropertyValue.of(true);
    PropertyValue FALSE = PropertyValue.of(false);

    /** A value written into the selector. Never unknown. */
    record Literal(PropertyValue value) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            return value;
        }
    }

    /** A property name, or one of the header fields the broker answers for. */
    record Identifier(String name) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            return resolver.resolve(name);
        }
    }

    record And(Expression left, Expression right) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            Boolean l = truth(left, resolver);
            // False wins outright, and before the right side is looked at: a selector is matched
            // against every ready message, so not evaluating what cannot change the answer is the
            // difference between one property lookup and two on a deep queue.
            if (Boolean.FALSE.equals(l)) {
                return FALSE;
            }
            return fromTruth(and(l, truth(right, resolver)));
        }
    }

    record Or(Expression left, Expression right) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            Boolean l = truth(left, resolver);
            if (Boolean.TRUE.equals(l)) {
                return TRUE;
            }
            return fromTruth(or(l, truth(right, resolver)));
        }
    }

    record Not(Expression operand) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            // Not unknown is unknown. This is the line that keeps two consumers with opposite
            // selectors from both claiming a message that answers neither.
            return fromTruth(not(truth(operand, resolver)));
        }
    }

    enum Operator {
        EQUAL("="), NOT_EQUAL("<>"), LESS("<"), LESS_OR_EQUAL("<="),
        GREATER(">"), GREATER_OR_EQUAL(">=");

        private final String text;

        Operator(String text) {
            this.text = text;
        }

        /** Whether this operator orders its operands, as opposed to only testing them for equality. */
        boolean isOrdering() {
            return this != EQUAL && this != NOT_EQUAL;
        }

        @Override
        public String toString() {
            return text;
        }
    }

    record Comparison(Operator operator, Expression left, Expression right) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            PropertyValue l = left.evaluate(resolver);
            PropertyValue r = right.evaluate(resolver);
            return compare(operator, l, r);
        }
    }

    /**
     * {@code x BETWEEN low AND high}, which is defined as {@code x >= low AND x <= high}.
     *
     * <p>Written out rather than desugared into two comparisons and an {@link And} node so that
     * {@code x} is evaluated once. On a queue of any depth that halves the property lookups this
     * test costs, and {@code x} may be an arithmetic expression rather than a bare identifier.
     */
    record Between(Expression value, Expression low, Expression high, boolean negated)
            implements Expression {

        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            PropertyValue v = value.evaluate(resolver);
            Boolean atLeastLow = asTruth(compare(Operator.GREATER_OR_EQUAL, v, low.evaluate(resolver)));
            Boolean atMostHigh = asTruth(compare(Operator.LESS_OR_EQUAL, v, high.evaluate(resolver)));
            Boolean within = and(atLeastLow, atMostHigh);
            return fromTruth(negated ? not(within) : within);
        }
    }

    record In(Expression value, Set<String> candidates, boolean negated) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            PropertyValue v = value.evaluate(resolver);
            if (v == null) {
                return null;
            }
            if (!(v instanceof PropertyValue.StringValue text)) {
                // IN takes string values only, so anything else is the unlike-type case: false.
                return negated ? TRUE : FALSE;
            }
            boolean present = candidates.contains(text.value());
            return present != negated ? TRUE : FALSE;
        }
    }

    record Like(Expression value, Pattern pattern, boolean negated) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            PropertyValue v = value.evaluate(resolver);
            if (v == null) {
                return null;
            }
            if (!(v instanceof PropertyValue.StringValue text)) {
                return negated ? TRUE : FALSE;
            }
            boolean matches = pattern.matcher(text.value()).matches();
            return matches != negated ? TRUE : FALSE;
        }
    }

    record IsNull(Expression value, boolean negated) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            // The one test that is never unknown: asking whether a property is absent is exactly the
            // question unknown is the answer to everywhere else.
            boolean absent = value.evaluate(resolver) == null;
            return absent != negated ? TRUE : FALSE;
        }
    }

    enum Arithmetic { ADD, SUBTRACT, MULTIPLY, DIVIDE }

    record Calculation(Arithmetic operator, Expression left, Expression right) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            PropertyValue l = left.evaluate(resolver);
            PropertyValue r = right.evaluate(resolver);
            if (l == null || r == null || !l.type().isNumeric() || !r.type().isNumeric()) {
                return null;
            }
            if (l.type().isExact() && r.type().isExact()) {
                long a = l.asExact();
                long b = r.asExact();
                return switch (operator) {
                    case ADD -> PropertyValue.of(a + b);
                    case SUBTRACT -> PropertyValue.of(a - b);
                    case MULTIPLY -> PropertyValue.of(a * b);
                    // Dividing exact by zero has no exact answer, and there is no error channel
                    // during matching: the message simply does not match. An approximate division by
                    // zero is a different thing -- it has an answer, which is an infinity.
                    case DIVIDE -> b == 0 ? null : PropertyValue.of(a / b);
                };
            }
            double a = l.asApproximate();
            double b = r.asApproximate();
            return switch (operator) {
                case ADD -> PropertyValue.of(a + b);
                case SUBTRACT -> PropertyValue.of(a - b);
                case MULTIPLY -> PropertyValue.of(a * b);
                case DIVIDE -> PropertyValue.of(a / b);
            };
        }
    }

    record Negate(Expression operand) implements Expression {
        @Override
        public PropertyValue evaluate(PropertyResolver resolver) {
            PropertyValue value = operand.evaluate(resolver);
            if (value == null || !value.type().isNumeric()) {
                return null;
            }
            return value.type().isExact()
                    ? PropertyValue.of(-value.asExact())
                    : PropertyValue.of(-value.asApproximate());
        }
    }

    // ----------------------------------------------------------------------------------------
    // The rules every node shares
    // ----------------------------------------------------------------------------------------

    /** An expression's value as a truth value: true, false, or null for unknown. */
    private static Boolean truth(Expression expression, PropertyResolver resolver) {
        return asTruth(expression.evaluate(resolver));
    }

    /**
     * A value read as a truth value, or null when it is not one.
     *
     * <p>Anything that is not a boolean cannot be a condition. {@code priority AND urgent} with a
     * numeric priority is unknown rather than an error, because matching has no error channel: the
     * message is being compared, not validated.
     */
    private static Boolean asTruth(PropertyValue value) {
        return value instanceof PropertyValue.BooleanValue b ? b.value() : null;
    }

    private static PropertyValue fromTruth(Boolean value) {
        return value == null ? null : bool(value);
    }

    // SQL's three-valued truth tables, in one place rather than once per node that needs them.

    private static Boolean and(Boolean left, Boolean right) {
        if (Boolean.FALSE.equals(left) || Boolean.FALSE.equals(right)) {
            return Boolean.FALSE;
        }
        return left == null || right == null ? null : Boolean.TRUE;
    }

    private static Boolean or(Boolean left, Boolean right) {
        if (Boolean.TRUE.equals(left) || Boolean.TRUE.equals(right)) {
            return Boolean.TRUE;
        }
        return left == null || right == null ? null : Boolean.FALSE;
    }

    private static Boolean not(Boolean value) {
        return value == null ? null : !value;
    }

    /**
     * Compares two values under the specification's rules.
     *
     * <p>Unknown when either side is absent. False when the two are of unlike type, which the
     * specification states outright and which is what makes a numeric comparison against a string
     * property fail rather than coerce. Strings and booleans may be tested for equality but not
     * ordered -- {@code 'a' < 'b'} is not a question this language asks.
     */
    private static PropertyValue compare(Operator operator, PropertyValue left, PropertyValue right) {
        if (left == null || right == null) {
            return null;
        }
        if (left.type().isNumeric() && right.type().isNumeric()) {
            int order;
            if (left.type().isExact() && right.type().isExact()) {
                order = Long.compare(left.asExact(), right.asExact());
            } else {
                double a = left.asApproximate();
                double b = right.asApproximate();
                if (Double.isNaN(a) || Double.isNaN(b)) {
                    // Nothing compares to a NaN, equality included, so every operator is false.
                    return FALSE;
                }
                order = Double.compare(a, b);
            }
            return bool(switch (operator) {
                case EQUAL -> order == 0;
                case NOT_EQUAL -> order != 0;
                case LESS -> order < 0;
                case LESS_OR_EQUAL -> order <= 0;
                case GREATER -> order > 0;
                case GREATER_OR_EQUAL -> order >= 0;
            });
        }
        if (left.type() == right.type() && !operator.isOrdering()) {
            boolean same = left.equals(right);
            return bool(operator == Operator.EQUAL ? same : !same);
        }
        // Unlike types, or an ordering asked of strings or booleans. Either way, false.
        return FALSE;
    }

    private static PropertyValue bool(boolean value) {
        return value ? TRUE : FALSE;
    }

    /**
     * Compiles a {@code LIKE} pattern into a regular expression.
     *
     * <p>{@code %} stands for any run of characters and {@code _} for exactly one, and an escape
     * character, when one is given, takes away the meaning of the character after it. Everything else
     * is literal, which is why each run of ordinary characters is quoted rather than translated: a
     * pattern containing a full stop or a bracket must match that character and not act as a regular
     * expression of its own.
     *
     * <p>{@link Pattern#DOTALL} because {@code _} matches any character, a newline included.
     */
    static Pattern compileLike(String pattern, Character escape, int position) {
        StringBuilder regex = new StringBuilder(pattern.length() + 16);
        StringBuilder literal = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (escape != null && c == escape) {
                i++;
                if (i >= pattern.length()) {
                    throw new SelectorException(
                            "this pattern ends with its escape character, which escapes nothing",
                            position);
                }
                literal.append(pattern.charAt(i));
                continue;
            }
            if (c == '%' || c == '_') {
                if (!literal.isEmpty()) {
                    regex.append(Pattern.quote(literal.toString()));
                    literal.setLength(0);
                }
                regex.append(c == '%' ? ".*" : ".");
                continue;
            }
            literal.append(c);
        }
        if (!literal.isEmpty()) {
            regex.append(Pattern.quote(literal.toString()));
        }
        return Pattern.compile(regex.toString(), Pattern.DOTALL);
    }
}
