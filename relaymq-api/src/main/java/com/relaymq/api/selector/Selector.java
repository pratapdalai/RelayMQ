package com.relaymq.api.selector;

import com.relaymq.api.PropertyValue;

import java.util.Objects;

/**
 * A compiled message selector.
 *
 * <p>A selector names which messages a consumer wants, in a conditional expression over their
 * properties -- {@code priority > 5 AND region IN ('EU', 'UK')}. The broker evaluates it and hands
 * over only what matches; everything else stays on the queue for somebody else.
 *
 * <h2>Three answers, and only one of them delivers</h2>
 *
 * <p>Evaluating a selector gives true, false, or <em>unknown</em>, and only true selects a message.
 * Unknown is what a comparison gives when it mentions a property the message has not got, and it is
 * not the same as false: {@code NOT (region = 'EU')} is unknown for a message with no region at all,
 * so that message goes to neither consumer. See {@link Expression} for why that is the right answer
 * rather than an awkward one.
 *
 * <h2>Parse once, match many</h2>
 *
 * <p>Parsing is the expensive half and matching is the half that runs against every ready message,
 * so the two are separate calls and this object is immutable and safe to share. A broker keeps one
 * of these per distinct selector text; a client keeps one per consumer.
 *
 * <h2>Why a client can parse too</h2>
 *
 * <p>This lives beside the property types rather than in the broker so that a client can reject its
 * own bad selector where the mistake was made. JMS requires {@code createConsumer} to fail
 * immediately on a malformed selector, and a consumer that instead learned about it on its first
 * receive -- or worse, simply received nothing -- would be far harder to diagnose. The broker parses
 * the text again on arrival regardless: a client's word about its own input is not evidence.
 */
public final class Selector {

    private final String text;
    private final Expression expression;

    private Selector(String text, Expression expression) {
        this.text = text;
        this.expression = expression;
    }

    /**
     * Compiles selector text.
     *
     * @param text the selector; blank or null means no selector at all, and gives {@link #ALL}
     * @throws SelectorException if it cannot be parsed, with the position of the trouble
     */
    public static Selector parse(String text) {
        if (text == null || text.isBlank()) {
            return ALL;
        }
        return new Selector(text, Parser.parse(text));
    }

    /**
     * The selector that matches everything, which is what no selector means.
     *
     * <p>A consumer without a selector takes this rather than a null, so that the delivery path has
     * one shape and not two. Its {@link #matchesEverything} lets the queue skip the scan entirely.
     */
    public static final Selector ALL = new Selector("", new Expression.Literal(PropertyValue.of(true)));

    /** Whether a message satisfies this selector. True only; false and unknown both mean no. */
    public boolean matches(PropertyResolver resolver) {
        Objects.requireNonNull(resolver, "resolver");
        return Expression.TRUE.equals(expression.evaluate(resolver));
    }

    /**
     * Whether this selector accepts every message, so that nothing need be evaluated.
     *
     * <p>Only true for {@link #ALL}. A selector that happens to be written {@code TRUE} is not
     * recognised as this one, because recognising it would mean an optimiser, and an optimiser that
     * is wrong about one selector is worse than a scan that is right about all of them.
     */
    public boolean matchesEverything() {
        return this == ALL;
    }

    /** The selector as it was written, or the empty string for {@link #ALL}. */
    public String text() {
        return text;
    }

    @Override
    public boolean equals(Object other) {
        // By text, not by tree. Two selectors written the same way are the same selector, and two
        // written differently are treated as different even where they mean the same thing -- the
        // broker caches compiled selectors by text, and proving two trees equivalent is not its job.
        return other instanceof Selector s && text.equals(s.text);
    }

    @Override
    public int hashCode() {
        return text.hashCode();
    }

    @Override
    public String toString() {
        return text.isEmpty() ? "(no selector)" : text;
    }
}
