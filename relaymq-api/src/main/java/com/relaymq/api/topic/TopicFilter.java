package com.relaymq.api.topic;

import java.util.List;
import java.util.Objects;

/**
 * What a subscription asks for: a path through the topic tree that may hold wildcards.
 *
 * <h2>The two wildcards</h2>
 *
 * <ul>
 *   <li>{@code +} stands for exactly one level. {@code orders/+/new} matches
 *       {@code orders/eu/new} and {@code orders/us/new}, and matches neither {@code orders/new}
 *       nor {@code orders/eu/small/new}.</li>
 *   <li>{@code #} stands for the rest of the address and may only be the last level.
 *       {@code orders/#} matches {@code orders/eu/new}, {@code orders/eu} -- <em>and
 *       {@code orders} itself</em>.</li>
 * </ul>
 *
 * <p>That last one surprises people, so it is worth being plain about: {@code #} matches zero or
 * more remaining levels, not one or more. A subscriber to {@code orders/#} is asking for the orders
 * subtree, and the node at the root of a subtree is in it. The alternative reading would leave
 * {@code orders} reachable by no filter that also covered its children, so every such subscriber
 * would have to create two subscriptions and remember why.
 *
 * <p>Neither stands for a first level that begins with {@code $}. {@code #} does not match
 * {@code $audit/login}, and {@code $audit/#} does. It is MQTT's rule, and it is here for the reason
 * a {@code *} in the access policy leaves such names out: they are set apart on purpose, and
 * somebody who asks for everything has not asked for those.
 *
 * <p>{@code #} is last or it is refused. A filter such as {@code a/#/b} reads as though it meant
 * "any depth between", which is a thing this does not do, so accepting it and matching something
 * narrower would be the worst of both. One wildcard per level, too: {@code or+ers} is a level whose
 * name happens to hold a {@code +}, not a pattern, and is refused rather than quietly taken either
 * way. Wildcards match whole levels; there is no partial-level matching, by design -- it would make
 * routing a per-level regular expression rather than a tree walk.
 *
 * @param levels  the filter's levels, with wildcards as their own levels
 */
public record TopicFilter(List<String> levels) {

    /** The filter that matches every address but the reserved ones. */
    public static final TopicFilter ALL = new TopicFilter(List.of(TopicAddress.MANY_LEVELS));

    public TopicFilter {
        Objects.requireNonNull(levels, "levels");
        levels = List.copyOf(levels);
        if (levels.isEmpty()) {
            throw new TopicException("a topic filter must name at least one level");
        }
    }

    /**
     * Reads a filter.
     *
     * @throws TopicException if it is blank, too long, too deep, holds an empty level, holds
     *                        {@code #} anywhere but last, or holds a wildcard character inside a
     *                        level name
     */
    public static TopicFilter parse(String text) {
        if (text == null || text.isEmpty()) {
            throw new TopicException("a topic filter must not be empty");
        }
        if (text.length() > TopicAddress.MAX_LENGTH) {
            throw new TopicException("a topic filter must be at most " + TopicAddress.MAX_LENGTH
                    + " characters, and this one is " + text.length());
        }
        List<String> levels = TopicAddress.split(text);
        if (levels.size() > TopicAddress.MAX_LEVELS) {
            throw new TopicException("a topic filter must be at most " + TopicAddress.MAX_LEVELS
                    + " levels deep, and '" + text + "' is " + levels.size());
        }
        for (int i = 0; i < levels.size(); i++) {
            String level = levels.get(i);
            if (level.isEmpty()) {
                throw new TopicException("a topic filter must not hold an empty level, and '"
                        + text + "' does; a leading or trailing '" + TopicAddress.SEPARATOR
                        + "' makes one");
            }
            if (level.equals(TopicAddress.MANY_LEVELS) && i != levels.size() - 1) {
                throw new TopicException("'" + TopicAddress.MANY_LEVELS + "' stands for the rest of"
                        + " a topic, so it can only be the last level, and in '" + text + "' it is"
                        + " level " + (i + 1) + " of " + levels.size());
            }
            if (!level.equals(TopicAddress.ONE_LEVEL) && !level.equals(TopicAddress.MANY_LEVELS)
                    && (level.indexOf('+') >= 0 || level.indexOf('#') >= 0)) {
                throw new TopicException("a wildcard matches a whole level, so '" + level + "' in '"
                        + text + "' is neither a name nor a pattern; write the level as '"
                        + TopicAddress.ONE_LEVEL + "' to match any one level");
            }
        }
        return new TopicFilter(levels);
    }

    /** Whether the text could be read as a filter, without the exception if it could not. */
    public static boolean isValid(String text) {
        try {
            parse(text);
            return true;
        } catch (TopicException e) {
            return false;
        }
    }

    /**
     * Whether this filter selects {@code address}.
     *
     * <p>A single walk, no backtracking, because {@code #} can only be last: at every level the
     * filter either names the level, stands for any one level, or stands for all that remain. That
     * is the reason the grammar is restricted to those two wildcards in those two positions -- an
     * "any depth between" wildcard would make routing a search rather than a walk, and routing
     * happens once per publication per subscription.
     */
    public boolean matches(TopicAddress address) {
        Objects.requireNonNull(address, "address");
        List<String> target = address.levels();
        if (target.get(0).startsWith(TopicAddress.RESERVED_PREFIX)
                && !levels.get(0).equals(target.get(0))) {
            return false; // Reserved, and reached only by naming it.
        }
        for (int i = 0; i < levels.size(); i++) {
            String level = levels.get(i);
            if (level.equals(TopicAddress.MANY_LEVELS)) {
                // Everything from here down, including nothing: 'orders/#' covers 'orders'.
                return true;
            }
            if (i >= target.size()) {
                return false;
            }
            if (!level.equals(TopicAddress.ONE_LEVEL) && !level.equals(target.get(i))) {
                return false;
            }
        }
        return levels.size() == target.size();
    }

    /** Whether this filter names one address exactly, which most subscriptions do. */
    public boolean isExact() {
        for (String level : levels) {
            if (level.equals(TopicAddress.ONE_LEVEL) || level.equals(TopicAddress.MANY_LEVELS)) {
                return false;
            }
        }
        return true;
    }

    /**
     * This filter as an address, for the common case of an exact one.
     *
     * @throws TopicException if it holds a wildcard, and so names no single topic
     */
    public TopicAddress asAddress() {
        if (!isExact()) {
            throw new TopicException("'" + text() + "' holds a wildcard, so it names a set of"
                    + " topics rather than one");
        }
        return new TopicAddress(levels);
    }

    /** The filter as it is written on the wire and in the log. */
    public String text() {
        return String.join(String.valueOf(TopicAddress.SEPARATOR), levels);
    }

    @Override
    public String toString() {
        return text();
    }
}
