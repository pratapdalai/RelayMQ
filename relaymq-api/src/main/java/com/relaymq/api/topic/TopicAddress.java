package com.relaymq.api.topic;

import java.util.List;
import java.util.Objects;

/**
 * The topic a publication names: a path through the topic tree, with no wildcards in it.
 *
 * <h2>Why a publication may not hold a wildcard</h2>
 *
 * <p>A wildcard in an address would mean "publish this to every topic matching", which is a
 * broadcast whose blast radius the publisher cannot see. A subscriber's filter is a statement about
 * what that subscriber wants and costs nobody else anything if it is too wide; a publisher's
 * wildcard would deliver to subscriptions created after it was written, by people who have never
 * heard of it. The asymmetry is deliberate and it is the same one MQTT and IBM MQ draw.
 *
 * <h2>The shape of an address</h2>
 *
 * <p>Levels separated by {@code /}: {@code orders/eu/new}. An empty level is refused -- so no
 * leading or trailing separator, and no {@code //} -- because every empty level anybody has ever
 * written was a typo, and the alternative is a subscription that silently never matches. MQTT
 * permits them; this does not, and says so rather than guessing.
 *
 * <p>Case-sensitive, like a property name in a selector and unlike a keyword in one.
 */
public record TopicAddress(List<String> levels) implements Comparable<TopicAddress> {

    /** The character between levels. */
    public static final char SEPARATOR = '/';

    /** Matches exactly one level, in a filter only. */
    public static final String ONE_LEVEL = "+";

    /** Matches the rest of an address, in a filter only, and only last. */
    public static final String MANY_LEVELS = "#";

    /**
     * What the first level of a reserved topic begins with.
     *
     * <p>As with a reserved queue name, such a topic is reached only by writing it out: no wildcard
     * stands for a first level that begins with this. See {@link TopicFilter#matches}.
     */
    public static final String RESERVED_PREFIX = "$";

    /** The longest address this broker will carry, in characters. */
    public static final int MAX_LENGTH = 1024;

    /** The deepest an address may go, in levels. */
    public static final int MAX_LEVELS = 64;

    public TopicAddress {
        Objects.requireNonNull(levels, "levels");
        levels = List.copyOf(levels);
        if (levels.isEmpty()) {
            throw new TopicException("a topic address must name at least one level");
        }
    }

    /**
     * Reads an address, refusing anything a publication may not name.
     *
     * @throws TopicException if it is blank, too long, too deep, holds an empty level, or holds a
     *                        wildcard
     */
    public static TopicAddress parse(String text) {
        if (text == null || text.isEmpty()) {
            throw new TopicException("a topic address must not be empty");
        }
        if (text.length() > MAX_LENGTH) {
            throw new TopicException("a topic address must be at most " + MAX_LENGTH
                    + " characters, and this one is " + text.length());
        }
        List<String> levels = split(text);
        if (levels.size() > MAX_LEVELS) {
            throw new TopicException("a topic address must be at most " + MAX_LEVELS
                    + " levels deep, and '" + text + "' is " + levels.size());
        }
        for (String level : levels) {
            if (level.isEmpty()) {
                throw new TopicException("a topic address must not hold an empty level, and '"
                        + text + "' does; a leading or trailing '" + SEPARATOR + "' makes one");
            }
            if (level.equals(ONE_LEVEL) || level.equals(MANY_LEVELS)) {
                throw new TopicException("'" + text + "' holds the wildcard '" + level
                        + "', which a subscription may use and a publication may not: publishing"
                        + " to a wildcard would deliver to subscriptions nobody has created yet");
            }
        }
        return new TopicAddress(levels);
    }

    /**
     * Splits on the separator, keeping empty levels so the caller can refuse them by name.
     *
     * <p>Hand-written rather than {@code String.split}, which drops trailing empty strings: a
     * trailing separator is exactly the typo worth reporting, and the library call hides it.
     */
    static List<String> split(String text) {
        List<String> levels = new java.util.ArrayList<>();
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            if (text.charAt(i) == SEPARATOR) {
                levels.add(text.substring(start, i));
                start = i + 1;
            }
        }
        levels.add(text.substring(start));
        return levels;
    }

    /** Whether the text could be read as an address, without the exception if it could not. */
    public static boolean isValid(String text) {
        try {
            parse(text);
            return true;
        } catch (TopicException e) {
            return false;
        }
    }

    /** How many levels deep this address is. */
    public int depth() {
        return levels.size();
    }

    /** The address as it is written on the wire and in the log. */
    public String text() {
        return String.join(String.valueOf(SEPARATOR), levels);
    }

    @Override
    public int compareTo(TopicAddress other) {
        return text().compareTo(other.text());
    }

    @Override
    public String toString() {
        return text();
    }
}
