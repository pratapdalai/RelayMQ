package com.relaymq.server.security;

import com.relaymq.protocol.Protocol;

import java.util.Objects;

/**
 * Which queues a rule covers.
 *
 * <p>Three forms, and only three: {@code *} for every queue, {@code PREFIX*} for every queue whose
 * name starts with the prefix, and anything else as an exact name. A pattern with a {@code *}
 * anywhere but the end is <em>refused</em> rather than treated as a literal, because an operator who
 * writes {@code ORDERS.*.EU} meant something, and matching it literally would grant nothing while
 * looking like it granted something.
 *
 * <h2>Reserved targets</h2>
 *
 * <p>A wildcard never matches a name beginning with {@code $}. Those name the broker itself rather
 * than a queue, and {@code admin:*} is written by an operator who means "every queue" — reading it
 * as "and also permission to prune the log and reload the user file" would grant more than was
 * asked for, which is the one direction a permission system must never err in. Control of the
 * broker has to be granted by naming {@link Protocol#BROKER_TARGET} outright.
 */
public record QueuePattern(String text, String prefix, boolean matchesEverything) {

    public static final String WILDCARD = "*";

    public QueuePattern {
        Objects.requireNonNull(text, "text");
        Objects.requireNonNull(prefix, "prefix");
    }

    public static QueuePattern parse(String text) {
        String trimmed = Objects.requireNonNull(text, "text").strip();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("a queue pattern must not be blank");
        }
        if (trimmed.equals(WILDCARD)) {
            return new QueuePattern(trimmed, "", true);
        }
        int star = trimmed.indexOf('*');
        if (star == -1) {
            return new QueuePattern(trimmed, trimmed, false);
        }
        if (star != trimmed.length() - 1) {
            throw new IllegalArgumentException("queue pattern '" + trimmed
                    + "' has a '*' that is not at the end; only a trailing '*' is a wildcard, and "
                    + "matching this one literally would grant nothing");
        }
        return new QueuePattern(trimmed, trimmed.substring(0, star), false);
    }

    public boolean matches(String queue) {
        if (queue.startsWith(Protocol.RESERVED_PREFIX)) {
            // A reserved target is matched only by writing it out in full.
            return text.equals(queue);
        }
        if (matchesEverything) {
            return true;
        }
        if (text.endsWith(WILDCARD)) {
            return queue.startsWith(prefix);
        }
        return text.equals(queue);
    }

    @Override
    public String toString() {
        return text;
    }
}
