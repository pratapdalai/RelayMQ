package com.infymq.server.security;

import java.util.Locale;

/** What a caller may do to a queue. */
public enum Permission {

    /** Put messages on the queue. */
    PUT,

    /**
     * Take messages off the queue: {@code Get}, and the {@code Ack} and {@code Nack} that finish
     * what a get started.
     *
     * <p>One permission rather than three, because they are one operation split across round trips.
     * A caller allowed to get but not to acknowledge could only ever hold messages until their
     * leases lapsed, which is a denial of service dressed as a permission.
     */
    CONSUME,

    /** Read the queue's statistics: its depth, how much is in flight, and its totals. */
    BROWSE,

    /** Create or reconfigure the queue. */
    ADMIN;

    /** Parses a name from a policy file, case-insensitively. */
    public static Permission parse(String text) {
        try {
            return valueOf(text.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("unknown permission '" + text.strip()
                    + "'; expected one of put, consume, browse, admin");
        }
    }

    public String wireName() {
        return name().toLowerCase(Locale.ROOT);
    }
}
