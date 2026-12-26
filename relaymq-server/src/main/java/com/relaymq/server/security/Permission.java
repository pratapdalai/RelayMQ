package com.relaymq.server.security;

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
    ADMIN,

    /**
     * Read the raw log, as a replica does.
     *
     * <p>Separate from every other permission and granted on {@link
     * com.relaymq.protocol.Protocol#BROKER_TARGET} rather than on a queue, because a replica reads
     * the log of <em>every</em> queue — bodies included. It is the broadest read there is, and
     * anything that could be mistaken for granting it by accident would be a way to copy the whole
     * broker. It is deliberately not implied by {@code admin}: administering queues and reading
     * everybody's messages are different privileges.
     */
    REPLICATE;

    /** Parses a name from a policy file, case-insensitively. */
    public static Permission parse(String text) {
        try {
            return valueOf(text.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("unknown permission '" + text.strip()
                    + "'; expected one of put, consume, browse, admin, replicate");
        }
    }

    public String wireName() {
        return name().toLowerCase(Locale.ROOT);
    }
}
