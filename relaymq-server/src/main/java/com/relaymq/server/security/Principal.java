package com.relaymq.server.security;

import java.util.Objects;
import java.util.Set;

/**
 * Who the broker decided a connection belongs to.
 *
 * <p>Settled once, when the session connects, and never again. A principal that could change while
 * a session was open would mean an authorization decision made at one moment could be relied on at
 * another, which is how confused-deputy bugs start.
 */
public record Principal(String name, Set<String> roles) {

    /** The name used when a broker allows unauthenticated connections. */
    public static final String ANONYMOUS_NAME = "anonymous";

    /**
     * The broker acting on its own behalf.
     *
     * <p>Used where the broker completes work it started itself — handing back a message that
     * raced a consumer's timeout, for instance. {@link AccessPolicy} allows it everything, so no
     * authenticator may ever produce it: the user file refuses this name, which is what keeps it
     * from being something a person can log in as.
     */
    public static final String SYSTEM_NAME = "system";

    /** Names an authenticator must not hand out, because the broker means something by them. */
    public static final Set<String> RESERVED_NAMES = Set.of(ANONYMOUS_NAME, SYSTEM_NAME);

    public Principal {
        Objects.requireNonNull(name, "name");
        roles = Set.copyOf(Objects.requireNonNull(roles, "roles"));
        if (name.isBlank()) {
            throw new IllegalArgumentException("a principal name must not be blank");
        }
    }

    /** The principal of a connection that was not asked to identify itself. */
    public static Principal anonymous() {
        return new Principal(ANONYMOUS_NAME, Set.of(ANONYMOUS_NAME));
    }

    /** The broker itself. Allowed everything, and never the result of authenticating. */
    public static Principal system() {
        return new Principal(SYSTEM_NAME, Set.of(SYSTEM_NAME));
    }

    public boolean isAnonymous() {
        return ANONYMOUS_NAME.equals(name);
    }

    public boolean isSystem() {
        return SYSTEM_NAME.equals(name);
    }

    public boolean hasRole(String role) {
        return roles.contains(role);
    }

    @Override
    public String toString() {
        return name + roles;
    }
}
