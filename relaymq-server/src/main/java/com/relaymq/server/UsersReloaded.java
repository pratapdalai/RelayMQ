package com.relaymq.server;

import com.relaymq.server.security.Principal;

/**
 * The news, to every open connection, that the user file has been read again.
 *
 * <p>Sent down each connection's own pipeline, so that it is dealt with on the thread that connection
 * lives on, between two of its requests and never in the middle of one. A connection that was being
 * let in at the time finds the news waiting when it has been.
 */
public final class UsersReloaded {

    /** The one there is; it says nothing but that it happened. */
    public static final UsersReloaded EVENT = new UsersReloaded();

    /** What a client is told as its connection is closed over it. */
    public static final String REASON = "this connection's user has been removed or changed since it"
            + " was made; connect again";

    private UsersReloaded() {
    }

    /** What the audit log is told. */
    public static String auditReason(Principal principal) {
        return "connection closed: user " + LogText.value(principal.name())
                + " has been removed or changed";
    }

    @Override
    public String toString() {
        return "UsersReloaded";
    }
}
