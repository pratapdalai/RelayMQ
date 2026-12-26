package com.relaymq.core;

/**
 * An operation that only a leader may perform was asked of a follower.
 *
 * <p>Its own type rather than a plain {@link IllegalStateException} so the answer sent back to a
 * client can say which broker to talk to instead. A client that is told only "illegal state" has to
 * guess, and the guess it usually makes is to retry against the same broker.
 */
public class NotLeaderException extends IllegalStateException {

    private final String leaderId;

    public NotLeaderException(String operation, String leaderId) {
        super("this broker is a follower and cannot " + operation
                + (leaderId == null || leaderId.isBlank()
                        ? "; it does not currently know which broker is the leader"
                        : "; the leader is '" + leaderId + "'"));
        this.leaderId = leaderId == null ? "" : leaderId;
    }

    /** Who the follower believes the leader is, or empty if it does not know. */
    public String leaderId() {
        return leaderId;
    }
}
