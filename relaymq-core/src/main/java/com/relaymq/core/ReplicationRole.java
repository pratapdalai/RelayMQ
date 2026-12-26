package com.relaymq.core;

/**
 * Whether this queue manager writes its own log or copies somebody else's.
 *
 * <p>There are two roles and no third. A queue manager either has the authority to append to its
 * log, or it is a copy of one that does; anything in between — a replica that accepts the odd write
 * of its own — is how two divergent logs get created, and neither can then be said to be the
 * record of what happened.
 */
public enum ReplicationRole {

    /** Accepts client work and writes the log. There is one of these per epoch. */
    LEADER,

    /**
     * Applies a leader's records and refuses every client operation.
     *
     * <p>Consuming is refused along with producing, not only because a follower must not write but
     * because a follower cannot lease: the message it would hand over may already be in flight on
     * the leader, and two consumers holding the same message is the one thing at-least-once delivery
     * is not allowed to mean.
     *
     * <p>Statistics are served. "Is this replica keeping up?" is a question an operator has to be
     * able to ask of the replica itself, and refusing it would make a follower unobservable in
     * exactly the circumstances where someone needs to look at it.
     */
    FOLLOWER;

    public boolean isLeader() {
        return this == LEADER;
    }
}
