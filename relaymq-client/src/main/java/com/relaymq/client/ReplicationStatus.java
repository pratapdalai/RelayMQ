package com.relaymq.client;

import java.time.Duration;
import java.util.List;

/**
 * What a broker says about its place in a replicated pair.
 *
 * @param role            {@code leader} or {@code follower}
 * @param epoch           the epoch in force; it rises by one with every promotion, and is what fences
 *                        a superseded leader's records out of a replica's log
 * @param leaderId        who leads, as far as this broker knows
 * @param nextSequence    where this broker's own log ends
 * @param acceptingWrites whether writes are being accepted right now. A leader that has lost contact
 *                        with the replicas its write concern requires reports {@code false} while
 *                        still being the leader, which is the state an operator most needs to see
 * @param minimumReplicas how many replicas a write must reach before it is acknowledged
 * @param state           what this broker is doing in the consensus sense: {@code follower},
 *                        {@code candidate} or {@code leader} in a cluster that elects, {@code fixed}
 *                        where the roles are configured, {@code standalone} where there is no second
 *                        broker
 * @param votedFor        who this broker voted for in {@code epoch}, or empty
 * @param clusterSize     how many brokers are in the cluster, this one included; 0 when none is
 *                        configured
 * @param lastEpoch       the epoch of this broker's last log record, which is what an election judges
 *                        it on — a broker with a later one cannot be outvoted by a broker without it
 * @param replicas        the replicas a leader is serving; on a follower, that follower's own
 *                        position against the leader it last heard from
 */
public record ReplicationStatus(
        String role,
        long epoch,
        String leaderId,
        long nextSequence,
        boolean acceptingWrites,
        int minimumReplicas,
        String state,
        String votedFor,
        int clusterSize,
        long lastEpoch,
        List<Replica> replicas) {

    public ReplicationStatus {
        replicas = List.copyOf(replicas);
    }

    /**
     * One replica's position.
     *
     * @param id                   the replica's name
     * @param acknowledgedSequence everything below this sequence is on that replica's disk
     * @param sinceContact         how long since it was last heard from, or null if never
     * @param caughtUp             whether it holds everything the leader does
     */
    public record Replica(String id, long acknowledgedSequence, Duration sinceContact,
                          boolean caughtUp) {

        /** How far behind the leader this replica is, given where the leader's log ends. */
        public long behind(long leaderNextSequence) {
            return Math.max(0, leaderNextSequence - acknowledgedSequence);
        }
    }

    public boolean isLeader() {
        return "leader".equalsIgnoreCase(role);
    }

    /** Whether this broker is in a cluster that elects its own leader. */
    public boolean electsItsLeader() {
        return clusterSize > 0;
    }

    /** How many votes a candidate needs, its own included. */
    public int quorum() {
        return clusterSize / 2 + 1;
    }

    /** Whether every replica holds everything this broker does. */
    public boolean fullyReplicated() {
        return !replicas.isEmpty() && replicas.stream().allMatch(Replica::caughtUp);
    }
}
