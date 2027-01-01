package com.relaymq.protocol;

import java.util.Arrays;
import java.util.List;
import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;

import java.util.Map;
import java.util.Objects;

/**
 * An answer from the server.
 *
 * <p>Exactly one response is sent per command, carrying that command's correlation id. The exception
 * is an {@link Error} about the connection itself, which carries 0 and is the last thing on it: after
 * a frame that could not be read, or when the client's user has been removed or changed. Response
 * codes have their high bit set, so a frame seen on its own is obviously an answer rather than a
 * request.
 *
 * <p>There is deliberately no "accepted, will confirm later" response. A client that has been told
 * its persistent put succeeded has been told the message is on disk, and nothing weaker is
 * reported as success.
 */
public sealed interface Response {

    byte CODE_CONNECTED = (byte) 0x81;
    byte CODE_OK = (byte) 0x82;
    byte CODE_PUT_ACCEPTED = (byte) 0x83;
    byte CODE_DELIVERED = (byte) 0x84;
    byte CODE_NO_MESSAGE = (byte) 0x85;
    byte CODE_TRANSACTION_BEGUN = (byte) 0x86;
    byte CODE_STATS = (byte) 0x87;
    byte CODE_PONG = (byte) 0x88;
    byte CODE_PURGED = (byte) 0x89;
    byte CODE_BROKER_INFO = (byte) 0x8A;
    byte CODE_PRUNED = (byte) 0x8B;
    byte CODE_RECORDS = (byte) 0x8C;
    byte CODE_PROMOTED = (byte) 0x8D;
    byte CODE_REPLICATION = (byte) 0x8E;
    byte CODE_ERROR = (byte) 0x8F;
    byte CODE_VOTE = (byte) 0x90;
    byte CODE_LOG_MISMATCH = (byte) 0x91;
    byte CODE_MEMBERSHIP = (byte) 0x92;
    byte CODE_RESEED = (byte) 0x93;
    byte CODE_PUBLISHED = (byte) 0x94;
    byte CODE_SUBSCRIBED = (byte) 0x95;
    byte CODE_SUBSCRIPTIONS = (byte) 0x96;
    byte CODE_PREPARED_TRANSACTIONS = (byte) 0x97;
    byte CODE_REQUEUED = (byte) 0x98;

    byte code();

    /**
     * The session is open, and this is the version agreed: the newest that both ends speak, and the
     * one that decides the shape of every frame from here on.
     */
    record Connected(int protocolVersion, String sessionId) implements Response {
        @Override
        public byte code() {
            return CODE_CONNECTED;
        }
    }

    /** The command succeeded and has nothing to return. */
    record Ok() implements Response {
        @Override
        public byte code() {
            return CODE_OK;
        }
    }

    /**
     * The publication was accepted, and how many subscriptions it reached.
     *
     * <p>The count is the answer, and zero is a legitimate one: a topic holds nothing, so a
     * publication nobody is subscribed to is discarded rather than kept or refused. Reporting the
     * number is what lets a publisher tell "delivered to three subscribers" from "delivered to
     * none", which is otherwise invisible and is the first thing anybody asks about a topic.
     */
    record Published(int delivered) implements Response {
        @Override
        public byte code() {
            return CODE_PUBLISHED;
        }
    }

    /**
     * The subscription exists, and this is the queue to get from.
     *
     * <p>Naming the queue is what keeps the client side small: a subscriber reads its subscription
     * with the ordinary {@link Command.Get}, selector and long poll and all, because a subscription
     * is a queue.
     */
    record Subscribed(String subscription, String queue) implements Response {
        @Override
        public byte code() {
            return CODE_SUBSCRIBED;
        }
    }

    /** The message was accepted, and is durable unless it was transactional. */
    record PutAccepted(long messageId) implements Response {
        @Override
        public byte code() {
            return CODE_PUT_ACCEPTED;
        }
    }

    /** A message, now leased to this client until it is acknowledged or the lease lapses. */
    record Delivered(
            long messageId,
            String queue,
            byte priority,
            long enqueueTime,
            long expiryTime,
            int redeliveryCount,
            int abandonedCount,
            Map<String, PropertyValue> properties,
            byte[] body) implements Response {

        public Delivered {
            properties = Map.copyOf(properties);
            body = body.clone();
        }

        @Override
        public byte[] body() {
            return body.clone();
        }

        @Override
        public byte code() {
            return CODE_DELIVERED;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Delivered d
                    && messageId == d.messageId
                    && priority == d.priority
                    && enqueueTime == d.enqueueTime
                    && expiryTime == d.expiryTime
                    && redeliveryCount == d.redeliveryCount
                    && queue.equals(d.queue)
                    && properties.equals(d.properties)
                    && Arrays.equals(body, d.body);
        }

        @Override
        public int hashCode() {
            return Objects.hash(messageId, queue, priority, enqueueTime, expiryTime,
                    redeliveryCount, properties, Arrays.hashCode(body));
        }
    }

    /**
     * The queue had nothing ready.
     *
     * <p>Distinct from {@link Ok} so a client can tell "nothing to do" from "your request was
     * accepted", and distinct from an error because an empty queue is not a failure.
     */
    record NoMessage() implements Response {
        @Override
        public byte code() {
            return CODE_NO_MESSAGE;
        }
    }

    record TransactionBegun(long txnId) implements Response {
        @Override
        public byte code() {
            return CODE_TRANSACTION_BEGUN;
        }
    }

    /** One queue's counters. */
    /**
     * @param held messages in flight that are being kept for consumers which have gone, waiting to
     *             see whether their links come back. Part of {@code inFlight}, reported separately
     *             because a held delivery and a leaked lease look identical without it.
     * @param inDoubt messages in flight that a prepared transaction has promised away. Also part of
     *                {@code inFlight}, and reported separately for the same reason: nobody is going
     *                to acknowledge one of these, because its outcome was decided elsewhere and has
     *                not arrived. A figure that will not come down without a transaction manager's
     *                help, or an administrator's.
     */
    record QueueDepth(
            String queue,
            boolean persistent,
            int depth,
            int inFlight,
            int held,
            int inDoubt,
            long totalEnqueued,
            long totalAcknowledged) {
    }

    /**
     * One subscription, as an operator needs to see it.
     *
     * <p>The queue is reported even though it is derivable from the name, because it is the name an
     * operator will see in the queue listing, in the metrics and in the log, and leaving them to
     * join the two by hand is how a support call starts.
     *
     * @param selector the selector text, or empty for all messages
     */
    record SubscriptionInfo(
            String name,
            String topicFilter,
            String selector,
            boolean durable,
            String queue,
            int depth,
            int inFlight) {
    }

    record Subscriptions(List<SubscriptionInfo> subscriptions) implements Response {

        public Subscriptions {
            subscriptions = List.copyOf(subscriptions);
        }

        @Override
        public byte code() {
            return CODE_SUBSCRIPTIONS;
        }
    }

    record Stats(List<QueueDepth> queues) implements Response {

        public Stats {
            queues = List.copyOf(queues);
        }

        @Override
        public byte code() {
            return CODE_STATS;
        }
    }

    /**
     * Every branch the broker has prepared and not yet resolved, in the order it prepared them.
     *
     * <p>An empty list is the ordinary answer and is not an error: it means a transaction manager
     * that crashed had nothing outstanding here.
     */
    record PreparedTransactions(List<Xid> branches) implements Response {

        public PreparedTransactions {
            branches = List.copyOf(branches);
        }

        @Override
        public byte code() {
            return CODE_PREPARED_TRANSACTIONS;
        }
    }

    record Pong() implements Response {
        @Override
        public byte code() {
            return CODE_PONG;
        }
    }

    /**
     * A purge or a delete finished, and this is how much went.
     *
     * <p>The count is reported rather than left to be inferred, because it is the only evidence the
     * operator has of what a destructive command actually did: a purge that reports nothing removed
     * is a useful answer, and silence is not.
     */
    record Purged(long messagesRemoved) implements Response {
        @Override
        public byte code() {
            return CODE_PURGED;
        }
    }

    /**
     * What one {@link Command.Requeue} moved, and what became of the messages it did not. All of those
     * are still where they were.
     *
     * @param moved         messages that are on another queue now
     * @param waiting       messages on the dead letter queue now that nobody has, whether or not this
     *                      request came to them
     * @param inFlight      messages that a consumer or an unresolved transaction has
     * @param noSource      messages that do not say which queue they came from
     * @param noQueue       messages from a queue that is no longer there
     * @param notAuthorized messages from a queue the caller may not write to
     * @param queueFull     messages for a queue that is holding as many as it may
     * @param faulty        messages that could not be moved, for a reason that is in the broker's log
     * @param next          what to ask on from, or empty if this came to the end of the queue. For the
     *                      broker to read and nobody else
     */
    record Requeued(int moved, int waiting, int inFlight, int noSource, int noQueue,
                    int notAuthorized, int queueFull, int faulty, String next) implements Response {
        @Override
        public byte code() {
            return CODE_REQUEUED;
        }
    }

    /**
     * What the broker is and what it is holding.
     *
     * <p>One response rather than several so that the numbers are consistent with each other: a
     * depth and a log size read a moment apart would not add up, and an operator comparing them
     * would be chasing a discrepancy the broker invented.
     *
     * <p>The body-cache counters are here for the same reason the unsettled count is: a persistent
     * message's body is read back from the log on delivery, so a broker whose cache is missing on
     * every delivery is doing disk reads an operator would otherwise have no way to see. The hit
     * rate is the number to read, and on a queue being drained from a deep backlog it is expected
     * to be low — that is the design, not a fault. What the numbers answer is whether a *shallow*
     * queue has started paying for reads it should not need to.
     *
     * @param protocolVersion       the newest protocol version the broker speaks, which is not
     *                              necessarily the one this connection is using
     * @param oldestProtocolVersion the oldest it speaks
     * @param logFormat             the log format it writes, and the newest it can read
     */
    record BrokerInfo(
            String version,
            int protocolVersion,
            long uptimeMillis,
            int queues,
            long totalDepth,
            long totalInFlight,
            int openTransactions,
            int parkedRequests,
            int logSegments,
            long logBytes,
            long nextLogSequence,
            long liveMessages,
            int unsettledDeliveries,
            long bodyCacheBytes,
            long bodyCacheMaxBytes,
            long bodyCacheHits,
            long bodyCacheMisses,
            boolean encrypted,
            boolean authenticationRequired,
            int oldestProtocolVersion,
            int logFormat) implements Response {
        @Override
        public byte code() {
            return CODE_BROKER_INFO;
        }
    }

    /** What a prune removed, and what the log looks like now. */
    record Pruned(
            long horizonSequence,
            int segmentsRemoved,
            long bytesReclaimed,
            int segmentsRemaining,
            long bytesRemaining) implements Response {
        @Override
        public byte code() {
            return CODE_PRUNED;
        }
    }

    /**
     * Log records for a replica, exactly as the leader wrote them.
     *
     * <p>{@code leaderNextSequence} is here on every answer, not only when something is wrong, and
     * it is what lets a replica detect that its own log has gone further than its leader's. A
     * replica compares it against its own position on each batch: if the replica is ahead, it holds
     * records the leader does not, and the only honest repair is to discard them.
     *
     * <p>Reporting it in the ordinary response rather than as an error is deliberate. Divergence is
     * discovered by a replica that is behaving correctly, so making it an exceptional path would
     * mean the common case carried no evidence and the check could silently stop being made.
     *
     * @param epoch              the epoch the sending leader holds
     * @param fromSequence       the sequence of the first record returned
     * @param leaderNextSequence where the leader's own log ends
     * @param records            encoded log records, possibly none if the replica is caught up
     */
    record Records(long epoch, long fromSequence, long leaderNextSequence, List<byte[]> records)
            implements Response {

        public Records {
            records = List.copyOf(records);
        }

        @Override
        public byte code() {
            return CODE_RECORDS;
        }

        /** Whether a replica at this position holds records the leader does not. */
        public boolean replicaIsAhead(long replicaNextSequence) {
            return replicaNextSequence > leaderNextSequence;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof Records r)
                    || epoch != r.epoch
                    || fromSequence != r.fromSequence
                    || leaderNextSequence != r.leaderNextSequence
                    || records.size() != r.records.size()) {
                return false;
            }
            for (int i = 0; i < records.size(); i++) {
                if (!Arrays.equals(records.get(i), r.records.get(i))) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            int hash = Objects.hash(epoch, fromSequence, leaderNextSequence, records.size());
            for (byte[] record : records) {
                hash = 31 * hash + Arrays.hashCode(record);
            }
            return hash;
        }

        @Override
        public String toString() {
            // The records themselves are message bodies. Summarised rather than printed, so that
            // logging a replication response cannot put a payload in a log file.
            return "Records[epoch=" + epoch + ", fromSequence=" + fromSequence
                    + ", leaderNextSequence=" + leaderNextSequence
                    + ", records=" + records.size() + "]";
        }
    }

    /** A follower has taken over, in a new epoch. */
    /**
     * What a membership change did, and what the cluster is now.
     *
     * <p>{@code succeeded} false is not an error response: a refusal -- "that broker is already a
     * member", "this one is not the leader" -- comes back here with a reason, because the operator
     * asking needs the current membership either way and an {@code Error} carries no membership.
     * {@code detail} is written to be printed as it stands.
     *
     * <p>The two lists are {@code id@host:port} text rather than a structure, and that is a module
     * boundary rather than laziness: the protocol knows nothing about the broker's own types and
     * gains nothing by learning them for one command. This text is the same form the broker's
     * consensus file uses, for the same reason -- it is read by people.
     *
     * @param members        the cluster as it now stands
     * @param membersLeaving the configuration being left behind, non-empty only while a change is
     *                       in flight and both lists must agree on everything
     */
    record Membership(boolean succeeded, String detail, java.util.List<String> members,
                      java.util.List<String> membersLeaving) implements Response {

        public Membership {
            members = java.util.List.copyOf(members);
            membersLeaving = java.util.List.copyOf(membersLeaving);
        }

        /** Whether a change is in flight, so every decision needs a majority of both lists. */
        public boolean isJoint() {
            return !membersLeaving.isEmpty();
        }

        @Override
        public byte code() {
            return CODE_MEMBERSHIP;
        }
    }

    record Promoted(long epoch, long nextSequence) implements Response {
        @Override
        public byte code() {
            return CODE_PROMOTED;
        }
    }

    /** Where one replica has reached, as the leader last heard it. */
    record ReplicaPosition(
            String replicaId,
            long acknowledgedSequence,
            long millisSinceContact,
            boolean caughtUp) {
    }

    /**
     * This broker's replication role, and what it knows about the others.
     *
     * @param role             {@code leader} or {@code follower}
     * @param epoch            the epoch in force
     * @param leaderId         who leads it, as far as this broker knows
     * @param nextSequence     where this broker's own log ends
     * @param acceptingWrites  whether writes are being accepted right now; a leader that has lost
     *                         contact with the replicas it needs reports false while still being
     *                         the leader
     * @param minimumReplicas  how many replicas a write must reach before it is acknowledged
     * @param state            what this broker is doing in the consensus sense: {@code follower},
     *                         {@code candidate}, {@code leader}, or {@code standalone} where no
     *                         cluster is configured
     * @param votedFor         who this broker voted for in {@link #epoch}, or empty
     * @param clusterSize      how many brokers are in the configured cluster, this one included
     * @param lastEpoch        the epoch of this broker's last log record, which is what an election
     *                         judges it on
     * @param replicas         the replicas this broker is serving, if it is the leader
     */
    record Replication(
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
            List<ReplicaPosition> replicas) implements Response {

        public Replication {
            replicas = List.copyOf(replicas);
        }

        /** How many votes a candidate needs to win, this broker's own included. */
        public int quorum() {
            return clusterSize / 2 + 1;
        }

        @Override
        public byte code() {
            return CODE_REPLICATION;
        }
    }

    /**
     * An answer to {@link Command.RequestVote}.
     *
     * <p>Carries the voter's epoch whether or not the vote was granted, so a candidate that is behind
     * learns it from the refusal and stands down instead of asking again.
     *
     * @param epoch   the epoch the voter holds
     * @param granted whether the vote was given
     * @param voterId who answered
     * @param reason  why not, for the log; never the thing a candidate decides on
     * @param logFormat the newest log format the voter can read. A candidate that writes a newer one
     *                  does not count the vote: it would be elected by brokers that cannot follow it
     */
    record Vote(long epoch, boolean granted, String voterId, String reason, int logFormat)
            implements Response {
        @Override
        public byte code() {
            return CODE_VOTE;
        }
    }

    /**
     * The replica and the leader disagree about the log below the position asked for.
     *
     * <p>Not an error: a disagreement is an ordinary thing to discover after a leadership changes,
     * and it carries the answer rather than only the complaint. {@code resumeFromSequence} is the
     * first sequence of the epoch covering the disputed position — far enough back that the two logs
     * could agree there, so a replica jumps to it in one step instead of walking back one record at a
     * time.
     *
     * @param epoch              the leader's epoch
     * @param resumeFromSequence where the replica should truncate to and resume from
     * @param leaderNextSequence where the leader's own log ends
     * @param discardEpoch       the leader has no part of the epoch the replica's last record is in,
     *                           so the replica discards the whole of it, however far below
     *                           {@code resumeFromSequence} it began. Only the replica knows where
     *                           that is. False to one that would not understand it
     */
    record LogMismatch(long epoch, long resumeFromSequence, long leaderNextSequence,
                       boolean discardEpoch) implements Response {
        @Override
        public byte code() {
            return CODE_LOG_MISMATCH;
        }
    }

    /**
     * The replica cannot be served records from where it is, and should start again from scratch.
     *
     * <p>Sent when what the replica holds is not a prefix of this log and no records this leader
     * still has would make it one -- because the ones that would have to bridge the gap were pruned.
     * There are two ways to arrive here, a replica below the leader's oldest record and a
     * disagreement at a position the leader can no longer date, and they get the same answer because
     * they are the same situation.
     *
     * <p>Not an {@code Error}, which is what this used to be. An error told the replica that
     * something had gone wrong and left an operator to copy a data directory by hand; this tells it
     * what to do, and it can do it itself. A protocol that reports a recoverable situation as a
     * failure makes work for a human being for no reason.
     *
     * <p>Carries the leader's epoch as well as the base, because acting on this means discarding a
     * log: a replica checks that the instruction comes from a leadership at least as current as the
     * one it holds before it destroys anything.
     *
     * @param epoch              the epoch the sending leader holds
     * @param baseSequence       the sequence this leader's log now begins at
     * @param baseEpoch          the epoch of the record at {@code baseSequence}, which becomes the
     *                           replica's epoch floor
     * @param leaderNextSequence where the leader's own log ends
     */
    record Reseed(long epoch, long baseSequence, long baseEpoch, long leaderNextSequence)
            implements Response {
        @Override
        public byte code() {
            return CODE_RESEED;
        }
    }

    /** The command failed. The code is the contract; the text is for logs. */
    record Error(ErrorCode errorCode, String message) implements Response {
        @Override
        public byte code() {
            return CODE_ERROR;
        }
    }
}
