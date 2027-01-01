package com.relaymq.protocol;

import java.util.Arrays;
import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;

import java.util.Map;
import java.util.Objects;

/**
 * A request from a client.
 *
 * <p>Each variant maps to one queue manager operation. The wire codes are fixed: a new command gets
 * a new code and an existing one is never renumbered or reused, so that a newer client talking to
 * an older server fails with a clear "unknown command" rather than being misread as something else.
 */
public sealed interface Command {

    byte CODE_CONNECT = 0x01;
    byte CODE_DEFINE_QUEUE = 0x02;
    byte CODE_PUT = 0x03;
    byte CODE_GET = 0x04;
    byte CODE_ACK = 0x05;
    byte CODE_NACK = 0x06;
    byte CODE_BEGIN_TRANSACTION = 0x07;
    byte CODE_COMMIT_TRANSACTION = 0x08;
    byte CODE_ROLLBACK_TRANSACTION = 0x09;
    byte CODE_QUEUE_STATS = 0x0A;
    byte CODE_PING = 0x0B;
    byte CODE_PURGE_QUEUE = 0x0C;
    byte CODE_DELETE_QUEUE = 0x0D;
    byte CODE_BROKER_INFO = 0x0E;
    byte CODE_PRUNE_LOG = 0x0F;
    byte CODE_RELOAD_SECURITY = 0x10;
    byte CODE_FETCH_RECORDS = 0x11;
    byte CODE_PROMOTE = 0x12;
    byte CODE_REPLICATION_STATUS = 0x13;
    byte CODE_REQUEST_VOTE = 0x14;
    byte CODE_RELEASE = 0x15;
    byte CODE_CHANGE_MEMBERSHIP = 0x16;
    byte CODE_PUBLISH = 0x17;
    byte CODE_SUBSCRIBE = 0x18;
    byte CODE_UNSUBSCRIBE = 0x19;
    byte CODE_SUBSCRIPTION_STATS = 0x1A;
    byte CODE_PREPARE_TRANSACTION = 0x1B;
    byte CODE_COMMIT_PREPARED = 0x1C;
    byte CODE_ROLLBACK_PREPARED = 0x1D;
    byte CODE_PREPARED_TRANSACTIONS = 0x1E;
    byte CODE_REQUEUE = 0x1F;

    /** Transaction id meaning "not part of a transaction", matching the log's convention. */
    long NO_TRANSACTION = 0L;

    /** This command's wire code. */
    byte code();

    /**
     * Opens a session: says which protocol versions the client speaks, and who is asking. Must be
     * the first command on a connection; anything else before it is refused with
     * {@link ErrorCode#NOT_CONNECTED}.
     *
     * <p>The credentials travel in the first command rather than in a separate handshake, so there
     * is no window in which a connection exists but has no identity attached to it.
     *
     * <p>The generated {@code toString} is safe to log: it delegates to
     * {@link Credentials.Password#toString()}, which redacts the password.
     *
     * @param versions the versions the client speaks. The broker picks one of them.
     */
    record Connect(VersionRange versions, String clientId, Credentials credentials)
            implements Command {

        public Connect {
            Objects.requireNonNull(versions, "versions");
            Objects.requireNonNull(credentials, "credentials");
        }

        /** Connects as a client that speaks one version and no other. */
        public Connect(int protocolVersion, String clientId, Credentials credentials) {
            this(VersionRange.only(protocolVersion), clientId, credentials);
        }

        /** Connects with no credentials, for a broker configured to allow that. */
        public static Connect anonymous(int protocolVersion, String clientId) {
            return new Connect(protocolVersion, clientId, Credentials.anonymous());
        }

        /** Connects with no credentials, offering a choice of versions. */
        public static Connect anonymous(VersionRange versions, String clientId) {
            return new Connect(versions, clientId, Credentials.anonymous());
        }

        @Override
        public byte code() {
            return CODE_CONNECT;
        }
    }

    /** Creates a queue. */
    record DefineQueue(
            String queue,
            boolean persistent,
            int maxRedelivery,
            int maxAbandoned,
            String deadLetterQueue,
            long visibilityTimeoutMillis) implements Command {

        /** A definition from a caller with no opinion about unanswered deliveries. */
        public DefineQueue(String queue, boolean persistent, int maxRedelivery,
                           String deadLetterQueue, long visibilityTimeoutMillis) {
            this(queue, persistent, maxRedelivery, Protocol.DEFAULT_MAX_ABANDONED,
                    deadLetterQueue, visibilityTimeoutMillis);
        }
        @Override
        public byte code() {
            return CODE_DEFINE_QUEUE;
        }
    }

    /**
     * Sends a message. Outside a transaction the server answers only once the message is durable;
     * inside one it answers at once and the message appears on commit.
     */
    record Put(
            String queue,
            byte priority,
            long timeToLiveMillis,
            long txnId,
            Map<String, PropertyValue> properties,
            byte[] body) implements Command {

        public Put {
            properties = Map.copyOf(properties);
            body = body.clone();
        }

        @Override
        public byte[] body() {
            return body.clone();
        }

        @Override
        public byte code() {
            return CODE_PUT;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Put p
                    && priority == p.priority
                    && timeToLiveMillis == p.timeToLiveMillis
                    && txnId == p.txnId
                    && queue.equals(p.queue)
                    && properties.equals(p.properties)
                    && Arrays.equals(body, p.body);
        }

        @Override
        public int hashCode() {
            return Objects.hash(queue, priority, timeToLiveMillis, txnId, properties,
                    Arrays.hashCode(body));
        }
    }

    /**
     * Publishes a message to a topic, for delivery to every subscription that wants it.
     *
     * <p>Separate from {@link Put} rather than a queue name that happens to be a topic. The two
     * answer differently and fail differently: a put names one place and is refused if it is not
     * there, while a publication names a topic that holds nothing and is <em>discarded</em> if
     * nobody is subscribed. Collapsing them would mean a typo in a queue name silently succeeding.
     *
     * <p>{@code topic} may not hold a wildcard; see
     * {@link com.relaymq.api.topic.TopicAddress}.
     */
    record Publish(
            String topic,
            byte priority,
            long timeToLiveMillis,
            long txnId,
            Map<String, PropertyValue> properties,
            byte[] body) implements Command {

        public Publish {
            properties = Map.copyOf(properties);
            body = body.clone();
        }

        @Override
        public byte[] body() {
            return body.clone();
        }

        @Override
        public byte code() {
            return CODE_PUBLISH;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Publish p
                    && priority == p.priority
                    && timeToLiveMillis == p.timeToLiveMillis
                    && txnId == p.txnId
                    && topic.equals(p.topic)
                    && properties.equals(p.properties)
                    && Arrays.equals(body, p.body);
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, priority, timeToLiveMillis, txnId, properties,
                    Arrays.hashCode(body));
        }
    }

    /**
     * Creates a subscription, and with it the queue the subscriber then gets from.
     *
     * <p>The answer carries that queue's name, so a subscriber reads a subscription with the same
     * {@link Get} every other consumer uses. That is the whole of the client-side design: there is
     * no second delivery path for topics, because a subscription is a queue.
     *
     * @param name        the subscriber's own name for it, unique across the broker
     * @param topicFilter which topics it wants, wildcards allowed
     * @param selector    which of those messages it wants, or empty for all of them
     * @param durable     whether it survives a restart of the broker. Either kind outlives the
     *                    connection that made it, and goes on accumulating until {@link Unsubscribe}
     */
    record Subscribe(String name, String topicFilter, String selector, boolean durable)
            implements Command {

        /** No selector: every message the filter covers. */
        public static final String ANY = "";

        public Subscribe {
            selector = selector == null ? ANY : selector;
        }

        public Subscribe(String name, String topicFilter, boolean durable) {
            this(name, topicFilter, ANY, durable);
        }

        public boolean hasSelector() {
            return !selector.isEmpty();
        }

        @Override
        public byte code() {
            return CODE_SUBSCRIBE;
        }
    }

    /**
     * Removes a subscription and everything waiting on it.
     *
     * <p>JMS's {@code unsubscribe}. A durable subscription accumulates until this arrives, which is
     * what makes it durable and also what makes forgetting to call this a way to fill a disk.
     */
    record Unsubscribe(String name) implements Command {
        @Override
        public byte code() {
            return CODE_UNSUBSCRIBE;
        }
    }

    /**
     * Asks for the next message, leasing it to this client.
     *
     * <p>{@code waitMillis} is how long the broker may hold the request open when the queue is
     * empty. {@link #NO_WAIT} answers immediately, which is what a poller wants; anything else
     * parks the request until a message arrives or the wait runs out, which is what a consumer
     * wants and what keeps an idle consumer from spinning.
     *
     * <p>The broker caps the wait at its own limit, so a client cannot pin a request open forever.
     */
    /**
     * Lists the subscriptions this broker is routing publications to.
     *
     * <p>Carries no arguments, like {@link BrokerInfo}: there is one subscription set and a caller
     * either may see a subscription or may not. Which ones come back is decided by the same
     * {@link com.relaymq.server.security.Permission#BROWSE} check the queue listing uses, applied to
     * each subscription's topic filter rather than to the queue behind it -- so a principal sees the
     * subscriptions on topics it may read and no others, and the reply never names a queue the
     * caller could not have asked about directly.
     *
     * <p>Added for the administration API, which cannot show an operator a broker with topics while
     * being unable to list what is subscribed to them. Putting it in the protocol rather than
     * reading the manager from the HTTP layer is what gives the CLI and every other client the same
     * listing, and keeps the permission check in the one place that is tested.
     */
    record SubscriptionStats() implements Command {
        @Override
        public byte code() {
            return CODE_SUBSCRIPTION_STATS;
        }
    }

    record Get(String queue, long waitMillis, String selector) implements Command {

        /** Answer at once, even if the queue is empty. */
        public static final long NO_WAIT = 0L;

        /** No selector: any message will do. */
        public static final String ANY = "";

        public Get {
            if (waitMillis < 0) {
                throw new IllegalArgumentException("waitMillis must not be negative, got " + waitMillis);
            }
            // Normalised here rather than at each reader, so that "no selector" has one spelling on
            // the wire and a client that sends a null and one that sends "" are the same request.
            selector = selector == null ? ANY : selector;
        }

        /** A Get with no selector. */
        public Get(String queue, long waitMillis) {
            this(queue, waitMillis, ANY);
        }

        /** A Get that does not wait. */
        public static Get immediate(String queue) {
            return new Get(queue, NO_WAIT, ANY);
        }

        /** Whether this get is limited to messages matching a selector. */
        public boolean hasSelector() {
            return !selector.isEmpty();
        }

        public boolean wantsToWait() {
            return waitMillis > NO_WAIT;
        }

        @Override
        public byte code() {
            return CODE_GET;
        }
    }

    /** Confirms a message is handled. */
    record Ack(String queue, long messageId, long txnId) implements Command {
        @Override
        public byte code() {
            return CODE_ACK;
        }
    }

    /** Returns a message unhandled, for redelivery or dead-lettering. */
    record Nack(String queue, long messageId) implements Command {
        @Override
        public byte code() {
            return CODE_NACK;
        }
    }

    /**
     * Returns a message without saying anything against it.
     *
     * <p>The difference from {@link Nack} is which count it advances, and that is the difference
     * between a message coming back and a message being on its way to the dead letter queue. A
     * consumer that looked at a message and could not handle it sends {@code Nack}; one that is
     * handing the message back unexamined -- shutting down, browsing, or finding it is not its work
     * after all -- sends this, and the message is requeued with neither count touched.
     *
     * <p>Not part of a transaction, deliberately. A release says the consumer did nothing with the
     * message, and nothing is not work a transaction has to hold together.
     */
    record Release(String queue, long messageId) implements Command {
        @Override
        public byte code() {
            return CODE_RELEASE;
        }
    }

    /** Starts a transaction, owned by this session. */
    record BeginTransaction() implements Command {
        @Override
        public byte code() {
            return CODE_BEGIN_TRANSACTION;
        }
    }

    record CommitTransaction(long txnId) implements Command {
        @Override
        public byte code() {
            return CODE_COMMIT_TRANSACTION;
        }
    }

    /**
     * Promises that a transaction can be committed, under a transaction manager's branch name.
     *
     * <p>After the broker answers this, the transaction is in doubt there and only
     * {@link CommitPrepared} or {@link RollbackPrepared} can end it -- not a disconnect, not a
     * restart, not this session going away. A client that sends this and then vanishes has not
     * cancelled anything.
     *
     * <p>The branch is sent as its three fields rather than as text. The identifier is written to
     * the broker's log and read back by a transaction manager that may be a different process on a
     * different machine, and a value that has to survive a text round-trip at every hop is a
     * conversion that can go wrong at every hop.
     */
    record PrepareTransaction(long txnId, Xid xid) implements Command {

        public PrepareTransaction {
            Objects.requireNonNull(xid, "a prepare must name the branch it prepares");
        }

        @Override
        public byte code() {
            return CODE_PREPARE_TRANSACTION;
        }
    }

    /** Commits a branch the broker has prepared, whether or not it has restarted since. */
    record CommitPrepared(Xid xid) implements Command {

        public CommitPrepared {
            Objects.requireNonNull(xid, "a branch identifier is required");
        }

        @Override
        public byte code() {
            return CODE_COMMIT_PREPARED;
        }
    }

    /** Rolls back a branch the broker has prepared, returning its messages for redelivery. */
    record RollbackPrepared(Xid xid) implements Command {

        public RollbackPrepared {
            Objects.requireNonNull(xid, "a branch identifier is required");
        }

        @Override
        public byte code() {
            return CODE_ROLLBACK_PREPARED;
        }
    }

    /**
     * Asks which branches are in doubt on this broker: XA's {@code recover}.
     *
     * <p>What a transaction manager sends after its own crash, to find the work it left behind. A leader
     * that waits for replicas answers when they have what it says, or {@code NOT_REPLICATED}.
     */
    record PreparedTransactions() implements Command {
        @Override
        public byte code() {
            return CODE_PREPARED_TRANSACTIONS;
        }
    }

    record RollbackTransaction(long txnId) implements Command {
        @Override
        public byte code() {
            return CODE_ROLLBACK_TRANSACTION;
        }
    }

    /** Asks for queue statistics; a blank name asks for every queue. */
    record QueueStats(String queue) implements Command {
        @Override
        public byte code() {
            return CODE_QUEUE_STATS;
        }

        public boolean isForAllQueues() {
            return queue == null || queue.isBlank();
        }
    }

    /** Checks the connection is alive and the broker is answering. */
    record Ping() implements Command {
        @Override
        public byte code() {
            return CODE_PING;
        }
    }

    /**
     * Discards every message on a queue, keeping the queue.
     *
     * <p>Carries the queue name rather than relying on the session having selected one, so that a
     * command this destructive cannot be made to apply to the wrong queue by a mistake about
     * connection state.
     */
    record PurgeQueue(String queue) implements Command {
        @Override
        public byte code() {
            return CODE_PURGE_QUEUE;
        }
    }

    /** Removes a queue and everything on it. */
    record DeleteQueue(String queue) implements Command {
        @Override
        public byte code() {
            return CODE_DELETE_QUEUE;
        }
    }

    /**
     * Moves messages off a dead letter queue, back to where they came from or to a queue that is named.
     *
     * <p>One request moves part of a long queue and the answer says where it stopped, so that whoever
     * wants all of it asks again from there. New in version 14: a broker that speaks nothing newer than 13 closes
     * the connection on it, so a client looks at the version first.
     *
     * @param queue  the queue to take them from
     * @param target the queue to put them on, or empty for the one each of them came from
     * @param max    the most to move, which the broker has a limit of its own on
     * @param after  the {@code next} of the answer before, or empty to begin at the front
     */
    record Requeue(String queue, String target, int max, String after) implements Command {
        public Requeue {
            target = target == null ? "" : target;
            after = after == null ? "" : after;
        }

        @Override
        public byte code() {
            return CODE_REQUEUE;
        }
    }

    /** Asks what the broker as a whole is doing: its version, its log, and its totals. */
    record BrokerInfo() implements Command {
        @Override
        public byte code() {
            return CODE_BROKER_INFO;
        }
    }

    /**
     * Asks the broker to discard the parts of its log that recovery no longer reads.
     *
     * <p>Exposed as a command because the operator, not the broker, knows when the disk cost of a
     * long log has become the pressing problem. The broker prunes on its own timer as well.
     */
    record PruneLog() implements Command {
        @Override
        public byte code() {
            return CODE_PRUNE_LOG;
        }
    }

    /**
     * A replica asking its leader for log records.
     *
     * <p>The replica pulls rather than the leader pushing. It costs a round trip of latency and buys
     * three things: the leader needs no configured list of replica addresses, a replica behind a
     * firewall still works, and {@code fromSequence} doubles as the replica's acknowledgement — it
     * would not ask for record N if it did not have everything below N on disk. One command does
     * both jobs, so there is no way for a replica's reported position and its real one to disagree.
     *
     * <p>{@code waitMillis} parks the fetch when the leader has nothing new, exactly as it does for
     * a consumer's {@code Get}. Without it a caught-up replica would poll in a loop and the cost of
     * following would be paid continuously rather than when there is something to follow.
     *
     * <p>{@code lastEpoch} is what makes this safe once more than one broker can win a leadership.
     * It is the epoch of the record just below {@code fromSequence}, and the leader ships nothing
     * until it agrees: two logs of the same length written under different leaderships are different
     * logs, so a position alone says nothing about whether they match. This is Raft's consistency
     * check, asked by the follower rather than asserted by the leader.
     *
     * @param replicaId    stable name of the replica, so the leader can count it towards a quorum
     * @param fromSequence the first sequence wanted, and an acknowledgement of everything below it
     * @param lastEpoch    the epoch the replica holds at {@code fromSequence - 1}, or 0 if its log
     *                     is empty or it cannot say
     * @param maxRecords   the most records to return, capped at {@link Protocol#MAX_FETCH_RECORDS}
     * @param waitMillis   how long the leader may hold the request open when there is nothing new
     * @param logFormat    the newest log format the replica can read. The leader sends nothing to one
     *                     that could not read what it writes: a record with a field the replica does
     *                     not know would be read short, stored, and acknowledged as if it were whole
     * @param epoch        the epoch the replica is in, which may be later than that of any record it
     *                     holds, or 0 from one that does not say. It will take nothing from a leader
     *                     of an earlier one, so a leader told of a later one has been superseded
     * @param lastLeader   who led {@code lastEpoch}, or empty from a replica that does not say or
     *                     cannot. An epoch taken by hand is taken without asking anybody, so two
     *                     brokers can have led one of the same number, and the number alone would
     *                     then call two different logs the same
     */
    record FetchRecords(String replicaId, long fromSequence, long lastEpoch, int maxRecords,
                        long waitMillis, int logFormat, long epoch, String lastLeader)
            implements Command {

        /** The same request, to be answered at once. */
        public FetchRecords withoutWaiting() {
            return new FetchRecords(replicaId, fromSequence, lastEpoch, maxRecords, 0L, logFormat,
                    epoch, lastLeader);
        }

        public FetchRecords {
            if (fromSequence < 0) {
                throw new IllegalArgumentException(
                        "fromSequence must not be negative, got " + fromSequence);
            }
            if (lastEpoch < 0) {
                throw new IllegalArgumentException(
                        "lastEpoch must not be negative, got " + lastEpoch);
            }
            if (epoch < 0) {
                throw new IllegalArgumentException("epoch must not be negative, got " + epoch);
            }
            if (waitMillis < 0) {
                throw new IllegalArgumentException(
                        "waitMillis must not be negative, got " + waitMillis);
            }
        }

        @Override
        public byte code() {
            return CODE_FETCH_RECORDS;
        }
    }

    /**
     * Makes a follower into the leader of a new epoch.
     *
     * <p>Refused by default unless the follower has every record its leader had, because promoting
     * one that is behind discards the records it is missing — records that were acknowledged to
     * clients. {@code force} accepts that loss, and exists because an operator facing a leader that
     * is never coming back may well prefer a queue that is missing its last few messages to a queue
     * nobody can reach. It is spelled out so that the choice is made rather than stumbled into.
     */
    record Promote(boolean force) implements Command {
        @Override
        public byte code() {
            return CODE_PROMOTE;
        }
    }

    /**
     * Asks for this broker's vote in an election.
     *
     * <h2>What a voter checks</h2>
     *
     * <p>Three things, and the third is the one that makes automatic failover safe: the epoch is not
     * behind the voter's own, the voter has not already voted for somebody else in it, and the
     * candidate's log is <em>at least as up to date</em> as the voter's — a later epoch at the end of
     * the log wins outright, and at the same epoch the longer log wins.
     *
     * <p>That last rule is why an election cannot lose an acknowledged record. A record is
     * acknowledged only once a majority holds it, and a candidate needs a majority to win; two
     * majorities of the same cluster always share a member, so any candidate that can win has heard
     * from somebody holding every acknowledged record, and the up-to-dateness rule stops that voter
     * granting its vote to a candidate missing one.
     *
     * <h2>Pre-votes</h2>
     *
     * <p>A {@code preVote} asks "would you vote for me?" without anybody recording anything or moving
     * epoch. A broker cut off from the cluster would otherwise raise its epoch on every election
     * timeout and, on reconnecting, force a healthy leader to stand down for an election it then
     * loses — disruption with no possible benefit. A pre-vote round costs one round trip and stops
     * it, so a partitioned broker disturbs nobody until it can actually win.
     *
     * @param candidateId  who is asking
     * @param epoch        the epoch being contested
     * @param lastSequence one past the candidate's last log record
     * @param lastEpoch    the epoch that record was written in
     * @param preVote      true to ask without binding either side
     */
    record RequestVote(String candidateId, long epoch, long lastSequence, long lastEpoch,
                       boolean preVote) implements Command {

        public RequestVote {
            if (epoch <= 0) {
                throw new IllegalArgumentException("an election epoch is at least 1, got " + epoch);
            }
            if (lastSequence < 0 || lastEpoch < 0) {
                throw new IllegalArgumentException("a log position is not negative");
            }
        }

        @Override
        public byte code() {
            return CODE_REQUEST_VOTE;
        }
    }

    /**
     * Adds a broker to the cluster, or removes one.
     *
     * <p>Taken only by the leader, and only by a cluster that elects its own leader: a fixed-role
     * pair has no membership to change, because which broker leads is configured rather than agreed.
     * The change is carried out as two log records -- see the broker's {@code Membership} -- and the
     * answer comes back when both are committed, which is later than a command usually answers and is
     * the honest moment to report.
     *
     * <p>{@code host} and {@code port} say where the new broker is reached, and are what every other
     * member will use: the address travels in the log so that adding a broker is one command on one
     * machine rather than an edit on all of them. They are ignored when removing.
     */
    record ChangeMembership(boolean add, String brokerId, String host, int port)
            implements Command {

        public ChangeMembership {
            if (brokerId == null || brokerId.isBlank()) {
                throw new IllegalArgumentException("changeMembership needs a broker id");
            }
            host = host == null ? "" : host;
        }

        /** Removes a broker, which needs no address. */
        public static ChangeMembership remove(String brokerId) {
            return new ChangeMembership(false, brokerId, "", 0);
        }

        public static ChangeMembership add(String brokerId, String host, int port) {
            return new ChangeMembership(true, brokerId, host, port);
        }

        @Override
        public byte code() {
            return CODE_CHANGE_MEMBERSHIP;
        }
    }

    /** Asks what this broker's replication role is, and how its replicas are keeping up. */
    record ReplicationStatus() implements Command {
        @Override
        public byte code() {
            return CODE_REPLICATION_STATUS;
        }
    }

    /**
     * Re-reads the user and policy files from disk, and the certificate if there is one.
     *
     * <p>So that revoking someone's access does not require a restart, which is the one time an
     * operator least wants to drop every connection the broker is holding.
     */
    record ReloadSecurity() implements Command {
        @Override
        public byte code() {
            return CODE_RELOAD_SECURITY;
        }
    }
}
