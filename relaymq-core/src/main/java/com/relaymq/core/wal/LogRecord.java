package com.relaymq.core.wal;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.Membership;
import com.relaymq.api.txn.Xid;

import java.util.Map;

/**
 * A single logical entry in the write-ahead log.
 *
 * <p>Every state change to a persistent queue is expressed as one of these records and is durable
 * on disk <em>before</em> the change becomes visible in memory. Recovery is therefore a pure replay:
 * the in-memory queue state is always a deterministic function of the log.
 *
 * <p>Records carrying a {@code txnId} of {@link #AUTOCOMMIT} take effect the moment they are read
 * during replay. Any other {@code txnId} buffers the record until a matching
 * {@link TxnCommit} is seen; a {@link TxnRollback} — or the end of the log — discards it.
 */
public sealed interface LogRecord {

    /** Transaction id reserved for records that are not part of an explicit transaction. */
    long AUTOCOMMIT = 0L;

    /** The transaction this record belongs to, or {@link #AUTOCOMMIT}. */
    long txnId();

    /**
     * A message was enqueued. The body is owned by the record and must not be mutated by callers.
     *
     * <p>{@code deliveryKey} is the sender's own name for this delivery, or null if it gave none.
     * It rides <em>inside</em> this record rather than in one of its own, and that is the whole
     * reason the mechanism works: a crash between storing a message and recording how to recognise
     * its resend would leave the broker holding a message it could no longer identify, which is
     * exactly the duplicate the key exists to prevent. One record cannot be half written.
     */
    record Put(
            long txnId,
            long messageId,
            String queue,
            byte priority,
            long enqueueTime,
            long expiryTime,
            int redeliveryCount,
            Map<String, PropertyValue> properties,
            byte[] body,
            DeliveryKey deliveryKey,
            int abandonedCount) implements LogRecord {

        /** A put no sender claimed, which is every put that did not come in over a recovering link. */
        public Put(long txnId, long messageId, String queue, byte priority, long enqueueTime,
                   long expiryTime, int redeliveryCount, Map<String, PropertyValue> properties,
                   byte[] body) {
            this(txnId, messageId, queue, priority, enqueueTime, expiryTime, redeliveryCount,
                    properties, body, null, 0);
        }

        /** A claimed put of a message that has never been abandoned, which is almost every one. */
        public Put(long txnId, long messageId, String queue, byte priority, long enqueueTime,
                   long expiryTime, int redeliveryCount, Map<String, PropertyValue> properties,
                   byte[] body, DeliveryKey deliveryKey) {
            this(txnId, messageId, queue, priority, enqueueTime, expiryTime, redeliveryCount,
                    properties, body, deliveryKey, 0);
        }
    }

    /**
     * A message was published to a topic, and which subscriptions it went to.
     *
     * <h2>One record, however many subscribers</h2>
     *
     * <p>A publication to five durable subscriptions is one record carrying the body once, not five
     * puts carrying it five times. Two things follow, and both of them matter more than the saved
     * bytes.
     *
     * <p>The first is that fan-out is <em>atomic</em>. One record cannot be half written, so there
     * is no crash that leaves three subscribers holding a message and two not -- the same argument
     * that puts a delivery key inside its put record rather than beside it. Writing a put per
     * subscription would need a transaction around them to get the same thing, which is a commit
     * record per publication and a window in which a reader of the raw log cannot tell a partial
     * fan-out from a rolled back one.
     *
     * <p>The second is that the body is stored once and read back by every copy. Each entry in
     * {@link #fanout} names the message id given to that subscription's copy, and each of those
     * copies points its {@code bodyLocation} at this one record.
     *
     * <h2>Why the fan-out is written down rather than recomputed</h2>
     *
     * <p>Replay could in principle work out which subscriptions matched, because the subscriptions
     * are in the log too and replay is ordered. It does not, and deliberately: recomputing means
     * recovery depends on the matcher and the selector engine behaving identically to the versions
     * that ran when the message was published, for as long as the log lives. Writing down what was
     * decided makes replay a reading rather than a re-derivation, makes a follower's log the same
     * bytes as its leader's by construction, and makes the record say what actually happened -- which
     * is what an operator reading a recovered log needs.
     *
     * <p>Only subscriptions whose queue is persistent appear here. A non-durable subscription is
     * held in memory and never survives the restart this record exists for, so a copy for one would
     * be a copy replay must not make.
     *
     * @param topic      the topic published to, with no wildcards in it
     * @param fanout     the subscription names and the message id each one's copy was given
     */
    record Publish(
            long txnId,
            String topic,
            byte priority,
            long enqueueTime,
            long expiryTime,
            Map<String, PropertyValue> properties,
            byte[] body,
            java.util.List<Fanout> fanout) implements LogRecord {

        public Publish {
            if (fanout == null || fanout.isEmpty()) {
                // A publication nobody is subscribed to is not written at all: there is nothing to
                // deliver and nothing to recover. An empty record would be a message that replay
                // puts nowhere, which is a record whose only effect is to be read.
                throw new IllegalArgumentException(
                        "a publish record must name at least one subscription to deliver to");
            }
            fanout = java.util.List.copyOf(fanout);
        }

        /** The id given to one subscription's copy of a publication. */
        public record Fanout(String subscription, long messageId) {
            public Fanout {
                if (subscription == null || subscription.isBlank()) {
                    throw new IllegalArgumentException("a fanout entry must name a subscription");
                }
            }
        }
    }

    /**
     * A subscription was created, along with everything needed to route to it.
     *
     * <p>Durable subscriptions only. A non-durable one does not survive a restart, and its queue holds
     * nothing on disk, so writing it down would mean recovering a subscription that has lost what was on
     * it, and then having to work out when to remove it.
     *
     * <p>The selector is stored as the text the subscriber wrote, not as anything compiled. A log
     * record is a value that has to be readable by a later version of this broker, and the text is
     * the thing the subscriber can be shown again when asked what it subscribed to.
     */
    record SubscriptionCreate(String name, String topicFilter, String selector)
            implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /**
     * A durable subscription was removed, and its queue with it.
     *
     * <p>Separate from {@link QueueDelete} even though it deletes a queue, because the two answer
     * different questions on replay: this one also removes the routing entry, and a log holding the
     * queue delete alone would come back with a subscription that still matches publications and has
     * nowhere to put them.
     */
    record SubscriptionDelete(String name) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /**
     * A sender gave up its claim on a delivery, so the broker may forget the key.
     *
     * <p>Needed because a delivery tag is only unique among a link's <em>unsettled</em> deliveries:
     * once settled, a sender is free to use the tag again, and a broker still holding the old entry
     * would answer the next genuine message with 'already have it' and silently drop it.
     *
     * <p>Unlike the put, this one is safe to lose. A crash between the sender settling and this
     * record reaching disk leaves the key in place, so on recovery the broker still reports the
     * delivery as unsettled, the sender settles it again, and the record is written again. Doing
     * the same thing twice costs nothing; the alternative — inferring settlement — costs a message.
     */
    record DeliverySettled(DeliveryKey deliveryKey) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /**
     * A message was consumed and acknowledged, and may be dropped from the queue.
     */
    record Ack(long txnId, String queue, long messageId) implements LogRecord {
    }

    /**
     * A delivery attempt failed or its lease expired, so the message returned to the ready set with
     * an incremented count. Persisted so that a broker restart cannot reset a poison message's
     * backout count and send it round the redelivery loop forever.
     */
    /**
     * A message went back on its queue for another attempt, with the counts it goes back with.
     *
     * <p>Both counts travel together because a return advances exactly one of them and recovery has
     * to know which: a message whose consumer vanished must not come back looking as though a
     * consumer had failed at it.
     */
    record Redeliver(String queue, long messageId, int redeliveryCount, int abandonedCount)
            implements LogRecord {

        /** A return written before abandonment was counted separately. */
        public Redeliver(String queue, long messageId, int redeliveryCount) {
            this(queue, messageId, redeliveryCount, 0);
        }
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** All records sharing this transaction id are now durable and must be applied. */
    record TxnCommit(long txnId) implements LogRecord {
    }

    /**
     * This transaction is prepared: the broker has promised it can be committed, under a transaction
     * manager's branch name, and may no longer decide its outcome for itself.
     *
     * <p>Everything else in this log is a statement about what happened. This is a statement about
     * what <em>will</em> happen if asked, and it is the only record whose absence and presence both
     * mean something durable: without it, replay reaching the end of the log throws the transaction
     * away, because nobody was ever promised otherwise; with it, replay must keep the transaction
     * and everything it holds, for as long as it takes somebody to say which way it went.
     *
     * <p>Forced like a commit, and for exactly the same reason. The moment a transaction manager is
     * told "prepared" it may commit another resource manager's branch on the strength of it, so the
     * promise has to be on the disk before the answer goes out. A prepare that was lost in a crash
     * after being acknowledged is the one failure two-phase commit exists to prevent.
     *
     * <p>The branch name is here rather than in a side file because it is the only thing that can
     * reunite a recovering transaction manager with the work it left behind. See {@link Xid}.
     */
    record TxnPrepare(long txnId, Xid xid) implements LogRecord {

        public TxnPrepare {
            if (xid == null) {
                throw new IllegalArgumentException(
                        "a prepare record must name the branch it prepared");
            }
            if (txnId == AUTOCOMMIT) {
                // There is nothing to prepare: a record outside a transaction has already happened.
                throw new IllegalArgumentException(
                        "a prepare record must name a transaction, not " + AUTOCOMMIT);
            }
        }
    }

    /**
     * The cluster's membership changed at this point in the log.
     *
     * <p>In the log rather than in a configuration file because it decides what a majority is, and
     * every broker has to agree about that or two of them can each win the same election. See
     * {@link Membership} for why one such record is never enough and a change is written as two.
     *
     * <p>A configuration takes effect the moment a broker <em>holds</em> this record, not when it is
     * committed. That looks wrong and is the thing that makes the scheme safe: a broker that waited
     * for the commit would still be counting the old majority while the leader counted the new one,
     * and the commit it was waiting for would be computed under a rule the two of them did not share.
     * The cost is that an uncommitted change can be undone by a leader that never saw it, which
     * replay handles the same way it handles any other truncated record.
     */
    record MembershipChange(Membership membership) implements LogRecord {

        public MembershipChange {
            if (membership == null || membership.isEmpty()) {
                throw new IllegalArgumentException(
                        "a membership record must name at least one broker");
            }
        }

        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** All records sharing this transaction id must be discarded. */
    record TxnRollback(long txnId) implements LogRecord {
    }

    /**
     * A new leader took over at this point in the log.
     *
     * <p>Written as the first record of every leadership, so the log says who wrote what and when
     * authority changed. Two things rest on it: a replica can tell whether a stream of records comes
     * from the leader it believes in or from one that has been superseded, and an operator reading a
     * recovered log can see where a failover happened.
     *
     * <p>Epochs only ever increase. A record stream claiming an epoch below the highest a replica
     * has seen comes from a leader that no longer is one, and is refused rather than applied.
     */
    record EpochBegin(long epoch, String leaderId) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /**
     * Every message on a queue was discarded by an administrator.
     *
     * <p>One record, whatever the depth. The alternative — an acknowledgement per message — would
     * make purging a deep queue cost as much as filling it did, and would be the slowest operation
     * in the broker precisely when someone is reaching for it to recover from a flood.
     *
     * <p>Replay is ordered, so this needs no watermark: whatever was put before it is cleared, and
     * whatever was put after it is not.
     */
    record QueuePurge(String queue) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** A queue and everything on it was removed. */
    record QueueDelete(String queue) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** A queue was created, along with the configuration it was created with. */
    record QueueDefine(
            String queue,
            int maxRedelivery,
            int maxAbandoned,
            String deadLetterQueue,
            long visibilityTimeoutMillis) implements LogRecord {

        /**
         * {@code maxAbandoned} of a queue defined before that limit existed.
         *
         * <p>A sentinel rather than the default itself, because the default lives with the rest of a
         * queue's settings and this package is the layer underneath those. Whoever replays the
         * record substitutes the current default; this says only that the log does not know.
         */
        public static final int UNRECORDED = -1;
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }
}
