package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicAddress;
import com.relaymq.api.topic.TopicFilter;

import com.relaymq.core.queue.BodyCache;
import com.relaymq.core.queue.Deadline;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.MessageQueue;
import com.relaymq.core.queue.MessageFields;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.txn.Transaction;
import com.relaymq.core.txn.TransactionManager;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.wal.CorruptLogException;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.LogWriteFailedException;
import com.relaymq.core.wal.RecordCodec;
import com.relaymq.core.wal.UnsupportedLogFormatException;
import com.relaymq.core.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A queue manager: the unit that owns a set of queues, their log, and the guarantees over both.
 *
 * <p>This is the whole durable core. Every operation that changes persistent state writes to the
 * log and forces it <em>before</em> the change is visible, so the in-memory state is never ahead of
 * disk. The reverse — disk ahead of memory — is fine and is what recovery exists to resolve.
 *
 * <h2>Delivery guarantee</h2>
 *
 * <p>A persistent message that {@link #put} returned normally for will be delivered at least once,
 * surviving process kill and power loss. It is at-least-once rather than exactly-once because a
 * consumer can crash between doing its work and acknowledging, and no broker can tell that apart
 * from crashing before doing the work. Consumers that need exactly-once must deduplicate on
 * {@link Message#id()}, which is stable across redeliveries.
 *
 * <h2>Concurrency</h2>
 *
 * <p>Every public method synchronises on a single lock, with one deliberate exception: the
 * {@code fsync} on the write path happens with that lock <em>released</em>.
 *
 * <h2>Group commit, and why the lock is dropped</h2>
 *
 * <p>An {@code fsync} costs a millisecond or more; everything else here costs microseconds. Forcing
 * the disk while holding the lock therefore put the whole broker behind one disk flush at a time and
 * capped it at a few hundred messages a second however many clients were connected — measured, not
 * assumed: around 640 a second, against 104,000 for the same code with the force taken out.
 *
 * <p>So a durable write is three steps rather than one:
 *
 * <ol>
 *   <li><strong>Log it</strong>, holding the lock. The record is in the page cache and its sequence
 *       is assigned.
 *   <li><strong>Force it</strong>, holding nothing. Other producers go on logging meanwhile, and one
 *       force covers all of them — see {@link WriteAheadLog#syncThrough}.
 *   <li><strong>Apply it</strong>, holding the lock again. Only now is the message on a queue.
 * </ol>
 *
 * <p>Nothing about durability changes: the record is still forced before it is applied, which is the
 * invariant the whole design rests on. What changes is that step 2 no longer excludes anybody.
 *
 * <p>Two consequences have to be reasoned about rather than hoped about.
 *
 * <p><strong>Records are applied out of log order.</strong> Two producers can force concurrently and
 * apply in either order. That is harmless for messages because delivery order is
 * {@code (priority, enqueueTime, id)} — a total order over the messages themselves, not over the
 * order they were inserted in — so the queue sorts them back into the order recovery would produce.
 * It would not be harmless for an operation that clears a queue wholesale, so {@link #purgeQueue},
 * {@link #deleteQueue} and {@link #close} first wait for every logged record to be applied; see
 * {@link #awaitAppliedLog()}.
 *
 * <p><strong>Each apply does exactly what replay does for the same record.</strong> An acknowledgement
 * applies as {@code discard}, which is what {@link #applyRecovered} does, so a lease that lapses
 * while the acknowledgement is being forced leaves live state and recovered state agreeing. A put
 * checks that its queue is still the same object before enqueueing, because a queue deleted and
 * redefined under the same name during the force is a different queue, and replay would not put the
 * message in it.
 *
 * <p>The lock itself is still one lock. With the force outside it, it is no longer what bounds
 * throughput; a paged message store is the next thing, and it is not done.
 */
public final class QueueManager implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(QueueManager.class.getName());

    /** Options for a single put. */
    public record PutOptions(byte priority, Map<String, PropertyValue> properties, Duration timeToLive,
                             long txnId, DeliveryKey deliveryKey) {

        public PutOptions {
            if (properties.containsKey(Message.SOURCE_QUEUE)) {
                properties = new HashMap<>(properties);
                properties.remove(Message.SOURCE_QUEUE);
            }
            properties = Map.copyOf(properties);
        }

        /** Default priority, no properties, no expiry, not transactional, unclaimed. */
        public static PutOptions defaults() {
            return new PutOptions(Message.DEFAULT_PRIORITY, Map.of(), Duration.ZERO,
                    LogRecord.AUTOCOMMIT, null);
        }

        public PutOptions withPriority(int priority) {
            return new PutOptions((byte) priority, properties, timeToLive, txnId, deliveryKey);
        }

        public PutOptions withProperties(Map<String, PropertyValue> properties) {
            return new PutOptions(priority, properties, timeToLive, txnId, deliveryKey);
        }

        public PutOptions withTimeToLive(Duration timeToLive) {
            return new PutOptions(priority, properties, timeToLive, txnId, deliveryKey);
        }

        public PutOptions inTransaction(long txnId) {
            return new PutOptions(priority, properties, timeToLive, txnId, deliveryKey);
        }

        /**
         * Claims this put under a sender's own name for the delivery, so that a resend of it can be
         * recognised instead of stored twice. See {@link DeliveryKey}.
         */
        public PutOptions forDelivery(DeliveryKey deliveryKey) {
            return new PutOptions(priority, properties, timeToLive, txnId, deliveryKey);
        }
    }

    /**
     * What one {@link #requeue} did, and what became of the messages it did not move. All of those are
     * still where they were.
     *
     * @param moved    messages that are on another queue now
     * @param waiting  messages on the dead letter queue now that nobody has, whether or not this came to
     *                 them
     * @param inFlight messages a consumer or an unresolved transaction has
     * @param noSource messages that do not say which queue they came from, because a client put them
     *                 where they are
     * @param noQueue  messages from a queue that no longer exists
     * @param refused  messages from a queue the caller may not write to
     * @param full     messages for a queue that is holding as many as it may
     * @param faulty   messages that could not be moved, for a reason that is in the broker's log
     * @param next     where to go on from, or empty if this came to the end of the queue
     */
    public record Requeued(int moved, int waiting, int inFlight, int noSource, int noQueue,
                           int refused, int full, int faulty, String next) {
    }

    /** What recovery found and did. Worth logging at startup and asserting on in tests. */
    public record RecoveryReport(
            long recordsReplayed,
            int queuesRecovered,
            long messagesRecovered,
            int transactionsDiscarded,
            int transactionsInDoubt,
            long danglingAcks,
            long highestMessageId) {
    }

    /**
     * What a prune removed, and what the log looks like afterwards.
     *
     * <p>{@code horizonSequence} is the position below which every record was provably redundant.
     * Reporting it makes an unproductive prune diagnosable: a horizon stuck near zero means some
     * very old message is still unacknowledged, and the report says so rather than leaving an
     * operator to wonder why the directory never shrinks.
     */
    public record PruneReport(
            long horizonSequence,
            int segmentsRemoved,
            long bytesReclaimed,
            int segmentsRemaining,
            long bytesRemaining) {

        public boolean removedNothing() {
            return segmentsRemoved == 0;
        }
    }

    /** A point-in-time view of the log itself, for monitoring. */
    public record LogStats(
            int segments,
            long bytes,
            long nextSequence,
            long liveMessages,
            int openTransactions,
            int unsettledDeliveries) {
    }

    /** A point-in-time view of one queue, for monitoring. */
    /**
     * A point-in-time view of one queue.
     *
     * @param held messages in flight that are being kept for consumers which have gone, in case
     *             their links are resumed. Reported next to {@code inFlight} rather than folded
     *             into it because the two mean different things to whoever is looking: in flight
     *             is work somebody is doing, held is work nobody is doing yet. Without the
     *             distinction a held delivery looks exactly like a leaked lease, which is the
     *             first thing an operator would try to fix.
     * @param inDoubt messages in flight that a prepared transaction has promised away. Also part of
     *                {@code inFlight}, and reported separately for the same reason: nobody is going
     *                to acknowledge one of these, because its outcome was decided elsewhere and has
     *                not arrived yet. A figure that will not come down on its own.
     */
    public record QueueStats(
            String name,
            boolean persistent,
            int depth,
            int inFlight,
            int held,
            int inDoubt,
            long totalEnqueued,
            long totalAcknowledged) {
    }

    /**
     * Told when a message becomes available on a queue.
     *
     * <p>Exists so a server can park a consumer's request and wake it the moment there is something
     * to deliver, instead of having the consumer ask again in a loop.
     *
     * <h2>What a listener must not do</h2>
     *
     * <p>Listeners are called while the queue manager's lock is held, so one must do no more than
     * hand the news to another thread. Blocking here stalls every other queue operation, and calling
     * back into the queue manager would do the work of the whole broker on whichever thread happened
     * to put a message.
     */
    @FunctionalInterface
    public interface ActivityListener {
        void onQueueActivity(String queue);

        /**
         * Told when this broker stops leading.
         *
         * <p>Nothing will become available here until it leads again, and whoever waits for a message
         * would not hear of it by waiting.
         */
        default void onSteppedDown() {
        }

        /**
         * Told when this broker, which has stopped leading, has dropped all it had and read its log
         * again.
         *
         * <p>Whatever was remembered of it from before is of no use: message ids may be other
         * messages' now, and a subscription that was not durable is not there.
         */
        default void onForgotten() {
        }
    }

    private final List<ActivityListener> activityListeners = new CopyOnWriteArrayList<>();

    /** Registers a listener; see {@link ActivityListener} for what it may do. */
    public void addActivityListener(ActivityListener listener) {
        activityListeners.add(listener);
    }

    public void removeActivityListener(ActivityListener listener) {
        activityListeners.remove(listener);
    }

    private void fireActivity(String queue) {
        tellListeners(listener -> listener.onQueueActivity(queue), queue);
    }

    private void tellListeners(Consumer<ActivityListener> news, String about) {
        for (ActivityListener listener : activityListeners) {
            try {
                news.accept(listener);
            } catch (RuntimeException e) {
                // A broken listener must not fail the put that triggered it: the message is already
                // durable and the caller is entitled to be told it succeeded.
                LOG.log(Level.WARNING, "a queue activity listener failed for " + about, e);
            }
        }
    }

    private final Path dataDirectory;
    private final WriteAheadLog log;
    private final Clock clock;
    private final Map<String, MessageQueue> queues = new LinkedHashMap<>();
    private final TransactionManager transactions = new TransactionManager();
    private final Object lock = new Object();

    /**
     * Where each live message's {@code Put} record sits in the log.
     *
     * <p>This is what makes pruning possible. A segment may only be deleted once every record in it
     * is redundant, and a {@code Put} stops being redundant-free the moment its message is still
     * waiting to be delivered: the lowest entry here is the furthest back recovery would ever have
     * to read. Message ids are unique across queues, so one map covers the whole manager.
     *
     * <p>Entries exist only for messages logged on persistent queues; a non-persistent queue writes
     * nothing, so it pins nothing.
     */
    private final Map<Long, Long> putSequence = new HashMap<>();

    /**
     * Recently used message bodies, so that the common case does not go to the disk.
     *
     * <p>A logged message is held in its queue without its body; the body stays in the log record
     * that already carries it, and is read back when the message is delivered. That is what stops a
     * deep backlog from being a heap problem: a queued message costs a fixed amount of memory
     * whatever its size. This cache is what stops it from being a throughput problem as well, for
     * the queues that drain -- a message put and taken moments later finds its body still here.
     *
     * <p>Nothing that decides what the broker does may read this. See {@link BodyCache}.
     */
    private final BodyCache bodies;

    /**
     * Deliveries a sender has claimed and not yet given up, by the name it claimed them under.
     *
     * <p>This is the broker's half of exactly-once producing: a resend whose key is in here is
     * answered with the message id it already has, instead of becoming a second message. Entries
     * leave only when the sender settles, because until then the sender may still ask again.
     *
     * <p>Rebuilt by replay like everything else, so the answer survives a restart. That is the part
     * that matters: the failure most likely to leave a producer unsure whether its message landed
     * is the one where the broker itself went away, and an index held only in memory would have
     * forgotten precisely when it is needed.
     */
    private final Map<DeliveryKey, Unsettled> unsettled = new LinkedHashMap<>();

    /**
     * The most a message may come to, counting its body, its properties and where it is going.
     *
     * <p>Not a setting. It is what fits in one frame of the wire protocol, 16 MiB, less the fixed
     * fields of whichever record or answer carries it and some room for a move to a dead-letter queue
     * with a longer name. The protocol is not this module's business, so a test in the server module
     * holds the two numbers together.
     */
    public static final int MAX_MESSAGE_BYTES = 16 * 1024 * 1024 - 4 * 1024;

    /**
     * The most a message's body may come to by itself.
     *
     * <p>Also the wire protocol's number, and held to it by the same test. A native client reads no
     * longer a body than this, so one that arrived some other way would fail every such consumer it
     * was offered to.
     */
    public static final int MAX_BODY_BYTES = 16 * 1024 * 1024 - 64 * 1024;

    /** The default ceiling on claimed deliveries; see {@link #limitUnsettledDeliveries(int)}. */
    public static final int DEFAULT_MAX_UNSETTLED_DELIVERIES = 10_000;

    private int maxUnsettledDeliveries = DEFAULT_MAX_UNSETTLED_DELIVERIES;

    /** No limit on how deep a queue may get, which is how a queue manager starts. */
    public static final int UNLIMITED_QUEUE_DEPTH = 0;

    /** The most messages one queue may hold, or {@link #UNLIMITED_QUEUE_DEPTH}. */
    private int maxQueueDepth = UNLIMITED_QUEUE_DEPTH;

    /** The reserve of disk below which nothing new is accepted, or null for none. */
    private FreeSpaceFloor freeSpace;

    /** Puts refused because their queue was full, and writes refused for want of disk. */
    private long refusedQueueFull;
    private long refusedLowSpace;

    /**
     * Claims whose puts are in the log and not yet applied, which is when they join
     * {@link #unsettled}.
     *
     * <p>Not yet a claim that anybody may be told of, because the message is not yet known to be
     * safe. It is kept from the moment its put is written because it may be given up from that
     * moment: a sender can settle a delivery, or close its link, before it has been answered. The
     * record of that has to come straight after the put, and so before any later put under the same
     * tag, or giving up the first would be giving up the second.
     */
    private final Map<DeliveryKey, Unsettled> unsettledInFlight = new HashMap<>();

    /**
     * Keys claimed inside a transaction, which join {@link #unsettled} only if it commits.
     *
     * <p>Kept by replay as well, for the transactions whose records it is holding back. A claim may be
     * given up before its transaction is resolved, and then the commit has none to file.
     */
    private final Map<Long, Map<DeliveryKey, Unsettled>> unsettledInTransaction = new HashMap<>();

    /**
     * Transactions whose commit is in the log and not yet applied, and the position of its record.
     *
     * <p>What they put here is a message this broker has as soon as that record is on the disk. A
     * sender asking again for one meanwhile is asking about that message and not sending another.
     */
    private final Map<Long, Long> committing = new HashMap<>();

    /**
     * What the broker remembers about one claimed delivery.
     *
     * <p>{@code sequence} is the log position of the put, pinned so pruning cannot delete the
     * record this entry was rebuilt from. It is -1 for a message on a non-persistent queue, which
     * pins nothing because there is nothing to rebuild.
     */
    private record Unsettled(long messageId, String queue, long sequence) {
    }

    /**
     * A subscription together with its selector, already compiled.
     *
     * <p>The selector is compiled once, when the subscription is created or replayed, because
     * routing evaluates it on every publication. Compiling per publication would make a broker with
     * fifty subscriptions parse fifty selectors per message, which is the kind of cost that only
     * shows up under load.
     */
    private record Subscribed(Subscription subscription, Selector selector) {

        static Subscribed of(Subscription subscription) {
            return new Subscribed(subscription, subscription.parsedSelector());
        }
    }

    /**
     * Records appended to the log but not yet applied in memory — writes inside the window where
     * the lock is released for the {@code fsync}. Guarded by {@code lock}, and waited on by anything
     * that cannot tolerate an apply landing after it; see {@link #awaitAppliedLog()}.
     */
    private int logWritesInFlight;

    /**
     * Whether this broker has things in memory that are not in its log, or has only read part of it,
     * and must read it again before it follows anybody. See {@link #rebuildFromLog()}.
     */
    private boolean rebuildFirst;

    /** Whether the last reading of the log stopped part of the way, and left part of the queues. */
    private boolean partlyRebuilt;

    /**
     * Where each open transaction's first record sits in the log.
     *
     * <p>Tracked for the same reason, one step removed: a transaction's records are meaningless
     * without each other, so pruning away the first half of an open transaction and keeping its
     * commit record would replay as a commit of nothing. Cleared the moment the transaction
     * resolves, because from then on its records stand or fall with the messages they describe.
     */
    private final Map<Long, Long> transactionFirstSequence = new HashMap<>();

    private long nextMessageId = 1;

    /**
     * What the next delivery is known by.
     *
     * <p>In memory only, like the leases it numbers, and never started again while this broker runs.
     * Message ids are, when a follower's log is cut back and rebuilt, so a number that was given out
     * before that must not come to mean a delivery made after it.
     */
    private long nextLease = MessageQueue.NOT_LEASED + 1;

    /** Leases below this were on queues that have since been rebuilt, and are nobody's. */
    private long leaseFloor = nextLease;

    private RecoveryReport recoveryReport;
    private boolean closed;

    /**
     * Records held until their transaction resolves, shared by recovery and replication.
     *
     * <p>A field rather than a local of {@link #recover} because a follower needs it to outlive a
     * single pass: a transaction can be opened in one batch of replicated records and committed in
     * the next, and buffering that spans batches is exactly what makes a follower's view of a
     * transaction match its leader's.
     */
    private final Map<Long, List<Logged>> uncommitted = new TreeMap<>();

    /**
     * Branches this broker has prepared and not yet resolved, in the order they were prepared.
     *
     * <p>Ordered because it is read by an operator and by a recovering transaction manager, and
     * neither is helped by a different order every time they ask. Keyed by {@link Xid}, which is why
     * that class compares by value rather than by array identity.
     */
    private final Map<Xid, Long> preparedByXid = new LinkedHashMap<>();

    /**
     * Branches whose prepare is on its way to the disk, and the transaction each is for.
     *
     * <p>Taken before the record is written, because the lock is let go of for the length of the force
     * and {@link #preparedByXid} has the branch only afterwards. A second transaction asking for the
     * same name in between was promised it as well, and then one of the two could not be reached.
     *
     * <p>Apart from {@link #preparedByXid}, since nothing here has been promised yet: a branch in this
     * map can be neither listed nor resolved. Whoever put it here takes it away.
     */
    private final Map<Xid, Long> preparing = new HashMap<>();

    /**
     * Records of transactions that were prepared, held through recovery.
     *
     * <p>The sibling of {@link #uncommitted}, and the difference between them is the whole of what
     * preparing buys. Both buffer a transaction's records as replay walks the log; at the end of the
     * log {@link #uncommitted} is thrown away, because an open transaction was never promised
     * anything, and this is not.
     */
    private final Map<Long, List<Logged>> preparedRecords = new TreeMap<>();

    /**
     * The transactions that were open when the last epoch began, which its leader will not commit.
     *
     * <p>Let go of when one more begins and not before, for the sake of one kind of log. A broker of
     * release 0.3.2 or earlier, once in a cluster and then started by itself, could restate an epoch
     * as it pruned that its log had never said began. That reads as a leadership beginning and was not
     * one, and a transaction open across it went on and was committed.
     *
     * <p>Soon enough all the same. No id is given out twice, because a prune writes down how far they
     * have got; see {@link #pruneLog()}. Releases up to 0.3.2 did not, and a leader of theirs could
     * use an id again once its log had been pruned of it and it had started again, which is with
     * another epoch if it is still one of a cluster.
     */
    private final Set<Long> superseded = new HashSet<>();

    /** What each recovered prepared transaction was prepared as. */
    private final Map<Long, Branch> recoveredBranches = new HashMap<>();

    /** The name a transaction was prepared under, and the position of the record that says so. */
    private record Branch(Xid xid, long sequence) {
    }

    /** Messages applied, dangling acks, highest message id; shared by recovery and replication. */
    private final long[] counters = new long[3];

    private long highestTxnId;

    private ReplicationRole role = ReplicationRole.LEADER;
    private long epoch;

    /**
     * Every ready message a selector has been evaluated against, across all gets.
     *
     * <p>Counted because it is the one cost a selector adds that an operator cannot see any other
     * way. Divided into the number of gets, it says how far the average delivery had to look; far
     * above one on a deep queue means consumers are asking for something the queue mostly has not
     * got, and the broker is walking the queue to tell them so.
     *
     * <p>A plain long under {@code lock}, like the other counters here, rather than an atomic: every
     * get holds the lock to poll anyway, so there is no contention to relieve.
     */
    private long selectorScans;

    /**
     * Every subscription this broker routes publications to, by name.
     *
     * <p>A linked map, so the order a publication fans out in is the order the subscriptions were
     * created in -- which is the order the log says, so a replayed fan-out is the fan-out that
     * happened. Nothing depends on that order for correctness, because each copy goes on a queue of
     * its own; it matters because a log whose records can be read back in a different order is a log
     * nobody can check a replica against.
     */
    private final Map<String, Subscribed> subscriptions = new LinkedHashMap<>();

    /**
     * The queues of subscriptions that were not durable and have ended, which are only still here
     * because something on them is out with a consumer. See {@link #retireSubscription}.
     *
     * <p>Apart from {@link #queues}, so that nobody finds one by its name. What its messages were
     * published to went with the subscription, and with it the only thing a right to read them could
     * be checked against. Whoever holds a delivery from one can still say what became of it: see
     * {@link #queueOfDelivery}.
     */
    private final Map<String, MessageQueue> retired = new LinkedHashMap<>();

    /** How many publications were accepted, and what they turned into. */
    private long publications;
    private long publicationCopies;
    private long publicationsDiscarded;

    private String leaderId = "";

    /**
     * Who is in the cluster, as the log last said.
     *
     * <p>Seeded from the consensus file before replay and then overwritten by any membership record
     * the log still holds, which is the right order: the file is a mirror of a record that may since
     * have been pruned, and the log is the authority wherever it still has something to say.
     */
    private Membership membership = Membership.NONE;

    /**
     * The first sequence of each epoch, so the epoch of any record can be found.
     *
     * <p>One entry per leadership, which is a handful of numbers however long the broker runs. It is
     * what makes the agreement check between a leader and a replica possible: comparing log
     * <em>lengths</em> is not enough once more than one broker can win a leadership, because two logs
     * of the same length written under different epochs are different logs.
     *
     * <p>Rebuilt by replay from the {@code EpochBegin} records in the log, and seeded below the
     * oldest surviving record from {@link ConsensusState}'s epoch floor, since pruning deletes the
     * records that would otherwise have said.
     */
    private final java.util.TreeMap<Long, Long> epochStarts = new java.util.TreeMap<>();

    /**
     * Who led each of those epochs, by the same sequences, where the log says.
     *
     * <p>Beside the numbers because the numbers are not always enough. An election gives an epoch to
     * one broker, but a promotion by hand, and a broker started as a fixed leader, take the one after
     * their own without asking, and two of them can take the same. An entry is missing where the
     * record that said was pruned away, and then the number is all there is.
     */
    private final java.util.TreeMap<Long, String> epochLeaders = new java.util.TreeMap<>();

    /** The vote and epoch floor this broker must remember across a crash. */
    private ConsensusState consensus;

    /** What keeps another broker out of {@link #dataDirectory}, from {@link #open} until it is closed. */
    private DataDirectoryLock directoryLock;

    private QueueManager(Path dataDirectory, WriteAheadLog log, Clock clock, long bodyCacheBytes) {
        this.dataDirectory = dataDirectory;
        this.log = log;
        this.clock = clock;
        this.bodies = new BodyCache(bodyCacheBytes);
    }

    /**
     * Opens a queue manager over a data directory, recovering whatever is already there.
     *
     * <p>Returns only once recovery is complete, so a caller that gets a queue manager back is
     * holding one whose queues already reflect every committed change from before the last stop.
     *
     * @throws IOException if another broker is using the directory, among other reasons; see
     *                     {@link DataDirectoryLock}
     */
    public static QueueManager open(Path dataDirectory, WriteAheadLog.Config walConfig, Clock clock)
            throws IOException {
        return open(dataDirectory, walConfig, clock, ReplicationRole.LEADER);
    }

    /**
     * Opens in a given role.
     *
     * <p>A follower recovers exactly as a leader does — its log is a log — and then refuses every
     * client operation until something promotes it.
     */
    public static QueueManager open(Path dataDirectory, WriteAheadLog.Config walConfig, Clock clock,
                                    ReplicationRole role) throws IOException {
        return open(dataDirectory, walConfig, clock, role, BodyCache.DEFAULT_MAX_BYTES);
    }

    /**
     * Opens with a given body cache size.
     *
     * <p>The cache holds message bodies so that a queue which drains does not read the log for every
     * delivery; it changes speed and memory, never behaviour. A broker given zero reads the log for
     * every body, which is the slowest this can be and still correct -- and is how the tests check
     * that the log really is the message store.
     */
    public static QueueManager open(Path dataDirectory, WriteAheadLog.Config walConfig, Clock clock,
                                    ReplicationRole role, long bodyCacheBytes) throws IOException {
        return open(dataDirectory, walConfig, clock, role, bodyCacheBytes,
                LogSegment.FORMAT_VERSION);
    }

    /**
     * Opens as a build writing {@code logFormat} would, so that a test can put two releases in one
     * cluster. Outside tests it is always {@link LogSegment#FORMAT_VERSION}.
     */
    static QueueManager open(Path dataDirectory, WriteAheadLog.Config walConfig, Clock clock,
                             ReplicationRole role, long bodyCacheBytes, int logFormat)
            throws IOException {
        Files.createDirectories(dataDirectory);
        return open(dataDirectory,
                WriteAheadLog.open(dataDirectory.resolve("wal"), walConfig, logFormat),
                clock, role, bodyCacheBytes);
    }

    /** Recovers from {@code log}, which nobody has read yet. Apart so that a test can prepare it. */
    static QueueManager open(Path dataDirectory, WriteAheadLog log, Clock clock,
                             ReplicationRole role, long bodyCacheBytes) throws IOException {
        QueueManager manager = new QueueManager(dataDirectory, log, clock, bodyCacheBytes);
        manager.role = role;
        try {
            if (!Files.exists(dataDirectory.resolve(DataDirectoryLock.FILE_NAME))) {
                // A directory in a newer log format is left as it was found, so that is asked before
                // there is a file more in it. Without the lock, but this only reads, and where there
                // is no file nobody has it locked. Recovery asks again, and that is what decides.
                log.refuseUnreadableFormat();
            }
            manager.directoryLock = DataDirectoryLock.acquire(dataDirectory);
            manager.consensus = ConsensusState.open(dataDirectory);
            manager.recover();
        } catch (IOException | RuntimeException | Error e) {
            try {
                log.close();
            } catch (IOException | RuntimeException closing) {
                e.addSuppressed(closing);
            } finally {
                manager.unlockDirectory();
            }
            if (log.hasFailed()) {
                throw new LogWriteFailedException(e);
            }
            throw e;
        }
        return manager;
    }

    /** Lets another broker have the data directory. Last, when nothing more is written to it. */
    private void unlockDirectory() {
        if (directoryLock != null) {
            directoryLock.close();
        }
    }

    /** Opens with the system clock and assured-delivery log settings. */
    public static QueueManager open(Path dataDirectory) throws IOException {
        return open(dataDirectory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    /**
     * The log format this broker writes, which is also the newest it can read.
     *
     * <p>A replica has to be able to read what its leader writes, and neither can tell from the
     * records: a field added to one that already existed is simply not seen by an older reader. So
     * each says its number, and the leader compares them.
     */
    public int logFormat() {
        return log.formatVersion();
    }

    // ----------------------------------------------------------------------------------------
    // Recovery
    // ----------------------------------------------------------------------------------------

    private void recover() throws IOException {
        // Before replay, so that a membership record pruned away is not a membership forgotten; a
        // later record in the surviving log simply replaces it.
        membership = consensus.membership();
        if (consensus.epochFloorEpoch() > 0) {
            // Below the oldest surviving record nothing says which epoch it belongs to, because the
            // records that said were pruned away. The floor is what was written down instead.
            epochStarts.put(consensus.epochFloorSequence(), consensus.epochFloorEpoch());
        }
        long records = log.recover(this::applyLogRecord);

        // The higher of the two, always. The log says which epoch last wrote to this broker; the
        // consensus file says which epoch this broker last took part in, which is further ahead
        // whenever it voted in an epoch whose leader never got as far as sending it anything.
        // Coming back believing in the earlier of the two would let this broker vote twice.
        if (consensus.epoch() > epoch) {
            epoch = consensus.epoch();
        } else if (epoch > consensus.epoch()) {
            consensus.advanceEpoch(epoch);
        }

        // Anything still buffered belonged to a transaction that was open when the broker stopped,
        // and is discarded: no commit record means the client was never told it committed. A
        // follower keeps its buffer instead, because its leader may yet commit. The record saying so
        // would find nothing here to apply it to, and what it committed would be on this broker's
        // disk and on none of its queues. Taking over as leader is what settles them.
        int abandoned = role.isLeader() ? settleBufferedTransactions() : 0;

        // The log may have carried the membership further than the file did -- the file is written
        // after the record, so a crash between the two leaves the record as the only copy.
        consensus.recordMembership(membership);

        nextMessageId = Math.max(nextMessageId, counters[2] + 1);
        transactions.resumeAfter(highestTxnId);
        recoveryReport = new RecoveryReport(records, queues.size(), counters[0],
                abandoned, preparedByXid.size() + preparedRecords.size(), counters[1], counters[2]);
    }

    /**
     * Applies one log record, whether it came from this machine's log or from a leader's.
     *
     * <p>Recovery and replication go through the same code deliberately. A follower that applied
     * records by a different route than recovery would be a second implementation of the only thing
     * in the system that must be exactly right, and the two would drift — most likely in the
     * handling of transactions, which is where the subtlety is.
     *
     * <p>Transactional records are buffered until their fate is known. During recovery the log ends
     * and the buffer is dropped; while following, the buffer simply waits, because a transaction the
     * leader has not resolved is a transaction that is still open.
     */
    private void applyLogRecord(WriteAheadLog.Location location, LogRecord record) {
        long sequence = location.sequence();
        if (record.txnId() > highestTxnId) {
            highestTxnId = record.txnId();
        }
        switch (record) {
            case LogRecord.EpochBegin begin -> {
                // Seen on the way past: the log records who held authority, and a replica reading
                // its own log on start-up has to come back believing in the same epoch it last saw.
                //
                // At or above, not strictly above. A replica adopts an epoch from the first batch a
                // new leader sends it, before the EpochBegin record itself arrives, so by the time
                // the record is applied the epoch already matches — and the record is the only thing
                // that says *who* holds it. Requiring a strictly greater epoch here left a follower
                // correctly fenced but unable to tell a refused client where to go instead.
                if (begin.epoch() >= epoch) {
                    epoch = begin.epoch();
                    leaderId = begin.leaderId();
                }
                // A leader drops the transactions that were open before its time, and writes nothing
                // about them. Kept here they would wait for an outcome that is never coming, and if
                // their ids were given out again would be committed with somebody else's. One that is
                // prepared goes on. Compared with the epoch before this record, because pruning says
                // the current one over again. Where there is none before it, what is open is from
                // when this log's broker was by itself, and is over as well.
                var before = epochStarts.lowerEntry(sequence);
                if (before == null || begin.epoch() > before.getValue()) {
                    superseded.forEach(uncommitted::remove);
                    superseded.forEach(unsettledInTransaction::remove);
                    superseded.clear();
                    superseded.addAll(uncommitted.keySet());
                }
                // The boundary goes in whatever the comparison above decided. A record's epoch is a
                // fact about the log at that position, not about what this broker currently
                // believes, and the agreement check reads it as such.
                noteEpochStart(sequence, begin.epoch(), begin.leaderId());
            }
            case LogRecord.MembershipChange change -> {
                // In force from the moment this broker holds the record, which is here. Not when it
                // is committed: see LogRecord.MembershipChange for why the obvious order is the
                // unsafe one. The mirror into the consensus file is written by whoever drove the
                // apply, because this method cannot fail and writing a file can.
                membership = change.membership();
            }
            case LogRecord.QueueDefine define -> applyQueueDefine(define);
            case LogRecord.SubscriptionCreate create -> applySubscriptionCreate(create);
            case LogRecord.SubscriptionDelete delete -> {
                // By its name, and whether or not the record that created it is still here: pruning
                // may have taken that one and left messages sent to it, which have rebuilt its queue.
                subscriptions.remove(delete.name());
                String queueName = Subscription.queueNameOf(delete.name());
                MessageQueue queue = queues.remove(queueName);
                if (queue != null) {
                    counters[0] -= queue.depth() + queue.inFlightCount();
                    queue.clear().forEach(this::unpin);
                }
                forgetClaimsOn(queueName);
                dropPutsTo(queueName);
            }
            case LogRecord.QueuePurge purge -> {
                MessageQueue purged = queues.get(purge.queue());
                if (purged != null) {
                    counters[0] -= purged.depth() + purged.inFlightCount();
                    purged.clear().forEach(this::unpin);
                }
            }
            case LogRecord.QueueDelete delete -> {
                MessageQueue deleted = queues.remove(delete.queue());
                forgetClaimsOn(delete.queue());
                // Up to 0.3.2 a subscription's queue could be deleted from under it, after which
                // nothing could be published to its topic. A log that says so has it gone altogether.
                subscriptions.remove(Subscription.subscriptionOfQueue(delete.queue()));
                if (deleted != null) {
                    counters[0] -= deleted.depth() + deleted.inFlightCount();
                    deleted.clear().forEach(this::unpin);
                }
            }
            case LogRecord.TxnPrepare prepare -> {
                // Moved out of the open buffer, not copied: from here on this transaction survives
                // the end of the log, and leaving it in both places would apply it twice if a
                // commit followed.
                List<Logged> buffered = uncommitted.remove(prepare.txnId());
                List<Logged> held = preparedRecords.computeIfAbsent(prepare.txnId(),
                        id -> new ArrayList<>());
                if (buffered != null) {
                    // Added rather than assigned, so that a second prepare record for the same
                    // transaction cannot replace the first one's records with nothing. Writing one
                    // is refused, but replay is where a log this broker did not write is read.
                    held.addAll(buffered);
                }
                recoveredBranches.put(prepare.txnId(), new Branch(prepare.xid(), sequence));
            }
            case LogRecord.TxnCommit commit -> {
                // Either buffer: a commit may follow a prepare, in which case the records are in
                // the prepared one. A transaction cannot be in both.
                List<Logged> buffered = uncommitted.remove(commit.txnId());
                if (buffered == null) {
                    buffered = preparedRecords.remove(commit.txnId());
                }
                recoveredBranches.remove(commit.txnId());
                if (buffered != null) {
                    for (Logged buffer : buffered) {
                        applyRecovered(buffer.location(), buffer.record(), counters);
                    }
                    fileClaimsOf(commit.txnId());
                }
            }
            case LogRecord.TxnRollback rollback -> {
                uncommitted.remove(rollback.txnId());
                preparedRecords.remove(rollback.txnId());
                unsettledInTransaction.remove(rollback.txnId());
                recoveredBranches.remove(rollback.txnId());
            }
            default -> {
                if (record.txnId() == LogRecord.AUTOCOMMIT) {
                    applyRecovered(location, record, counters);
                } else {
                    uncommitted.computeIfAbsent(record.txnId(), id -> new ArrayList<>())
                            .add(new Logged(location, record));
                    if (record instanceof LogRecord.Put put && put.deliveryKey() != null) {
                        claimInTransaction(put.txnId(), put.deliveryKey(),
                                new Unsettled(put.messageId(), put.queue(), location.sequence()));
                    }
                }
            }
        }
    }

    /** A record together with where it was found, which is what pruning needs to know. */
    private record Logged(WriteAheadLog.Location location, LogRecord record) {
    }

    /**
     * Decides the fate of every transaction left buffered by replay.
     *
     * <p>Called wherever a buffer of transactional records stops waiting and has to become state:
     * at the end of a leader's recovery, and on promotion to leader. The two kinds part company here,
     * and the difference is the whole of what preparing buys.
     *
     * <p>An open transaction is dropped. No commit record means its client was never told it
     * committed, so there is nobody to disappoint and nothing to resolve.
     *
     * <p>A prepared one is not, ever. It goes back into doubt exactly as it was, holding its
     * messages, until a transaction manager says which way it went.
     *
     * @return how many open transactions were dropped
     */
    private int settleBufferedTransactions() throws IOException {
        if (partlyRebuilt) {
            rebuildFromLog(); // Or it would lead with half of its messages missing.
        }
        int abandoned = dropOpenTransactions();
        restorePreparedTransactions();
        return abandoned;
    }

    /** Lets go of the buffered records that nothing will ever commit, and of the claims in them. */
    private int dropOpenTransactions() {
        int abandoned = uncommitted.size();
        unsettledInTransaction.keySet().removeAll(uncommitted.keySet());
        uncommitted.clear();
        superseded.clear();
        return abandoned;
    }

    /**
     * Forgets everything that is, or ought to be, in the log, for a replica about to read it again.
     *
     * <p>With it goes what is in no log. Messages on a queue that is not persistent, subscriptions
     * that are not durable and leases were this broker's own while it led, and nobody else has them.
     * Their ids and numbers it did not get from the log either, so the leader that follows hands out
     * the same ones again, and they would be taken for its.
     *
     * <p>Not a resolution of any transaction: nothing is committed and nothing is rolled back.
     * Leaving a prepared one behind would mean a branch this broker claims to hold with no record of
     * it anywhere.
     */
    private void forgetAll() {
        queues.clear();
        subscriptions.clear();
        retired.clear();
        bodies.clear();
        leaseFloor = nextLease;
        putSequence.clear();
        unsettled.clear();
        unsettledInTransaction.clear();
        transactionFirstSequence.clear();
        uncommitted.clear();
        superseded.clear();
        preparedRecords.clear();
        recoveredBranches.clear();
        for (Transaction transaction : transactions.unresolved()) {
            transactions.release(transaction.id());
        }
        preparedByXid.clear();
        counters[0] = 0;
        counters[1] = 0;
        counters[2] = 0;
        highestTxnId = 0;
        nextMessageId = 1;
        tellListeners(ActivityListener::onForgotten, "what this broker no longer has");
    }

    /**
     * Makes this follower what its log says it is.
     *
     * <p>Replayed through the log rather than read back in batches, so that every rebuilt message
     * learns where its body actually sits. Reading encoded records by sequence says what they are but
     * not where they are, and a message whose body stays in the log needs both. This also gets the
     * oldest sequence right for free on a pruned log, which numbering a batch from zero did not.
     *
     * @return the number of records replayed
     */
    private long rebuildFromLog() throws IOException {
        // Both until it is done, for whoever comes next if the log cannot be read.
        rebuildFirst = true;
        partlyRebuilt = true;
        forgetAll();
        String leads = leaderId;
        long replayed = log.replayAll(this::applyLogRecord);
        // Who this broker follows, and not who had the last epoch that is left in its log. That may be
        // itself, and it is what clients are told.
        leaderId = leads;
        // What the log leaves open stays buffered, as it does on any follower: whoever leads now has
        // those records too, and says how it ended.
        nextMessageId = Math.max(nextMessageId, counters[2] + 1);
        transactions.resumeAfter(highestTxnId);
        rebuildFirst = false;
        partlyRebuilt = false;
        return replayed;
    }

    /**
     * Puts every transaction the log says was prepared back into doubt.
     *
     * <p>Run once, at the end of recovery, after the open transactions have been thrown away. This
     * is the half of two-phase commit that the prepare record is written <em>for</em>: without it,
     * preparing would be a promise that lasted exactly as long as the process did, which is no
     * promise at all.
     *
     * <p>Each transaction is rebuilt as the thing it was, not as a special kind of recovered
     * object, so that the commit and rollback paths need no idea that a restart happened in the
     * middle. Its puts go back into the transaction unenqueued and pinned; the messages it
     * acknowledged are reserved again, which is what stops a consumer being handed one of them
     * before the outcome arrives.
     *
     * <p>A branch whose records are all gone -- every queue it touched was deleted, say -- is still
     * restored, with nothing in it. The transaction manager is owed an answer to {@code recover} and
     * a transaction it can resolve, and an empty one resolves either way without doing anything.
     */
    private void restorePreparedTransactions() {
        for (Map.Entry<Long, List<Logged>> entry : preparedRecords.entrySet()) {
            long txnId = entry.getKey();
            Branch branch = recoveredBranches.get(txnId);
            Transaction transaction = transactions.adopt(txnId);
            // It logged a prepare, so by definition it has records in the log and its resolution
            // has to be written down too.
            transaction.markLogged();
            for (Logged logged : entry.getValue()) {
                restorePreparedRecord(transaction, logged);
            }
            // After its records, which are earlier. One that has none left is held in the log by this
            // alone, and a prune would otherwise take the promise with it.
            noteTransactionRecord(txnId, branch.sequence());
            transaction.markPrepared(branch.xid());
            preparedByXid.put(branch.xid(), txnId);
        }
        preparedRecords.clear();
        recoveredBranches.clear();
    }

    /** Replays one record of a prepared transaction into the transaction, not into a queue. */
    private void restorePreparedRecord(Transaction transaction, Logged logged) {
        WriteAheadLog.Location location = logged.location();
        // Pins the whole transaction's records from its earliest, exactly as logging them did, so a
        // prune cannot take away what the eventual commit needs to apply.
        noteTransactionRecord(transaction.id(), location.sequence());
        switch (logged.record()) {
            case LogRecord.Put put -> {
                queueForRecoveredPut(put.queue());
                transaction.addPut(toMessage(put).at(location).withoutBody());
                putSequence.put(put.messageId(), location.sequence());
                if (put.messageId() > counters[2]) {
                    // Counted here and nowhere else: these ids were never handed to applyRecovered,
                    // and a broker that reissued one would give two different messages the same id.
                    counters[2] = put.messageId();
                }
                // Its claim, if there is one, is held aside already, from when this record was read.
                // It goes where the message goes: a commit files it, a rollback drops it, and until
                // then a resend of this delivery is a message the broker does not have.
            }
            case LogRecord.Publish publish -> {
                for (LogRecord.Publish.Fanout copy : publish.fanout()) {
                    String queueName = Subscription.queueNameOf(copy.subscription());
                    queueForRecoveredPut(queueName);
                    transaction.addPut(toMessage(publish, copy).at(location).withoutBody());
                    putSequence.put(copy.messageId(), location.sequence());
                    if (copy.messageId() > counters[2]) {
                        counters[2] = copy.messageId();
                    }
                }
            }
            case LogRecord.Ack ack -> {
                // Recorded whatever became of the queue, so the resolution looks the same as any
                // other; both resolution paths already tolerate a queue that is no longer there.
                transaction.addAck(ack.queue(), ack.messageId(), MessageQueue.NOT_LEASED);
                MessageQueue queue = queues.get(ack.queue());
                if (queue == null) {
                    // The queue went while the transaction was in doubt: nothing to reserve, and
                    // nothing to count either, since deleting it already took its messages out of
                    // the broker's totals.
                    return;
                }
                if (!queue.reserve(ack.messageId(), transaction.id())) {
                    // Nothing to hold: the message is not in this queue any more, which a purge or
                    // a queue delete can do to a prepared transaction. The commit will find nothing
                    // to discard, which is the same answer it gets when a purge races it live.
                    counters[1]++;
                }
            }
            default -> throw new IllegalStateException(
                    "record type cannot belong to a prepared transaction: " + logged.record());
        }
    }

    /** The queue a recovered put belongs on, rebuilt with defaults if its define record is gone. */
    private MessageQueue queueForRecoveredPut(String name) {
        MessageQueue queue = queues.get(name);
        if (queue == null) {
            // The same decision applyRecovered makes for a put with no define: losing a queue's
            // settings is recoverable, losing a message that was acknowledged as persistent is not.
            queue = undefinedQueue(name);
            queues.put(name, queue);
        }
        return queue;
    }

    /**
     * A queue that a record puts a message on before the log has said how it was defined. A pruned log
     * says so at its end.
     *
     * <p>The dead letter queue that the others have by default cannot have itself, and asking for that
     * would stop the broker from starting. Until it is defined it is what {@link #planDeadLetter} makes.
     */
    private static MessageQueue undefinedQueue(String name) {
        return new MessageQueue(name.equals(QueueConfig.DEFAULT_DEAD_LETTER_QUEUE)
                ? new QueueConfig(name, true, Integer.MAX_VALUE, null,
                        QueueConfig.DEFAULT_VISIBILITY_TIMEOUT)
                : QueueConfig.persistent(name));
    }

    /**
     * Releases a resolved transaction's branch name, if it had one.
     *
     * <p>Called from both resolution paths. Forgetting the branch is what makes a second
     * {@code commit} of the same branch answer "no such prepared transaction", which is what XA
     * expects of a resource manager that has already done the work.
     */
    private void forgetBranch(Transaction transaction) {
        Xid xid = transaction.xid();
        if (xid != null) {
            preparedByXid.remove(xid);
        }
    }

    /**
     * Applies a define record, whether or not the queue is already there.
     *
     * <p>Replaying a define over an existing queue updates its settings instead of being ignored.
     * That matters once the log has been pruned: pruning re-states every definition at the end of
     * the log, so a define now routinely arrives <em>after</em> the puts it governs, by which point
     * {@link #applyRecovered} has already conjured the queue with default settings. Ignoring the
     * later define would quietly discard the real redelivery limit and dead letter target.
     */
    private void applyQueueDefine(LogRecord.QueueDefine define) {
        QueueConfig config = new QueueConfig(
                define.queue(),
                true,
                define.maxRedelivery(),
                // A queue defined before this limit existed gets today's default rather than a
                // refusal: the log is telling us it does not know, not that the limit is zero.
                define.maxAbandoned() == LogRecord.QueueDefine.UNRECORDED
                        ? QueueConfig.DEFAULT_MAX_ABANDONED
                        : define.maxAbandoned(),
                define.deadLetterQueue().isEmpty() ? null : define.deadLetterQueue(),
                Duration.ofMillis(define.visibilityTimeoutMillis()));
        MessageQueue existing = queues.get(define.queue());
        if (existing == null) {
            queues.put(define.queue(), new MessageQueue(config));
        } else {
            existing.reconfigure(config);
        }
    }

    /**
     * Rebuilds a durable subscription, and the queue it is delivered into if nothing else has.
     *
     * <p>Replaying a create over one that is already there replaces it, for the same reason a
     * replayed define reconfigures rather than being ignored: a prune re-states every durable
     * subscription at the end of the log, so a create routinely arrives after the publications it
     * routed.
     *
     * <p>A filter or a selector this build cannot read is refused rather than skipped. Skipping
     * would bring the broker back with a subscription that exists, matches nothing and acknowledges
     * nothing, which is a subscriber silently receiving no messages -- the failure this whole design
     * is arranged to avoid.
     */
    private void applySubscriptionCreate(LogRecord.SubscriptionCreate create) {
        Subscription subscription = new Subscription(create.name(),
                TopicFilter.parse(create.topicFilter()), create.selector(), true);
        subscriptions.put(create.name(), Subscribed.of(subscription));
        if (!queues.containsKey(subscription.queueName())) {
            // The define for it was pruned away, or this log never held one. Rebuilt with the
            // settings a subscription queue is always given, which is the same argument the put path
            // makes for conjuring a queue it has no define for: losing the settings is recoverable,
            // losing the messages is not.
            queues.put(subscription.queueName(),
                    new MessageQueue(subscriptionQueueConfig(subscription)));
        }
    }

    private void applyRecovered(WriteAheadLog.Location location, LogRecord record,
                                long[] counters) {
        long sequence = location.sequence();
        switch (record) {
            case LogRecord.Put put -> {
                MessageQueue queue = queues.get(put.queue());
                if (queue == null) {
                    // A put for a queue with no define record. Rather than drop the message, rebuild
                    // the queue with defaults: losing a queue's settings is recoverable, losing a
                    // message that was acknowledged as persistent is not.
                    queue = undefinedQueue(put.queue());
                    queues.put(put.queue(), queue);
                }
                if (queue.findReady(put.messageId()).filter(m -> movedTwice(m, put)).isPresent()) {
                    // Two records putting one message on one queue. Releases up to 0.3.2 could write
                    // them: a message moved to the dead letter queue twice over, because it was
                    // acknowledged twice in a transaction that was rolled back, or refused as its
                    // lease ran out. They are the same message, so one of them is all there is to
                    // keep, and refusing the log for it would be refusing to start. Two messages
                    // that only share an id are not that, and are left to be refused below.
                    LOG.log(Level.WARNING, () -> "message " + put.messageId() + " was moved to "
                            + put.queue() + " twice; keeping one of it");
                    break;
                }
                // Without its body. This is the half of the change that matters most: a broker
                // restarting over a million-message backlog rebuilds an index, not a heap full of
                // payloads, and the bodies stay where recovery found them.
                queue.enqueue(toMessage(put).at(location).withoutBody());
                putSequence.put(put.messageId(), sequence);
                if (put.deliveryKey() != null && put.txnId() == LogRecord.AUTOCOMMIT) {
                    // Rebuilt from the record that created it, which is what makes the answer to
                    // 'did my message arrive' survive the broker going away mid-conversation. A claim
                    // made in a transaction is filed with the others of its commit, because it may
                    // have been given up since.
                    unsettled.put(put.deliveryKey(),
                            new Unsettled(put.messageId(), put.queue(), sequence));
                }
                counters[0]++;
                if (put.messageId() > counters[2]) {
                    counters[2] = put.messageId();
                }
            }
            case LogRecord.Publish publish -> {
                // Read, not recomputed: the record says which subscriptions got this publication and
                // under which ids, so replay does not depend on the matcher or the selector engine
                // still answering the way they did when it was published. See LogRecord.Publish.
                for (LogRecord.Publish.Fanout entry : publish.fanout()) {
                    String queueName = Subscription.queueNameOf(entry.subscription());
                    MessageQueue queue = queues.get(queueName);
                    if (queue == null) {
                        // Same argument as a put with no define: rebuild rather than drop a message
                        // that was acknowledged as persistent. The routing entry may yet arrive -- a
                        // pruned log re-states it after the publications -- and if it does not, the
                        // queue is still reachable by name.
                        queue = new MessageQueue(QueueConfig.persistent(queueName));
                        queues.put(queueName, queue);
                    }
                    // Every copy points at this one record for its body, which is the other half of
                    // writing the publication once.
                    queue.enqueue(toMessage(publish, entry).at(location).withoutBody());
                    putSequence.put(entry.messageId(), sequence);
                    counters[0]++;
                    if (entry.messageId() > counters[2]) {
                        counters[2] = entry.messageId();
                    }
                }
            }
            case LogRecord.Ack ack -> {
                MessageQueue queue = queues.get(ack.queue());
                // discard, not remove: the message has left the queue for good, and counting it
                // keeps totalEnqueued - totalAcknowledged — the figure an operator reads as "still
                // outstanding" — correct. With the mechanical remove, every recovered or replicated
                // acknowledgement went uncounted, so a broker that had restarted reported messages
                // outstanding on a queue that was empty.
                if (queue == null || !queue.discard(ack.messageId())) {
                    // Expected after a prune, not a fault: an acknowledgement outlives the put it
                    // cancels whenever the two landed in different segments and only the older one
                    // fell below the horizon.
                    counters[1]++;
                } else {
                    // Only now. A message keeps its id when it is moved to a dead letter queue, so
                    // the pin of one that is not here may belong to it there.
                    unpin(ack.messageId());
                    counters[0]--;
                }
                if (ack.messageId() > counters[2]) {
                    counters[2] = ack.messageId();
                }
            }
            case LogRecord.DeliverySettled settled -> takeClaim(settled.deliveryKey());
            case LogRecord.Redeliver redeliver -> {
                MessageQueue queue = queues.get(redeliver.queue());
                if (queue != null) {
                    // Re-seat the message with its persisted backout count, so a restart cannot reset
                    // a poison message and send it round the redelivery loop again.
                    Optional<Message> existing = queue.findReady(redeliver.messageId());
                    if (existing.isPresent()) {
                        Message m = existing.get();
                        queue.remove(m.id());
                        // Re-seated, not newly arrived: replaying the log must not inflate the
                        // arrival count, or the statistics would change across a restart.
                        queue.requeue(m.withCountsInLog(
                                redeliver.redeliveryCount(), redeliver.abandonedCount()));
                    }
                }
            }
            default -> throw new IllegalStateException(
                    "record type cannot appear here during recovery: " + record);
        }
    }

    /** Whether a put is a second record of the move that put this message where it is. */
    private static boolean movedTwice(Message there, LogRecord.Put put) {
        PropertyValue source = there.properties().get(Message.SOURCE_QUEUE);
        return source != null && source.equals(put.properties().get(Message.SOURCE_QUEUE))
                && there.enqueueTime() == put.enqueueTime();
    }

    /** One subscription's copy of a replayed publication. */
    private static Message toMessage(LogRecord.Publish publish, LogRecord.Publish.Fanout entry) {
        Message published = new Message(Message.UNASSIGNED_ID, publish.topic(), publish.priority(),
                true, publish.enqueueTime(), publish.expiryTime(), 0, 0, publish.properties(),
                publish.body());
        return published.copyForSubscription(entry.messageId(), entry.subscription(),
                publish.topic());
    }

    private static Message toMessage(LogRecord.Put put) {
        return new Message(put.messageId(), put.queue(), put.priority(), true, put.enqueueTime(),
                put.expiryTime(), 0, 0, put.properties(), put.body())
                .withCountsInLog(put.redeliveryCount(), put.abandonedCount());
    }

    /** What the last recovery found. Never null once {@link #open} has returned. */
    public RecoveryReport recoveryReport() {
        synchronized (lock) {
            return recoveryReport;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Queue administration
    // ----------------------------------------------------------------------------------------

    /**
     * Creates a queue.
     *
     * @throws IllegalStateException if a queue of that name already exists
     */
    public void defineQueue(QueueConfig config) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("create a queue");
            if (Subscription.isSubscriptionQueue(config.name())) {
                // Reserved, because a queue sharing a name with a subscription's backing store would
                // let whoever defined it acknowledge away a subscriber's messages, or have a
                // publication land where nobody is subscribed. The subscription path builds these
                // queues itself and does not come through here.
                throw new IllegalArgumentException("queue names beginning with '"
                        + Subscription.QUEUE_PREFIX + "' are reserved for topic subscriptions, so "
                        + config.name() + " cannot be created; subscribe to the topic instead");
            }
            if (config.hasDeadLetterQueue()
                    && Subscription.isSubscriptionQueue(config.deadLetterQueue())) {
                // What a subscriber is sent comes from its topic and nowhere else. And if the
                // subscription were removed, the next dead letter would make the queue again, to be
                // found by whoever subscribed under that name next.
                throw new IllegalArgumentException("queue names beginning with '"
                        + Subscription.QUEUE_PREFIX + "' are reserved for topic subscriptions, so "
                        + config.deadLetterQueue() + " cannot be a dead letter queue");
            }
            if (queues.containsKey(config.name())) {
                throw new IllegalStateException("queue " + config.name() + " already exists");
            }
            createQueue(config);
        }
    }

    private MessageQueue createQueue(QueueConfig config) throws IOException {
        if (config.persistent()) {
            log.append(defineRecord(config));
            log.sync();
        }
        MessageQueue queue = new MessageQueue(config);
        queues.put(config.name(), queue);
        return queue;
    }

    private static LogRecord.QueueDefine defineRecord(QueueConfig config) {
        return new LogRecord.QueueDefine(
                config.name(),
                config.maxRedelivery(),
                config.maxAbandoned(),
                config.hasDeadLetterQueue() ? config.deadLetterQueue() : "",
                config.visibilityTimeoutMillis());
    }

    /**
     * Discards every message on a queue, leaving the queue itself in place.
     *
     * <p>Destructive and not undoable: this is the operation an administrator reaches for when a
     * queue has filled with messages nobody wants. The queue keeps its settings and its totals, so
     * the statistics still show what passed through it.
     *
     * <p>Messages in flight are discarded too; see {@link MessageQueue#clear()} for why.
     *
     * @return how many messages were discarded
     * @throws IllegalArgumentException if there is no such queue
     */
    public int purgeQueue(String name) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("purge a queue");
            requireQueue(name); // One that is not there is no reason to wait.
            // See deleteQueue: a purge must not land between another thread's append and its apply,
            // or a message replay discards would survive in memory.
            awaitAppliedLog("purge a queue");
            MessageQueue queue = requireQueue(name);
            int depth = queue.depth() + queue.inFlightCount();
            if (queue.config().persistent()) {
                log.append(new LogRecord.QueuePurge(name));
                log.sync();
            }
            queue.clear().forEach(this::unpin);
            LOG.log(Level.INFO, () -> "purged " + depth + " message(s) from " + name);
            return depth;
        }
    }

    /** The most messages one {@link #requeue} moves. */
    public static final int MAX_REQUEUED_AT_ONCE = 256;

    /** The bytes of bodies after which one {@link #requeue} moves no more. */
    private static final long MAX_REQUEUED_BYTES = 4L * 1024 * 1024;

    /**
     * Moves messages off a dead letter queue: back to the queues they came from, or to one that is
     * named.
     *
     * <p>Each move is the reverse of the one that brought the message there, and as atomic: the removal
     * and the arrival share a transaction in the log, so that no crash leaves the message on both
     * queues or on neither. The message starts again with no attempts against it. One that a consumer
     * is holding is left where it is.
     *
     * <p>Limits apply, unlike to any other message the broker already has. Refusing one of those would
     * lose it, and one that is not requeued is still on the queue it was on.
     *
     * <p>None goes to a subscription's queue, which is given what is published to its topic. No message
     * says that it came from one: a subscription has no dead letter queue.
     *
     * <p>Does a part of a long queue and says where it stopped, because the bodies are written again and
     * forced under the lock. The rest is asked for from there and not from the front, which is where a
     * message that has failed again meanwhile comes back to: it would go round and round, and the ones
     * behind it would never have their turn.
     *
     * @param from     the queue to take them from
     * @param to       the queue to put them on, or null for the one each came from
     * @param max      the most to move, however many more there are; at most
     *                 {@link #MAX_REQUEUED_AT_ONCE} are
     * @param after    {@link Requeued#next} of the request before, or empty to begin at the front
     * @param mayWrite whether messages may be put back on a queue. Asked once for each that they came
     *                 from, before it is looked up, and not asked about {@code to}
     * @throws IllegalArgumentException if either queue does not exist, they are the same one, or
     *                                  {@code after} is not a place
     * @throws ResourceLimitException   if the disk is too full to move even one
     */
    public Requeued requeue(String from, String to, int max, String after, Predicate<String> mayWrite)
            throws IOException {
        int most = Math.min(max, MAX_REQUEUED_AT_ONCE);
        Map<String, Boolean> allowed = new HashMap<>();
        List<Message> going = new ArrayList<>();
        synchronized (lock) {
            requireOpen();
            requireLeader("requeue messages");
            // What has lapsed is ready to be moved, and what has expired is not worth moving.
            sweep(requireQueue(from), clock.millis());
            Destinations destinations = new Destinations(from, to, mayWrite, allowed);
            long bytes = 0;
            for (Message waiting : destinations.source.waitingAfter(after)) {
                if (going.size() >= most || bytes >= MAX_REQUEUED_BYTES) {
                    break;
                }
                if (destinations.of(waiting) != null) {
                    going.add(waiting);
                    bytes += waiting.hasResidentBody() ? waiting.bodyNoCopy().length
                            : waiting.bodyLocation().length();
                }
            }
        }
        // Reading them is most of the work, and nobody else has to wait for it. What cannot be read now
        // is tried again below, where it is known whether it is still there to be moved. By the message
        // itself and not its id: a broker that has followed another meanwhile may have reused that.
        Map<Message, byte[]> read = new IdentityHashMap<>();
        for (Message message : going) {
            try {
                read.put(message, materialise(message).bodyNoCopy());
            } catch (IOException e) {
                LOG.log(Level.FINE, "message " + message.id() + " could not be read yet", e);
            }
        }
        synchronized (lock) {
            requireOpen();
            requireLeader("requeue messages");
            Destinations destinations = new Destinations(from, to, mayWrite, allowed);
            MessageQueue source = destinations.source;
            List<PendingReturn> moves = new ArrayList<>();
            long bytes = 0;
            boolean logged = false;
            Message last = null;
            String next = "";
            for (Message waiting : source.waitingAfter(after)) {
                if (moves.size() >= most || bytes >= MAX_REQUEUED_BYTES) {
                    next = MessageQueue.placeOf(last);
                    break;
                }
                MessageQueue target = destinations.of(waiting);
                Message whole = target == null ? null
                        : readableAndNew(source, target, waiting, read.get(waiting));
                if (whole == null) {
                    if (target != null) {
                        destinations.stays(Stays.FAULTY);
                    }
                    last = waiting;
                    continue;
                }
                if (target.config().persistent()) {
                    try {
                        refuseIfShortOfSpace(whole.bodyNoCopy().length);
                    } catch (ResourceLimitException e) {
                        if (moves.isEmpty()) {
                            throw e;
                        }
                        next = MessageQueue.placeOf(last);
                        break; // What has been written is moved. Whoever asks again is told.
                    }
                }
                PendingReturn move = planMove(source, target,
                        whole.requeuedTo(target.name(), target.config().persistent()));
                moves.add(move);
                logged |= move.sequence() >= 0;
                bytes += whole.bodyNoCopy().length;
                last = waiting;
            }
            if (logged) {
                log.sync();
            }
            moves.forEach(this::applyReturn);
            LOG.log(Level.INFO, () -> "requeued " + moves.size() + " message(s) from " + from);
            return new Requeued(moves.size(), source.depth(), source.inFlightCount(),
                    destinations.staying(Stays.NO_SOURCE), destinations.staying(Stays.NO_QUEUE),
                    destinations.staying(Stays.REFUSED), destinations.staying(Stays.FULL),
                    destinations.staying(Stays.FAULTY), next);
        }
    }

    /** Why a message stays on a dead letter queue. */
    private enum Stays { NO_SOURCE, NO_QUEUE, REFUSED, FULL, FAULTY }

    /** Says where each message of a dead letter queue is to go, and counts the ones that stay. */
    private final class Destinations {

        private final MessageQueue source;
        private final MessageQueue named;
        private final Predicate<String> mayWrite;
        private final Map<String, Boolean> allowed;
        private final Map<MessageQueue, Integer> arriving = new IdentityHashMap<>();
        private final Map<Stays, Integer> staying = new EnumMap<>(Stays.class);

        /** @param allowed what {@code mayWrite} has said already, added to here */
        Destinations(String from, String to, Predicate<String> mayWrite, Map<String, Boolean> allowed) {
            this.source = requireQueue(from);
            this.named = to == null ? null : requireQueue(to);
            this.mayWrite = mayWrite;
            this.allowed = allowed;
            if (named == source) {
                throw new IllegalArgumentException("messages on " + from + " are there already");
            }
        }

        /** The queue to put a message on, which has it reckoned with from then on, or null. */
        MessageQueue of(Message waiting) {
            MessageQueue target = named;
            if (target == null) {
                String origin = waiting.sourceQueue();
                if (origin == null || origin.equals(source.name())) {
                    return stays(Stays.NO_SOURCE);
                }
                if (!allowed.computeIfAbsent(origin, mayWrite::test)) {
                    return stays(Stays.REFUSED);
                }
                target = Subscription.isSubscriptionQueue(origin) ? null : queues.get(origin);
                if (target == null) {
                    return stays(Stays.NO_QUEUE);
                }
            }
            if (maxQueueDepth != UNLIMITED_QUEUE_DEPTH
                    && target.occupancy() + arriving.getOrDefault(target, 0) >= maxQueueDepth) {
                return stays(Stays.FULL);
            }
            arriving.merge(target, 1, Integer::sum);
            return target;
        }

        MessageQueue stays(Stays why) {
            staying.merge(why, 1, Integer::sum);
            return null;
        }

        int staying(Stays why) {
            return staying.getOrDefault(why, 0);
        }
    }

    /** The message with its body, or null, and a line in the log, if it cannot be moved. */
    private Message readableAndNew(MessageQueue source, MessageQueue target, Message message,
                                   byte[] body) {
        if (target.contains(message.id())) {
            // Only a log written before 0.3.3 can say that one message is in two places.
            LOG.log(Level.SEVERE, () -> "message " + message.id() + " stays on " + source.name()
                    + " because " + target.name() + " has it as well");
            return null;
        }
        try {
            return body == null ? materialise(message) : message.withBody(body);
        } catch (IOException e) {
            LOG.log(Level.SEVERE, "message " + message.id() + " stays on " + source.name()
                    + " because its body could not be read to move it to " + target.name(), e);
            return null;
        }
    }

    /**
     * Removes a queue and everything on it.
     *
     * <p>Refused while an unresolved transaction has put something on it or acknowledged something
     * from it: resolving that afterwards would have to apply changes to a queue that no longer
     * exists. Waiting for the transaction to finish is a far better answer than inventing a rule for
     * what a commit against a deleted queue should mean. A transaction that has nothing to do with
     * this queue is no reason to wait, and anybody at all may leave one of those open.
     *
     * <p>A subscription's queue goes when the subscription does, and not by itself: what is published
     * to its topic would have nowhere to go. One with no subscription behind it can be deleted.
     *
     * @return how many messages went with it
     * @throws IllegalArgumentException if there is no such queue, or it is a subscription's
     * @throws IllegalStateException    if a transaction involving it is unresolved
     */
    public int deleteQueue(String name) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("delete a queue");
            requireQueue(name); // One that is not there is no reason to wait.
            // Before anything else: a put between its append and its apply would otherwise come back
            // after the delete record and leave a message on a queue replay says is gone.
            awaitAppliedLog("delete a queue");
            MessageQueue queue = requireQueue(name);
            if (subscriptions.containsKey(Subscription.subscriptionOfQueue(name))) {
                throw new IllegalArgumentException(name + " belongs to a topic subscription and"
                        + " goes when that does; unsubscribe instead");
            }
            for (Transaction transaction : transactions.unresolved()) {
                if (transaction.involves(name)) {
                    throw new IllegalStateException("cannot delete " + name + " while a transaction"
                            + " that has used it is unresolved; try again when it has ended");
                }
            }
            int depth = queue.depth() + queue.inFlightCount();
            if (queue.config().persistent()) {
                log.append(new LogRecord.QueueDelete(name));
                log.sync();
            }
            queue.clear().forEach(this::unpin);
            queues.remove(name);
            forgetClaimsOn(name);
            LOG.log(Level.INFO, () -> "deleted queue " + name + " and " + depth + " message(s)");
            return depth;
        }
    }

    public Set<String> queueNames() {
        synchronized (lock) {
            return Set.copyOf(queues.keySet());
        }
    }

    public Optional<QueueStats> queueStats(String name) {
        synchronized (lock) {
            MessageQueue queue = queues.get(name);
            if (queue == null) {
                return Optional.empty();
            }
            return Optional.of(new QueueStats(queue.name(), queue.config().persistent(),
                    queue.depth(), queue.inFlightCount(), queue.suspendedCount(),
                    queue.reservedCount(), queue.totalEnqueued(), queue.totalAcknowledged()));
        }
    }

    public List<QueueStats> allQueueStats() {
        synchronized (lock) {
            List<QueueStats> stats = new ArrayList<>(queues.size());
            for (String name : queues.keySet()) {
                queueStats(name).ifPresent(stats::add);
            }
            return Collections.unmodifiableList(stats);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Producing
    // ----------------------------------------------------------------------------------------

    /** Puts a message with default options. */
    public long put(String queueName, byte[] body) throws IOException {
        return put(queueName, body, PutOptions.defaults());
    }

    /**
     * Puts a message.
     *
     * <p>For a persistent queue outside a transaction, this returns only once the message is on
     * stable storage. Inside a transaction, the message is logged now but stays invisible to
     * consumers until {@link #commit}.
     *
     * @return the broker-assigned message id
     */
    public long put(String queueName, byte[] body, PutOptions options) throws IOException {
        PendingPut pending = beginPut(queueName, body, options);
        if (pending.settled()) {
            return pending.messageId();
        }
        // The fsync, with the lock released. Every producer behind this one is appending meanwhile
        // and one force covers them all; see the class javadoc.
        try {
            log.syncThrough(pending.sequence());
        } catch (IOException | RuntimeException e) {
            abortPut(pending);
            throw e;
        }
        completePut(pending);
        return pending.messageId();
    }

    /**
     * Accepts a message without holding this thread while its record is forced.
     *
     * <p>The same put, split at the disk. {@link #put} appends the record, waits for the force, and
     * then applies the message in memory; this appends the record, registers to be told when the
     * force lands, and returns. The apply runs later, on {@code applyOn}. Nothing about the
     * guarantee changes: the message becomes visible to consumers only once its record is durable,
     * which is the same line in the same order, crossed by a different thread.
     *
     * <p>Why it exists: a put that waits holds a broker thread for the whole of its force, so the
     * number of writes in flight is the size of the broker pool rather than the number of clients
     * writing. A broker with sixteen threads could have sixteen puts at the disk and no more,
     * however many producers were connected.
     *
     * <p>The returned future completes with the message id, or fails with the reason the write could
     * not be confirmed. A failure means the record may still be on the disk -- a failed put has
     * always meant "it may or may not have happened" -- but this broker will not hand out a message
     * it could not confirm, so in memory it did not happen.
     *
     * <p>{@code applyOn} must not be an executor whose threads can be blocked by this queue manager,
     * and it must still be running: a task that never runs is a message never applied and a producer
     * never answered. The work it is given is short and takes no disk.
     *
     * @param applyOn where the in-memory apply runs once the record is durable
     */
    public CompletableFuture<Long> putAsync(String queueName, byte[] body, PutOptions options,
                                            Executor applyOn) throws IOException {
        Objects.requireNonNull(applyOn, "applyOn");
        // Thrown rather than returned as a failed future, as on acknowledgeAsync and commitAsync.
        // A refused put wrote nothing, and a caller that has to answer for it -- the AMQP transfer
        // path turns the reason into one of three different link errors -- must be able to do so
        // before it waits, in the order its client sent its frames.
        PendingPut pending = beginPut(queueName, body, options);
        if (pending.settled()) {
            return CompletableFuture.completedFuture(pending.messageId());
        }

        return settleWhenDurable(pending.sequence(), () -> {
            completePut(pending);
            return pending.messageId();
        }, failure -> abortPut(pending), applyOn);
    }

    /**
     * Applies a write in memory once its record is on the disk, without waiting for that to happen.
     *
     * <p>The scheduling half of every non-blocking write -- a put, an acknowledgement, a commit.
     * Each of those has the same shape: a record is already in the log, something has to happen in
     * memory once it is durable, and something else has to happen instead if it never gets there.
     * This decides <em>when</em> and <em>on which thread</em>; the two lambdas are the what.
     *
     * <p>{@code onDurable} runs under no lock of this class's -- it takes {@code lock} itself -- and
     * its return value answers the future. {@code onFailure} undoes the write; it must leave
     * {@code logWritesInFlight} decremented, because that counter is what {@link #close} waits on.
     *
     * <p>Already durable means no hand-off at all: under load one force covers many records, so by
     * the time a caller asks, its record is usually already down. That case runs on the calling
     * thread, which is also why the policies that do not force on the write path behave exactly as
     * they did.
     *
     * <p>If {@code applyOn} will not take the task, the write is undone here instead. A rejected
     * task would otherwise be a caller never answered and a counter never decremented, so the
     * shutdown that rejected it would never finish either.
     */
    private <T> CompletableFuture<T> settleWhenDurable(long sequence, Supplier<T> onDurable,
                                                       Consumer<Throwable> onFailure,
                                                       Executor applyOn) {
        if (log.isDurable(sequence)) {
            return CompletableFuture.completedFuture(onDurable.get());
        }

        CompletableFuture<T> answer = new CompletableFuture<>();
        log.awaitDurable(sequence, failure -> {
            Runnable task = () -> {
                if (failure != null) {
                    onFailure.accept(failure);
                    answer.completeExceptionally(failure);
                    return;
                }
                try {
                    answer.complete(onDurable.get());
                } catch (RuntimeException e) {
                    // The apply takes the lock and touches memory only, so this is not a disk
                    // failure; it is still answered rather than dropped, because a caller waiting on
                    // a future nobody completes waits for ever.
                    answer.completeExceptionally(e);
                }
            };
            try {
                applyOn.execute(task);
            } catch (RejectedExecutionException e) {
                onFailure.accept(e);
                answer.completeExceptionally(new IOException(
                        "this broker is shutting down and cannot confirm a write it has already "
                                + "made; the record may be on the disk, so a retry may duplicate it",
                        e));
            }
        });
        return answer;
    }

    /** Undoes a logged write that could not be confirmed, leaving the in-flight count correct. */
    private void abortLoggedWrite() {
        synchronized (lock) {
            finishLogWrite();
        }
    }

    /**
     * A put that has been logged but not yet applied in memory.
     *
     * <p>{@code settled} marks one that needs no force and is already finished: a transactional put,
     * whose durability is its commit's business, a message on a non-persistent queue, and a resend
     * answered from the unsettled index. For those the id is the whole answer.
     *
     * <p>{@code resend} marks one that only has to wait: the message is the one an earlier put is
     * storing, and is there for the sender to be told of when that one's record is on the disk.
     *
     * @param messageId the id the caller is owed
     * @param sequence  the log record that must be durable before the message may be delivered
     * @param message   the message as it will be enqueued, its body already paged out to the log
     * @param logged    the queue object the record was written for, compared on apply by identity
     * @param queueName the queue's name, for the activity notification
     * @param deliveryKey the sender's claim on this delivery, or null
     */
    private record PendingPut(long messageId, long sequence, Message message, MessageQueue logged,
                              String queueName, DeliveryKey deliveryKey) {

        static PendingPut settled(long messageId) {
            return new PendingPut(messageId, -1, null, null, null, null);
        }

        static PendingPut resend(Unsettled first) {
            return new PendingPut(first.messageId(), first.sequence(), null, null, null, null);
        }

        boolean settled() {
            return sequence < 0;
        }

        boolean isResend() {
            return sequence >= 0 && logged == null;
        }
    }

    /**
     * Does everything a put does before its record has to be on the disk.
     *
     * <p>Under the lock throughout, and the lock is what makes the id, the log record and the pin
     * agree. Returns a {@link PendingPut} describing what is left to do.
     */
    private PendingPut beginPut(String queueName, byte[] body, PutOptions options)
            throws IOException {
        Message message;
        MessageQueue logged;
        long sequence;
        synchronized (lock) {
            requireOpen();
            requireLeader("accept a message");
            MessageQueue queue = requireQueue(queueName);

            if (options.deliveryKey() != null) {
                Unsettled already = unsettled.get(options.deliveryKey());
                if (already != null && already.queue().equals(queueName)) {
                    // The sender is asking again for a delivery this broker already took. Answering
                    // with the id it already has is the whole point: the sender gets the same
                    // acceptance it would have got the first time, and no second message exists.
                    LOG.fine(() -> "delivery " + options.deliveryKey() + " was already stored as "
                            + "message " + already.messageId() + "; not storing it again");
                    return PendingPut.settled(already.messageId());
                }
                Unsettled arriving = arriving(options.deliveryKey(), queueName);
                if (arriving != null) {
                    // The same question, asked while the first answer is still at the disk: a sender
                    // that lost its connection and was back before the force was done. The same
                    // answer too, once that record is safe, and until then there is none to give.
                    logWritesInFlight++;
                    return PendingPut.resend(arriving);
                }
                if (unsettled.size() + unsettledInFlight.size() >= maxUnsettledDeliveries) {
                    // Each entry pins its put record against pruning, so an unbounded index is an
                    // unbounded log. Refused rather than quietly dropped, so a sender that never
                    // settles learns that it never settles.
                    throw new IllegalStateException("this broker is holding " + unsettled.size()
                            + " unsettled deliveries, which is the configured maximum; senders "
                            + "using delivery keys must settle them");
                }
            }

            // After the resend check, not before it. A sender asking again about a delivery this
            // broker already holds is owed the id it was given, however full the queue has become
            // since: that message is already counted, and refusing the question would leave the
            // sender unable to tell a stored message from a lost one.
            refuseIfTooLarge(queueName, body, options, RecordCodec.encodedSize(options.deliveryKey()));
            refuseIfQueueFull(queue, options.txnId());
            if (queue.config().persistent()) {
                refuseIfShortOfSpace(body.length);
            }

            long now = clock.millis();
            long expiry = options.timeToLive().isZero() || options.timeToLive().isNegative()
                    ? Message.NEVER_EXPIRES
                    : Deadline.after(now, options.timeToLive());

            message = new Message(nextMessageId++, queueName, options.priority(),
                    queue.config().persistent(), now, expiry, 0, 0, options.properties(), body);

            if (options.txnId() != LogRecord.AUTOCOMMIT) {
                Transaction transaction = requireOpenTransaction(options.txnId());
                if (queue.config().persistent()) {
                    WriteAheadLog.Location written = log.appendLocating(
                            toPutRecord(transaction.id(), message, options.deliveryKey()));
                    long txnSequence = written.sequence();
                    // The body is in the log from here on, even though the message is not yet on a
                    // queue. A transaction holding a thousand large puts open used to hold a
                    // thousand bodies with it.
                    bodies.offer(message.id(), message.bodyNoCopy());
                    message = message.at(written).withoutBody();
                    transaction.markLogged();
                    noteTransactionRecord(transaction.id(), txnSequence);
                    // Pinned from the moment it is logged, not from the commit: until the
                    // transaction resolves this record has to survive, because a commit that found
                    // its put missing would commit nothing. Nothing is forced here; the commit is
                    // what the client is told about, and the commit forces. Handed to the operating
                    // system all the same, so that a crash before the commit still leaves the
                    // evidence recovery reports -- see WriteAheadLog#flush.
                    log.flush();
                    putSequence.put(message.id(), txnSequence);
                }
                transaction.addPut(message);
                if (options.deliveryKey() != null) {
                    // Held aside, not indexed. A transaction that rolls back took no message, so
                    // the sender's claim on this delivery has to disappear with it -- otherwise a
                    // resend after a rollback would be answered 'already have it' for a message
                    // that no longer exists anywhere.
                    long pinned = queue.config().persistent()
                            ? putSequence.getOrDefault(message.id(), -1L)
                            : -1L;
                    claimInTransaction(transaction.id(), options.deliveryKey(),
                            new Unsettled(message.id(), queueName, pinned));
                }
                return PendingPut.settled(message.id());
            }

            if (!queue.config().persistent()) {
                // Nothing to force, so nothing to leave the lock for.
                queue.enqueue(message);
                if (options.deliveryKey() != null) {
                    // In memory only, and pinning nothing, because there is no record to pin. A
                    // non-persistent message does not survive a restart, so neither does the claim
                    // on it; there would be nothing for the sender to be told about.
                    unsettled.put(options.deliveryKey(), new Unsettled(message.id(), queueName, -1));
                }
                fireActivity(queueName);
                return PendingPut.settled(message.id());
            }

            WriteAheadLog.Location written =
                    log.appendLocating(toPutRecord(LogRecord.AUTOCOMMIT, message, options.deliveryKey()));
            sequence = written.sequence();
            putSequence.put(message.id(), sequence);
            // The body is now in the log, so the queue does not need to hold one. Offered to the
            // cache on the way past, because a message put now is usually taken in a moment and
            // reading it back off the disk to answer that would be work for nothing.
            bodies.offer(message.id(), message.bodyNoCopy());
            message = message.at(written).withoutBody();
            logged = queue;
            if (options.deliveryKey() != null) {
                unsettledInFlight.put(options.deliveryKey(),
                        new Unsettled(message.id(), queueName, sequence));
            }
            // Counted against the queue's depth from here, although it is on none of the queue's
            // collections until its record is forced; see MessageQueue#occupancy.
            queue.expectArrival();
            logWritesInFlight++;
        }
        return new PendingPut(message.id(), sequence, message, logged, queueName,
                options.deliveryKey());
    }

    /**
     * Applies a put whose record is now on the disk.
     *
     * <p>Runs on whichever thread was told the record is durable: the producer itself for
     * {@link #put}, or an apply thread for {@link #putAsync}. Which thread it is changes nothing --
     * the queue orders by priority, then arrival time, then id, so the order applies land in is not
     * the order messages come out.
     */
    private void completePut(PendingPut pending) {
        if (pending.isResend()) {
            abortLoggedWrite(); // Nothing to apply. The put that was first does that.
            return;
        }
        synchronized (lock) {
            try {
                Unsettled claim = claimArrived(pending);
                // Whichever branch runs. On the queue object the record was written for, which is
                // the one that counted it in -- if that queue has since been deleted the count goes
                // with it, and a queue redefined under the same name never saw it.
                pending.logged().arrivalSettled();
                if (queues.get(pending.queueName()) == pending.logged()) {
                    pending.logged().enqueue(pending.message());
                    if (claim != null) {
                        unsettled.put(pending.deliveryKey(), claim);
                    }
                    fireActivity(pending.queueName());
                } else {
                    // Deleted, and possibly redefined under the same name, between this record being
                    // written and this apply. Replay would see the delete record after the put and
                    // end with the message gone, so this ends the same way: a queue that merely
                    // shares a name is not the queue this message was accepted for.
                    //
                    // Defence in depth, and no test can reach it: purge, delete and close all call
                    // awaitAppliedLog first, which holds them until logWritesInFlight falls to zero,
                    // so none of them can run inside this window -- PutContinuationTest pins that
                    // waiting. The branch stays because the guarantee it protects is the expensive
                    // kind to get wrong, and because a future operation that forgets the guard would
                    // otherwise leave a message on a queue that replay says does not exist.
                    unpin(pending.messageId());
                }
            } finally {
                finishLogWrite();
            }
        }
    }

    /**
     * Undoes a put whose record could not be confirmed.
     *
     * <p>The record may well be on the disk all the same, in which case recovery will deliver this
     * message after all. That is at-least-once, and a failed put has always meant "it may or may not
     * have happened" -- but this broker will not hand out a message it could not confirm, so in
     * memory it did not happen.
     */
    private void abortPut(PendingPut pending) {
        if (pending.isResend()) {
            abortLoggedWrite();
            return;
        }
        synchronized (lock) {
            try {
                claimArrived(pending);
                // The queue stops holding room for a message that is not coming. Without this a
                // disk that failed a hundred forces would leave the queue a hundred short of its
                // limit for as long as the broker ran.
                pending.logged().arrivalSettled();
                unpin(pending.messageId());
            } finally {
                finishLogWrite();
            }
        }
    }

    /**
     * Takes the claim of a put that is no longer on its way, whichever way that ended.
     *
     * @return the claim to file, or null if the delivery was not claimed, its claim has been given up
     *         since, or the key is a later delivery's
     */
    private Unsettled claimArrived(PendingPut pending) {
        if (pending.deliveryKey() == null) {
            return null;
        }
        Unsettled claim = unsettledInFlight.get(pending.deliveryKey());
        if (claim == null || claim.messageId() != pending.messageId()) {
            return null;
        }
        unsettledInFlight.remove(pending.deliveryKey());
        return claim;
    }

    /**
     * The claim on a delivery whose message is safe once a record already written is on the disk, or
     * null if there is none.
     *
     * @return the claim, with the position of the record to wait for: the put's own, or that of the
     *         commit for one made in a transaction
     */
    private Unsettled arriving(DeliveryKey key, String queueName) {
        Unsettled claim = unsettledInFlight.get(key);
        if (claim != null && claim.queue().equals(queueName)) {
            return claim;
        }
        for (Map.Entry<Long, Long> commit : committing.entrySet()) {
            claim = unsettledInTransaction.getOrDefault(commit.getKey(), Map.of()).get(key);
            if (claim != null && claim.queue().equals(queueName)) {
                return new Unsettled(claim.messageId(), queueName, commit.getValue());
            }
        }
        return null;
    }

    /**
     * Refuses a put to a queue that is holding as much as a queue may.
     *
     * <p>Measured against {@link MessageQueue#occupancy()}, which counts what consumers are holding
     * and what is still being forced as well as what is ready, plus what this transaction has
     * already put there and not committed -- so one transaction cannot walk a queue past its limit
     * a message at a time. What it does not count is what <em>other</em> open transactions are
     * holding for the same queue: they are invisible to each other until they commit, and a commit
     * is never refused, so two transactions that between them overfill a queue both succeed. A
     * commit that failed for a reason the client could not have known when it put the messages
     * would be the worse outcome.
     *
     * <p>Nothing that moves a message the broker already holds comes through here. A redelivery, a
     * dead-lettering and a rollback all put a message on a queue without asking, because refusing
     * one would be losing a message to protect a number.
     */
    private void refuseIfQueueFull(MessageQueue queue, long txnId) {
        if (maxQueueDepth == UNLIMITED_QUEUE_DEPTH) {
            return;
        }
        int holding = queue.occupancy();
        if (txnId != LogRecord.AUTOCOMMIT) {
            holding += transactions.require(txnId).pendingPutsTo(queue.name());
        }
        if (holding >= maxQueueDepth) {
            refusedQueueFull++;
            throw new ResourceLimitException(ResourceLimitException.Limit.QUEUE_DEPTH,
                    "queue " + queue.name() + " is full: it holds " + holding + " message(s) and "
                            + "this broker allows " + maxQueueDepth + " on a queue. A consumer has "
                            + "to take some before it accepts more");
        }
    }

    /**
     * Refuses a message that could be stored and then sent to nobody.
     *
     * <p>A body has its own limit, and the properties beside it can take the whole past what one
     * frame holds. Such a message is accepted, because it arrived in one; its record and its
     * delivery are both a little longer than what it arrived in, and are not sent. It would sit at
     * the head of its queue failing every consumer that reached it, and no replica could fetch past
     * it, so that nothing after it would be replicated either.
     *
     * @param alsoCarried bytes the record has to hold besides the message itself
     */
    private static void refuseIfTooLarge(String target, byte[] body, PutOptions options,
                                         long alsoCarried) {
        if (body.length > MAX_BODY_BYTES) {
            throw new MessageTooLargeException("a message to " + target + " has a body of "
                    + body.length + " bytes, and the limit is " + MAX_BODY_BYTES);
        }
        long bytes = body.length + alsoCarried + RecordCodec.encodedSize(target)
                + RecordCodec.encodedSize(options.properties());
        if (bytes > MAX_MESSAGE_BYTES) {
            throw new MessageTooLargeException("a message to " + target + " comes to " + bytes
                    + " bytes with its properties, and the limit is " + MAX_MESSAGE_BYTES);
        }
    }

    /**
     * Refuses a write the disk is too full to take, and otherwise counts it as taken.
     *
     * <p>Called only for a write that will put a body in the log. A message for a non-persistent
     * queue costs no disk, and refusing it for want of some would be refusing it for nothing.
     */
    private void refuseIfShortOfSpace(long bodyBytes) {
        if (freeSpace == null) {
            return;
        }
        long free = freeSpace.refuses(bodyBytes, clock.millis());
        if (free != FreeSpaceFloor.UNKNOWN) {
            refusedLowSpace++;
            throw new ResourceLimitException(ResourceLimitException.Limit.FREE_SPACE,
                    "this broker is short of disk: about " + mebibytes(free) + " MiB is free under "
                            + dataDirectory + " and it accepts no new message below "
                            + mebibytes(freeSpace.floorBytes()) + " MiB. Acknowledgements are still "
                            + "accepted, so consuming is what frees it");
        }
    }

    private static long mebibytes(long bytes) {
        return bytes / (1024 * 1024);
    }

    /**
     * Waits, for at most {@code timeout}, until no write is part-way between its record and its
     * apply. Returns whether it got there.
     *
     * <p>For a broker shutting down. A put written through {@link #putAsync} applies on a thread
     * from somebody else's pool, so a shutdown that stops that pool first leaves records on the disk
     * whose messages were never put on a queue: recovery produces them, while their producers were
     * told the broker could not confirm them. Draining first makes those acknowledgements true.
     *
     * <p>Bounded, because a disk that has stopped answering must not stop a shutdown, and a caller
     * that times out is better off saying so than hanging.
     */
    public boolean awaitWritesApplied(java.time.Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        boolean interrupted = false;
        try {
            synchronized (lock) {
                while (logWritesInFlight > 0) {
                    long leftMillis = (deadline - System.nanoTime()) / 1_000_000;
                    if (leftMillis <= 0) {
                        return false;
                    }
                    try {
                        lock.wait(leftMillis);
                    } catch (InterruptedException e) {
                        // Swallowed and re-asserted, as in awaitAppliedLog: this thread may be inside
                        // a log operation, and a Java FileChannel is interruptible.
                        interrupted = true;
                    }
                }
                return true;
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Waits until every record already appended has been applied in memory.
     *
     * <p>For the operations that cannot be reordered against a put: one that clears a queue wholesale
     * would otherwise be able to land <em>between</em> another thread's append and its apply, leaving
     * a message in memory that replay — which sees the clearing record after the put — would not
     * produce. Every one of them is rare next to a put, so the wait costs nothing that matters.
     *
     * <p>Must be called holding {@code lock}, which it releases while waiting.
     */
    private void awaitAppliedLog() {
        boolean interrupted = false;
        while (logWritesInFlight > 0) {
            try {
                lock.wait();
            } catch (InterruptedException e) {
                // Swallowed and re-asserted at the end rather than thrown. This thread may be inside
                // a log operation, and a Java FileChannel is interruptible: letting an interrupt out
                // here would close the log's channel for good. The flag is restored so the caller
                // still learns about it.
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * The same, for an operation that writes when the wait is over.
     *
     * <p>Asked again afterwards, because the lock was not held and this broker may have stopped
     * leading, or closed. A record written then would stand where the new leader's next one belongs.
     */
    private void awaitAppliedLog(String operation) {
        awaitAppliedLog();
        requireOpen();
        requireLeader(operation);
    }

    /**
     * The same, for a follower about to change its log on a leader's word.
     *
     * <p>What it wrote while it led may still be at the disk when it steps down. Such a write is about
     * the queues as they were: applied after the leader's next records, or to queues rebuilt from a
     * log that has been cut back, it puts a message on one that the log does not say is there, or
     * takes away one that it does. A follower writes nothing of its own, so the wait has an end.
     *
     * <p>To be called first, because the lock is not held while it lasts, and the broker may be the
     * leader when it is over.
     */
    private void awaitWhatItWroteAsLeader() {
        requireOpen();
        awaitAppliedLog();
        requireOpen();
    }

    /** Marks one of the writes counted by {@link #logWritesInFlight} as applied. Holds {@code lock}. */
    private void finishLogWrite() {
        logWritesInFlight--;
        if (logWritesInFlight == 0) {
            lock.notifyAll();
        }
    }

    private static LogRecord.Put toPutRecord(long txnId, Message message) {
        return toPutRecord(txnId, message, null);
    }

    private static LogRecord.Put toPutRecord(long txnId, Message message, DeliveryKey key) {
        return new LogRecord.Put(txnId, message.id(), message.queue(), message.priority(),
                message.enqueueTime(), message.expiryTime(), message.redeliveryCount(),
                message.properties(), message.bodyNoCopy(), key, message.abandonedCount());
    }

    // ----------------------------------------------------------------------------------------
    // Consuming
    // ----------------------------------------------------------------------------------------

    /**
     * A message as one delivery of it, named so that whoever was given it can settle that delivery and
     * no other.
     *
     * <p>The queue and the id say which message. The lease says which time it was handed out. A
     * consumer that is too slow has its lease run out, and the message goes to another; what the first
     * then says about it is about a delivery that is over, and used to be taken for the second's.
     *
     * @param lease the number of the lease, from {@link Delivery#lease()}. Zero is no lease at all, and
     *              settles nothing.
     */
    public record Leased(String queue, long messageId, long lease) {

        public Leased {
            Objects.requireNonNull(queue, "queue");
            if (lease < MessageQueue.NOT_LEASED) {
                throw new IllegalArgumentException("no lease has the number " + lease);
            }
        }
    }

    /** A message, and the number of the lease it was handed out under. */
    public record Delivery(Message message, long lease) {

        /** What to settle this delivery by. */
        public Leased leased() {
            return new Leased(message.queue(), message.id(), lease);
        }

        private Delivery with(Message whole) {
            return new Delivery(whole, lease);
        }
    }

    /**
     * Whoever holds the message, for callers that settle by its id alone.
     *
     * <p>Not a number anybody can be given or can pass in, so a lease that was lost on the way can
     * never come to mean this.
     */
    private static final long WHOEVER = -1;

    /**
     * Whether a settlement naming this lease is about the delivery that is out now.
     *
     * <p>Decided before anything is logged and never as it is applied. The log says that a message
     * was acknowledged and not by whom, so replay removes it whoever had it, and so must an apply.
     */
    private static boolean isHeldUnder(MessageQueue queue, long messageId, long lease) {
        return lease == WHOEVER ? queue.leaseNumber(messageId) != MessageQueue.NOT_LEASED
                : queue.isLeasedUnder(messageId, lease);
    }

    /**
     * Takes the next message from a queue and leases it to the caller.
     *
     * <p>The message stays on the queue, invisible to other consumers, until it is acknowledged or
     * its lease lapses. Nothing is logged here: a delivery attempt is not durable state, and
     * logging one would double the write cost of every message for no guarantee gained.
     *
     * @return the message, or empty if the queue has nothing ready
     */
    public Optional<Message> get(String queueName) throws IOException {
        return get(queueName, Selector.ALL);
    }

    /**
     * Takes the next message a selector accepts and leases it to the caller.
     *
     * <p>The selector arrives compiled, because this is called once per message delivered and
     * parsing is the expensive half. Whoever took it off the wire parses it -- and so finds out about
     * a malformed one while answering that client, rather than here where the only thing to do with
     * the news would be to fail a delivery.
     *
     * <p>What a selector does to ordering, to leases, and to the messages it passes over is
     * {@link MessageQueue#poll(long, long, Selector)}'s business and is described there.
     *
     * @return the message, or empty if the queue has nothing ready that matches
     */
    public Optional<Message> get(String queueName, Selector selector) throws IOException {
        return take(queueName, selector).map(Delivery::message);
    }

    /**
     * As {@link #get(String, Selector)}, saying which delivery it is.
     *
     * <p>For anything that hands messages to more than one consumer. A caller that keeps only the id
     * can settle what somebody else has been given since.
     */
    public Optional<Delivery> take(String queueName, Selector selector) throws IOException {
        Objects.requireNonNull(selector, "selector");
        Delivery taken;
        synchronized (lock) {
            requireOpen();
            requireLeader("deliver a message");
            MessageQueue queue = requireQueue(queueName);
            long now = clock.millis();
            sweep(queue, now);
            long number = nextLease;
            Optional<Message> polled = queue.poll(now, queue.config().visibilityTimeoutMillis(),
                    selector, number);
            selectorScans += queue.lastScanLength();
            if (polled.isEmpty()) {
                return Optional.empty();
            }
            nextLease++;
            taken = new Delivery(polled.get(), number);
            if (taken.message().hasResidentBody()) {
                return Optional.of(taken);
            }
            byte[] cached = bodies.get(taken.message().id());
            if (cached != null) {
                return Optional.of(taken.with(taken.message().withBody(cached)));
            }
        }
        // The read happens with the lock released. It is the one place a delivery touches the disk,
        // and holding the broker's single lock across it would put every put and every other get
        // behind it. Safe to do outside: the message is in flight, so nothing else can take it, and
        // the segment its body sits in is pinned for as long as the message is unacknowledged.
        return Optional.of(taken.with(materialise(taken.message())));
    }

    /**
     * Reads a message's body back from the log record that already holds it.
     *
     * <p>The counterpart of leaving it there. A message is handed out whole or not at all, so every
     * path that gives a {@link Message} to a caller comes through here when the body is not in hand.
     *
     * @throws CorruptLogException if the record is no longer the one the message points at, which is
     *                             damage rather than an ordinary miss -- recovery read this frame
     */
    private Message materialise(Message message) throws IOException {
        if (message.hasResidentBody()) {
            return message;
        }
        byte[] encoded = log.readEncodedAt(message.bodyLocation());
        LogRecord record = RecordCodec.decode(encoded, 0, encoded.length);
        // Defence in depth, and deliberately not covered by a test: no test can reach it without
        // building a Message that points at another message's record, which nothing outside this
        // class can do. The frame's own length and checksum are what catch a locator gone wrong in
        // practice (LogSegment.readEncodedAt, pinned by LogSegmentTest); this catches the one case
        // those cannot -- a locator that names a different, perfectly valid put. Delivering another
        // message's body under this message's id would be a silent corruption, so it is worth a
        // comparison even with no failing test to show for it.
        byte[] body;
        if (record instanceof LogRecord.Put put && put.messageId() == message.id()) {
            body = put.body();
        } else if (record instanceof LogRecord.Publish publish && publishedAs(publish, message.id())) {
            // A subscription's copy, whose body is in the one record the publication was written as
            // and is shared with every other subscriber's copy. The check is the same check: this
            // record has to be the one that actually created this message, not merely a valid record
            // that happens to sit where the locator points.
            body = publish.body();
        } else {
            throw new CorruptLogException("the log record at " + message.bodyLocation()
                    + " is not the record that stored message " + message.id() + " but " + record);
        }
        synchronized (lock) {
            // Only while the message is still the one that record stored. It may have gone while the
            // lock was not held, and its id may be another's if the log was cut back meanwhile.
            Long pinned = putSequence.get(message.id());
            if (pinned != null && pinned == message.bodyLocation().sequence()) {
                bodies.offer(message.id(), body);
            }
        }
        return message.withBody(body);
    }


    // ----------------------------------------------------------------------------------------
    // Topics and subscriptions
    // ----------------------------------------------------------------------------------------

    /** What a publication turned into. */
    public record PublishResult(String topic, List<Long> messageIds) {

        public PublishResult {
            messageIds = List.copyOf(messageIds);
        }

        /** How many subscriptions this publication was delivered to. */
        public int delivered() {
            return messageIds.size();
        }

        /** Whether it reached nobody, which is a publication to a topic nobody wants. */
        public boolean discarded() {
            return messageIds.isEmpty();
        }
    }

    /**
     * Creates a subscription, giving it the queue it will be delivered into.
     *
     * <p>A durable subscription is written to the log and its queue is persistent, so both outlive
     * this broker. A non-durable one is neither: it exists in memory, its queue holds nothing on
     * disk, and a restart finds no trace of either -- which is the whole of the difference between
     * the two, and the reason no second mechanism was needed for it.
     *
     * @throws IllegalStateException  if a subscription of that name already exists
     * @throws QueueInTheWayException if none does, and its queue would be one with other messages on it
     */
    public void createSubscription(Subscription subscription) throws IOException {
        Objects.requireNonNull(subscription, "subscription");
        // Parsed before anything is written. A selector that cannot be read is the subscriber's
        // mistake and has to be reported as one, not stored and discovered at the first publication.
        Subscribed entry = Subscribed.of(subscription);
        synchronized (lock) {
            requireOpen();
            requireLeader("create a subscription");
            if (subscriptions.containsKey(subscription.name())) {
                throw new IllegalStateException(
                        "subscription " + subscription.name() + " already exists");
            }
            String queueName = subscription.queueName();
            MessageQueue ending = retired.get(queueName);
            if (ending != null) {
                // Of an earlier subscription of this name, which may have been to another topic. A
                // delivery is known by the name of its queue, so there cannot be two.
                if (!isDone(ending)) {
                    throw new QueueInTheWayException("cannot subscribe as " + subscription.name()
                            + ": the last subscription of that name has ended, and what was delivered"
                            + " from it is not all settled; try again when it is, or use another"
                            + " name");
                }
                retired.remove(queueName);
            }
            MessageQueue there = queues.get(queueName);
            if (there != null) {
                // Left by a replay that found the queue and not the routing entry, in which case it
                // is empty. Anything on it was not sent to this topic: up to 0.3.2 a queue could
                // have it for its dead letters.
                if (there.config().persistent() != subscription.durable()
                        || there.occupancy() > 0) {
                    throw new QueueInTheWayException("cannot subscribe as " + subscription.name()
                            + ": there is a queue " + queueName + " that is not this subscription's;"
                            + " delete it, or use another name");
                }
                LOG.fine(() -> "adopting the existing queue " + queueName + " for subscription "
                        + subscription.name());
            } else {
                QueueConfig config = subscriptionQueueConfig(subscription);
                MessageQueue queue = new MessageQueue(config);
                queues.put(queueName, queue);
                if (config.persistent()) {
                    log.append(defineRecord(config));
                }
            }
            if (subscription.durable()) {
                log.append(new LogRecord.SubscriptionCreate(subscription.name(),
                        subscription.filter().text(), subscription.selector()));
                log.sync();
            }
            subscriptions.put(subscription.name(), entry);
        }
    }

    /**
     * The queue a subscription is delivered into.
     *
     * <p>Dead-lettering is off. A subscription's queue is reached only by fan-out, so a message on
     * it that a subscriber keeps failing at would be moved to a queue the publisher never named and
     * nobody is watching; and the same publication is on every other subscriber's queue regardless,
     * so there is no single copy to rescue. The redelivery limits still count, because a poison
     * message must not block the subscription for ever -- when the limit is reached the copy is
     * discarded, and the README says so.
     */
    private static QueueConfig subscriptionQueueConfig(Subscription subscription) {
        return new QueueConfig(subscription.queueName(), subscription.durable(),
                QueueConfig.DEFAULT_MAX_REDELIVERY, QueueConfig.DEFAULT_MAX_ABANDONED,
                null, QueueConfig.DEFAULT_VISIBILITY_TIMEOUT);
    }

    /**
     * Removes a subscription and everything waiting on it.
     *
     * <p>This is JMS's {@code unsubscribe}, and it is the only way a durable subscription stops
     * accumulating. Removing the routing entry without the queue would leave the messages already
     * delivered to it with no subscriber and no way to reach them, so both go.
     *
     * @return false if there was no such subscription
     */
    public boolean deleteSubscription(String name) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("remove a subscription");
            Subscribed removed = subscriptions.get(name);
            if (removed == null) {
                return false;
            }
            // Before the records: a copy part-way between its publication record and its apply is a
            // message this delete would not see, and it would land on a queue that no longer exists.
            awaitAppliedLog("remove a subscription");
            removed = subscriptions.get(name);
            if (removed == null) {
                return false; // Somebody else removed it during that wait.
            }
            String queueName = removed.subscription().queueName();
            MessageQueue queue = queues.remove(queueName);
            if (queue != null) {
                counters[0] -= queue.depth() + queue.inFlightCount();
                queue.clear().forEach(this::unpin);
            }
            forgetClaimsOn(queueName);
            dropPutsTo(queueName);
            if (removed.subscription().durable()) {
                log.append(new LogRecord.SubscriptionDelete(name));
                log.sync();
            }
            subscriptions.remove(name);
            return true;
        }
    }

    /**
     * Ends a subscription that is not durable, because whoever read it has gone.
     *
     * <p>Nothing more is sent to it from here on, and what was waiting for it goes. A message that is
     * out with a consumer stays until something becomes of it: the consumer may have asked for its
     * deliveries to be kept, and be about to come back for them. The queue goes with the last of
     * those, at once if there are none and otherwise by {@link #runHousekeeping}.
     *
     * <p>Unlike {@link #deleteSubscription} this waits for nothing, so a connection may call it on the
     * thread its own applies run on. There is nothing to wait for: no record says anything of a
     * subscription that is not durable, and a copy that is on its way to a queue which has gone is
     * dropped where it arrives.
     *
     * <p>Does nothing if there is no such subscription, which is so once this broker has stopped
     * leading, or if it is durable.
     */
    public void retireSubscription(String name) {
        synchronized (lock) {
            Subscribed there = subscriptions.get(name);
            if (there == null || there.subscription().durable()) {
                return;
            }
            subscriptions.remove(name);
            String queueName = there.subscription().queueName();
            dropPutsTo(queueName);
            MessageQueue queue = queues.remove(queueName);
            if (!isDone(queue)) {
                retired.put(queueName, queue);
            }
        }
    }

    /**
     * Drops what is waiting on a retired queue, and says whether that was the last of it. If not,
     * something on it is still out. Holds {@code lock}.
     */
    private boolean isDone(MessageQueue queue) {
        for (Message message : queue.snapshotReady()) {
            queue.discard(message.id());
            unpin(message.id());
        }
        return queue.inFlightCount() == 0;
    }

    /** How many subscriptions have ended with something of theirs still out. For tests. */
    int retiredCount() {
        synchronized (lock) {
            return retired.size();
        }
    }

    /** One subscription, by name. */
    public Optional<Subscription> subscription(String name) {
        synchronized (lock) {
            Subscribed found = subscriptions.get(name);
            return Optional.ofNullable(found == null ? null : found.subscription());
        }
    }

    /** Every subscription, in the order they were created. */
    public List<Subscription> subscriptions() {
        synchronized (lock) {
            List<Subscription> all = new ArrayList<>(subscriptions.size());
            for (Subscribed entry : subscriptions.values()) {
                all.add(entry.subscription());
            }
            return all;
        }
    }

    /** How many publications were accepted, how many copies they made, and how many reached nobody. */
    public long publications() {
        synchronized (lock) {
            return publications;
        }
    }

    public long publicationCopies() {
        synchronized (lock) {
            return publicationCopies;
        }
    }

    public long publicationsDiscarded() {
        synchronized (lock) {
            return publicationsDiscarded;
        }
    }

    /** Publishes with default options. */
    public PublishResult publish(String topic, byte[] body) throws IOException {
        return publish(topic, body, PutOptions.defaults());
    }

    /**
     * Publishes a message to a topic, delivering a copy to every subscription that wants it.
     *
     * <p>For the subscriptions whose queues are persistent, this returns only once the one record
     * carrying the publication is on stable storage. Inside a transaction, the record is written now
     * and the copies stay invisible until {@link #commit}.
     *
     * <p>A publication that matches no subscription is <em>discarded</em>, and that is not a
     * failure: a topic holds nothing, so there is nobody for it to be kept for. It is the rule JMS
     * states and the one that surprises people, so it is counted -- see
     * {@link #publicationsDiscarded()} -- rather than merely allowed.
     *
     * @return which subscriptions it reached and the message id each copy was given
     */
    public PublishResult publish(String topic, byte[] body, PutOptions options) throws IOException {
        PendingPublish pending = beginPublish(topic, body, options);
        if (pending.settled()) {
            return pending.result();
        }
        try {
            log.syncThrough(pending.sequence());
        } catch (IOException | RuntimeException e) {
            abortPublish(pending);
            throw e;
        }
        completePublish(pending);
        return pending.result();
    }

    /**
     * Publishes without holding this thread while the record is forced.
     *
     * <p>The same split {@link #putAsync} makes, for the same reason: see its javadoc.
     */
    public CompletableFuture<PublishResult> publishAsync(String topic, byte[] body,
                                                         PutOptions options, Executor applyOn)
            throws IOException {
        Objects.requireNonNull(applyOn, "applyOn");
        PendingPublish pending = beginPublish(topic, body, options);
        if (pending.settled()) {
            return CompletableFuture.completedFuture(pending.result());
        }
        return settleWhenDurable(pending.sequence(), () -> {
            completePublish(pending);
            return pending.result();
        }, failure -> abortPublish(pending), applyOn);
    }

    /**
     * A publication that has been logged but not yet applied in memory.
     *
     * @param result   what the publisher is owed
     * @param sequence the record that must be durable before any copy may be delivered
     * @param copies   the messages to enqueue, each already addressed to its subscription's queue
     */
    private record PendingPublish(PublishResult result, long sequence, List<Message> copies,
                                  List<MessageQueue> onto) {

        static PendingPublish settled(PublishResult result) {
            return new PendingPublish(result, -1, null, null);
        }

        boolean settled() {
            return copies == null;
        }
    }

    /**
     * Routes a publication and logs it, without waiting for the disk.
     *
     * <h2>Where the selector is applied</h2>
     *
     * <p>Here, when the publication is routed -- not when a subscriber gets a message. A copy is
     * made for a subscription only if that subscription's selector is satisfied, so a message a
     * subscriber does not want never reaches its queue at all.
     *
     * <p>That is the opposite of how a selector works on a queue, where the messages are already
     * there and a get walks them. It is better here for a reason that matters: a durable subscriber
     * that is offline for a week with a selector matching one message in a thousand would otherwise
     * come back to a queue holding the other nine hundred and ninety-nine, which it would then walk
     * on every get and never take. Filtering at the point of fan-out keeps the subscription's queue
     * to the messages the subscriber actually asked for, and makes the scan cost that
     * {@code relaymq_selector_scanned_messages_total} measures a queue's problem rather than a
     * topic's.
     */
    private PendingPublish beginPublish(String topic, byte[] body, PutOptions options)
            throws IOException {
        TopicAddress address = TopicAddress.parse(topic);
        synchronized (lock) {
            requireOpen();
            requireLeader("accept a publication");
            if (options.deliveryKey() != null) {
                // A claim identifies one stored message, and a publication is none or several. The
                // AMQP sender that wants one is publishing, and the README's known limits say what
                // it gets instead: at-least-once without the resend check.
                throw new IllegalArgumentException("a publication cannot carry a delivery key: it"
                        + " becomes one message per subscription, so there is no single delivery for"
                        + " a sender to claim");
            }

            long now = clock.millis();
            long expiry = options.timeToLive().isZero() || options.timeToLive().isNegative()
                    ? Message.NEVER_EXPIRES
                    : Deadline.after(now, options.timeToLive());

            // The message as published: a real message with real properties and no id, which is what
            // every subscription's selector is asked about. It is never enqueued and never logged in
            // this form.
            Message published = new Message(Message.UNASSIGNED_ID, topic, options.priority(), true,
                    now, expiry, 0, 0, options.properties(), body);
            MessageFields fields = MessageFields.of(published);

            List<Subscription> matched = new ArrayList<>();
            for (Subscribed entry : subscriptions.values()) {
                if (entry.subscription().covers(address)
                        && entry.selector().matches(fields)) {
                    matched.add(entry.subscription());
                }
            }
            // One record holds the publication and the name of every durable subscription it goes
            // to, so how large it is depends on how many of those are listening. The others are in
            // no record, and their number is nothing to do with whether this can be sent.
            long names = 0;
            for (Subscription subscription : matched) {
                if (queues.get(subscription.queueName()).config().persistent()) {
                    names += RecordCodec.encodedSize(subscription.name()) + Long.BYTES;
                }
            }
            refuseIfTooLarge(topic, body, options, names);

            // Only the disk is asked about, never a subscription's depth. A publication goes to
            // every subscription or to none, so a depth limit here could only mean one of two bad
            // things: one subscriber that has stopped reading silences the topic for all the
            // others, or it is skipped and quietly stops being a durable subscription. The disk is
            // what an undrained subscription actually spends, and the disk is what is guarded.
            // Before anything is counted or numbered, so a refused publication leaves no trace.
            for (Subscription subscription : matched) {
                if (queues.get(subscription.queueName()).config().persistent()) {
                    refuseIfShortOfSpace(body.length);
                    break;
                }
            }

            publications++;
            if (matched.isEmpty()) {
                publicationsDiscarded++;
                return PendingPublish.settled(new PublishResult(topic, List.of()));
            }

            List<LogRecord.Publish.Fanout> fanout = new ArrayList<>();
            List<Long> ids = new ArrayList<>(matched.size());
            Map<Subscription, Long> assigned = new LinkedHashMap<>();
            for (Subscription subscription : matched) {
                long id = nextMessageId++;
                assigned.put(subscription, id);
                ids.add(id);
                if (queues.get(subscription.queueName()).config().persistent()) {
                    fanout.add(new LogRecord.Publish.Fanout(subscription.name(), id));
                }
            }
            PublishResult result = new PublishResult(topic, ids);
            publicationCopies += ids.size();

            // The transaction comes first, before the question of whether anything has to be
            // written, and in that order for a reason a test found: a publication whose only
            // subscribers are non-durable has no record to write, and handling that case first sent
            // the copies straight to their queues -- delivered inside an open transaction, and still
            // there after a rollback. A transactional write is held by the transaction whether or
            // not it touches the disk, exactly as a put to a non-persistent queue is.
            if (options.txnId() != LogRecord.AUTOCOMMIT) {
                Transaction transaction = requireOpenTransaction(options.txnId());
                WriteAheadLog.Location written = null;
                if (!fanout.isEmpty()) {
                    written = log.appendLocating(new LogRecord.Publish(options.txnId(), topic,
                            options.priority(), now, expiry, options.properties(), body, fanout));
                    transaction.markLogged();
                    noteTransactionRecord(transaction.id(), written.sequence());
                    log.flush();
                }
                for (Map.Entry<Subscription, Long> copy : assigned.entrySet()) {
                    Message message = copyFor(published, copy.getKey(), copy.getValue());
                    if (written != null
                            && queues.get(copy.getKey().queueName()).config().persistent()) {
                        // Pinned from the moment it is logged, as a transactional put is, and for
                        // the same reason: a commit that found its record missing would commit
                        // nothing. One record, so every copy pins the same sequence and the horizon
                        // keeps it until the last of them is gone.
                        putSequence.put(copy.getValue(), written.sequence());
                        bodies.offer(copy.getValue(), published.bodyNoCopy());
                        message = message.at(written).withoutBody();
                    }
                    transaction.addPut(message);
                }
                return PendingPublish.settled(result);
            }

            if (fanout.isEmpty()) {
                // Every matching subscription is non-durable, so there is nothing to write: the
                // copies go straight on their in-memory queues, under the lock, with nothing to
                // force. Each carries its own body, because there is no log record for them to read
                // one back from.
                for (Map.Entry<Subscription, Long> copy : assigned.entrySet()) {
                    enqueueCopy(published, copy.getKey(), copy.getValue());
                }
                return PendingPublish.settled(result);
            }

            LogRecord.Publish record = new LogRecord.Publish(options.txnId(), topic,
                    options.priority(), now, expiry, options.properties(), body, fanout);

            WriteAheadLog.Location written = log.appendLocating(record);
            List<Message> copies = new ArrayList<>(assigned.size());
            List<MessageQueue> onto = new ArrayList<>(assigned.size());
            for (Map.Entry<Subscription, Long> copy : assigned.entrySet()) {
                Message message = copyFor(published, copy.getKey(), copy.getValue());
                MessageQueue queue = queues.get(copy.getKey().queueName());
                onto.add(queue);
                if (queue.config().persistent()) {
                    putSequence.put(copy.getValue(), written.sequence());
                    // Offered under this copy's own id: five subscribers to one topic read the body
                    // back five times otherwise, from the same place, for want of a cache entry.
                    bodies.offer(copy.getValue(), published.bodyNoCopy());
                    message = message.at(written).withoutBody();
                }
                copies.add(message);
            }
            logWritesInFlight++;
            return new PendingPublish(result, written.sequence(), copies, onto);
        }
    }

    /** The copy of a publication that one subscription gets. Holds {@code lock}. */
    private static Message copyFor(Message published, Subscription subscription, long id) {
        return published.copyForSubscription(id, subscription.name(), published.queue());
    }

    /** Enqueues one non-persistent copy directly. Holds {@code lock}. */
    private void enqueueCopy(Message published, Subscription subscription, long id) {
        MessageQueue queue = queues.get(subscription.queueName());
        queue.enqueue(copyFor(published, subscription, id));
        fireActivity(subscription.queueName());
    }

    /**
     * Applies a publication whose record is now on the disk.
     *
     * <p>One record, so one durability wait and then every copy at once. A subscriber cannot see a
     * publication that another subscriber's copy of is not also there, which is the atomicity the
     * single record buys.
     */
    private void completePublish(PendingPublish pending) {
        synchronized (lock) {
            try {
                for (int i = 0; i < pending.copies().size(); i++) {
                    Message copy = pending.copies().get(i);
                    MessageQueue queue = pending.onto().get(i);
                    if (queues.get(copy.queue()) == queue) {
                        queue.enqueue(copy);
                        fireActivity(copy.queue());
                    } else {
                        // The subscription ended between the record and this apply. Only one that is
                        // not durable can, and the record says nothing of those: deleteSubscription
                        // waits for the writes in flight, and retireSubscription does not. Asked of
                        // the queue and not of its name, which the next subscription may have by now
                        // and be to another topic.
                        unpin(copy.id());
                    }
                }
            } finally {
                finishLogWrite();
            }
        }
    }

    /** Undoes a publication whose record could not be confirmed. */
    private void abortPublish(PendingPublish pending) {
        synchronized (lock) {
            for (Message copy : pending.copies()) {
                unpin(copy.id());
            }
            finishLogWrite();
        }
    }

    /** Whether {@code messageId} is one of the copies this publication was fanned out into. */
    private static boolean publishedAs(LogRecord.Publish publish, long messageId) {
        for (LogRecord.Publish.Fanout entry : publish.fanout()) {
            if (entry.messageId() == messageId) {
                return true;
            }
        }
        return false;
    }

    /**
     * Confirms a message is handled, so the broker may forget it.
     *
     * <p>Outside a transaction this returns once the acknowledgement is durable. Inside one, the
     * message stays in flight until {@link #commit}, and a {@link #rollback} returns it for
     * redelivery.
     *
     * <p>By the id alone, which is to say on behalf of whoever holds the message. A caller with more
     * than one consumer has to say whose delivery it means; see {@link #acknowledge(Leased, long)}.
     *
     * @return false if the lease had already lapsed, in which case this acknowledgement had no effect
     */
    public boolean acknowledge(String queueName, long messageId) throws IOException {
        return acknowledge(queueName, messageId, LogRecord.AUTOCOMMIT);
    }

    /** Acknowledges within a transaction; see {@link #acknowledge(String, long)}. */
    public boolean acknowledge(String queueName, long messageId, long txnId) throws IOException {
        return acknowledge(queueName, messageId, WHOEVER, txnId);
    }

    /**
     * Acknowledges one delivery.
     *
     * @return false if that lease has lapsed, whether or not the message has been given to another
     *         consumer since; this acknowledgement then had no effect. Inside a transaction one that
     *         has lapsed is still good if nobody else has been given the message.
     */
    public boolean acknowledge(Leased delivery, long txnId) throws IOException {
        return acknowledge(delivery.queue(), delivery.messageId(), delivery.lease(), txnId);
    }

    private boolean acknowledge(String queueName, long messageId, long lease, long txnId)
            throws IOException {
        PendingAck pending = beginAcknowledge(queueName, messageId, lease, txnId);
        if (pending.settled()) {
            return pending.accepted();
        }
        try {
            log.syncThrough(pending.sequence());
        } catch (IOException | RuntimeException e) {
            abortLoggedWrite();
            throw e;
        }
        completeAcknowledge(pending);
        return true;
    }

    /**
     * Acknowledges a message without holding this thread while the record is forced.
     *
     * <p>The same acknowledgement, split at the disk, exactly as {@link #putAsync} splits a put. The
     * order that matters is unchanged: the record is on the disk before the message leaves memory,
     * because the reverse would let a crash in between lose the acknowledgement of a message already
     * dropped -- and that message would come back to a consumer that had already dealt with it.
     *
     * <p>Consuming pays this force once per message, so a consumer that acknowledges one at a time
     * was limited to one broker thread's worth of disk waiting in exactly the way a producer was.
     *
     * <p>The answer and the wait are handed back separately, and that split is the point of the
     * signature. Whether the acknowledgement was accepted is decided here, on the calling thread,
     * before anything reaches the disk; only the wait is deferred. A caller that keeps its own
     * per-connection bookkeeping can therefore update it in the order its client sent its commands,
     * on its own thread, and wait for the disk afterwards -- which is what keeps the broker's lease
     * records out of a second thread's hands.
     *
     * @param applyOn where the in-memory half runs once the record is durable
     * @throws IllegalArgumentException if the queue or the transaction is unknown
     */
    public Acknowledgement acknowledgeAsync(String queueName, long messageId, long txnId,
                                            Executor applyOn) throws IOException {
        return acknowledgeAsync(queueName, messageId, WHOEVER, txnId, applyOn);
    }

    /** As {@link #acknowledge(Leased, long)}, without holding this thread for the disk. */
    public Acknowledgement acknowledgeAsync(Leased delivery, long txnId, Executor applyOn)
            throws IOException {
        return acknowledgeAsync(delivery.queue(), delivery.messageId(), delivery.lease(), txnId,
                applyOn);
    }

    private Acknowledgement acknowledgeAsync(String queueName, long messageId, long lease,
                                             long txnId, Executor applyOn) throws IOException {
        Objects.requireNonNull(applyOn, "applyOn");
        // Thrown rather than returned as a failed future, so that a caller which acts on the answer
        // before waiting never gets as far as acting on a write that was refused outright.
        PendingAck pending = beginAcknowledge(queueName, messageId, lease, txnId);
        if (pending.settled()) {
            return new Acknowledgement(pending.accepted(), CompletableFuture.completedFuture(null));
        }
        return new Acknowledgement(true, settleWhenDurable(pending.sequence(), () -> {
            completeAcknowledge(pending);
            return (Void) null;
        }, failure -> abortLoggedWrite(), applyOn));
    }

    /**
     * What an acknowledgement decided, and when that decision is safe from a crash.
     *
     * <p>{@code accepted} is false for a lease that had already lapsed: the message had gone back for
     * redelivery before this acknowledgement arrived, so there was nothing to acknowledge and nothing
     * was written. That answer is final the moment it is given.
     *
     * <p>{@code durable} completes once the record is on the disk and the message has left memory. It
     * is already complete where no force was needed -- a non-persistent queue, or an acknowledgement
     * inside a transaction, whose durability is its commit's business.
     */
    public record Acknowledgement(boolean accepted, CompletableFuture<Void> durable) {

        public Acknowledgement {
            Objects.requireNonNull(durable, "durable");
        }
    }

    /**
     * An acknowledgement that has been logged but not yet applied in memory.
     *
     * <p>{@code settled} marks one that is already finished and carries its answer in
     * {@code accepted}: a lease that had lapsed (false), a message on a non-persistent queue, and one
     * acknowledged inside a transaction, whose durability is its commit's business.
     */
    private record PendingAck(boolean settled, boolean accepted, long sequence, String queueName,
                              long messageId) {

        static PendingAck settled(boolean accepted) {
            return new PendingAck(true, accepted, -1, null, -1);
        }
    }

    /** Does everything an acknowledgement does before its record has to be on the disk. */
    private PendingAck beginAcknowledge(String queueName, long messageId, long lease, long txnId)
            throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("acknowledge a message");
            MessageQueue queue = requireQueueOfDelivery(queueName);

            if (txnId == LogRecord.AUTOCOMMIT) {
                if (!isHeldUnder(queue, messageId, lease)) {
                    // Lapsed, and perhaps somebody else's by now, or a prepared transaction's:
                    // reserving a message takes its lease away. All of them answered as "your lease
                    // has gone", which is true and is an answer every consumer knows how to handle.
                    return PendingAck.settled(false);
                }
                if (!queue.config().persistent()) {
                    queue.acknowledge(messageId);
                    unpin(messageId);
                    return PendingAck.settled(true);
                }
                // Logged and forced before the message leaves memory. The reverse order would let a
                // crash in between lose the acknowledgement of a message already dropped in memory.
                long sequence =
                        log.append(new LogRecord.Ack(LogRecord.AUTOCOMMIT, queueName, messageId));
                queue.markEnding(messageId);
                logWritesInFlight++;
                return new PendingAck(false, true, sequence, queueName, messageId);
            }

            Transaction transaction = requireOpenTransaction(txnId);
            long before = transaction.acknowledgedUnder(queueName, messageId);
            if (queue.isLeasedUnder(messageId, before)) {
                return PendingAck.settled(true); // Said twice, and once is enough.
            }
            long held = lease;
            if (isHeldUnder(queue, messageId, lease)) {
                held = queue.leaseNumber(messageId);
            } else if ((lease == WHOEVER || lease >= leaseFloor && lease != MessageQueue.NOT_LEASED)
                    && queue.leaseAgain(messageId, clock.millis(),
                            queue.config().visibilityTimeoutMillis(), nextLease)) {
                // Too late, but nobody has been given the message since, so what this consumer did
                // with it is the only time it was done. Refusing would undo the rest of the
                // transaction to have the same work done again. It is leased again, because the
                // commit may be a while and until then it must not be given to anybody.
                held = nextLease++;
            } else {
                // Somebody else's now, or gone, or going, or spoken for by a transaction that has
                // been prepared and cannot be asked to share.
                return PendingAck.settled(false);
            }
            if (before != MessageQueue.NOT_LEASED) {
                // Written down once already. What changes is which delivery a rollback gives back.
                transaction.addAck(queueName, messageId, held);
                return PendingAck.settled(true);
            }
            if (queue.config().persistent()) {
                long txnSequence =
                        log.append(new LogRecord.Ack(transaction.id(), queueName, messageId));
                log.flush();
                transaction.markLogged();
                noteTransactionRecord(transaction.id(), txnSequence);
            }
            transaction.addAck(queueName, messageId, held);
            return PendingAck.settled(true);
        }
    }

    /**
     * Applies an acknowledgement whose record is now on the disk.
     *
     * <p>Runs on whichever thread was told the record is durable: the caller itself for
     * {@link #acknowledge}, or an apply thread for {@link #acknowledgeAsync}.
     */
    private void completeAcknowledge(PendingAck pending) {
        synchronized (lock) {
            try {
                MessageQueue queue = queueOfDelivery(pending.queueName());
                // discard, not acknowledge: exactly what replay does with an Ack record, which is to
                // remove the message from wherever it sits, so live state and recovered state cannot
                // disagree. Unpinned only if it was there; see applyRecovered.
                if (queue != null && queue.discard(pending.messageId())) {
                    unpin(pending.messageId());
                }
            } finally {
                finishLogWrite();
            }
        }
    }

    /**
     * Gives a message back unhandled. It is redelivered, or dead-lettered once it has failed more
     * than the queue tolerates.
     *
     * @return false if the lease had already lapsed
     */
    /**
     * Returns a leased message to its queue without counting a redelivery.
     *
     * <p>Distinct from {@link #negativeAcknowledge} on purpose, and the distinction matters. A
     * negative acknowledgement means "I tried to handle this and could not", which is what the
     * redelivery count counts and what eventually sends a poison message to the dead letter queue.
     * This means "I am not going to handle this", which is a different statement: a consumer
     * shutting down cleanly, or one releasing what it holds because its credit was withdrawn.
     *
     * <p>Counting the second as the first would let a client that releases everything on its way out
     * dead-letter a whole queue, and an operator would find a queue's worth of messages in the dead
     * letter queue with nothing in any log to say why. AMQP names both outcomes separately --
     * {@code released} and {@code modified} -- which is what made the gap visible here.
     *
     * <p>Nothing is written to the log, because nothing durable changed: a lease is not durable, so
     * a message that was in flight is already a ready message as far as recovery is concerned, and
     * the redelivery count this leaves alone is the one already on disk.
     *
     * @return false if the lease had already lapsed and the message went to another consumer
     */
    // ----------------------------------------------------------------------------------------
    // Held deliveries
    // ----------------------------------------------------------------------------------------

    /**
     * Holds a delivery for the consumer that had it, instead of offering it to anybody else.
     *
     * <p>For a consumer whose connection has gone but whose link may be resumed. Without this, a
     * dropped connection puts the message straight back on the queue, where another consumer takes
     * it -- correct, and at-least-once, but it means a network blip is indistinguishable from a
     * consumer that failed, and the same work is done twice.
     *
     * <p>The cost is liveness, and it is paid by every other consumer of the queue: a held message
     * is one nobody can have. That is why the hold is bounded, why nothing is held unless a client
     * asked for it, and why {@code hold} is capped by the caller rather than taken on trust.
     *
     * @return false if the message was not in flight -- its lease had already lapsed and it has
     *         gone to somebody else, so there is nothing left to hold.
     */
    public boolean holdDelivery(String queueName, long messageId, Duration hold) throws IOException {
        return holdDelivery(queueName, messageId, WHOEVER, hold);
    }

    /** Holds one delivery. False too if the message has been given to another consumer since. */
    public boolean holdDelivery(Leased delivery, Duration hold) throws IOException {
        return holdDelivery(delivery.queue(), delivery.messageId(), delivery.lease(), hold);
    }

    private boolean holdDelivery(String queueName, long messageId, long lease, Duration hold)
            throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("hold a delivery");
            MessageQueue queue = requireQueueOfDelivery(queueName);
            boolean held = isHeldUnder(queue, messageId, lease)
                    && queue.suspend(messageId, queue.leaseNumber(messageId),
                            Deadline.after(clock.millis(), Math.max(0, Deadline.millisOf(hold))));
            if (held) {
                LOG.fine(() -> "holding message " + messageId + " on " + queueName + " for "
                        + hold.toSeconds() + "s in case its consumer comes back");
            }
            return held;
        }
    }

    /**
     * Hands a held delivery back to the consumer it was being kept for.
     *
     * <p>Nothing is logged and no count moves, because nothing durable changed: the message never
     * left the queue, never reached the ready set, and was never given to anybody else. From the
     * log's point of view this delivery has simply been in flight the whole time, which is the
     * truth.
     *
     * @return the message exactly as it was first delivered, or empty if it is no longer being held
     */
    public Optional<Message> resumeDelivery(String queueName, long messageId) throws IOException {
        return resumeDelivery(queueName, messageId, WHOEVER).map(Delivery::message);
    }

    /**
     * Hands back the delivery that was held, as a new one.
     *
     * <p>New because the connection it was first made on may not be finished: what is still on its way
     * from there must not settle what has been handed to the link since.
     *
     * @param delivery the delivery as it was held
     */
    public Optional<Delivery> resumeDelivery(Leased delivery) throws IOException {
        return resumeDelivery(delivery.queue(), delivery.messageId(), delivery.lease());
    }

    private Optional<Delivery> resumeDelivery(String queueName, long messageId, long lease)
            throws IOException {
        Delivery resumed;
        synchronized (lock) {
            requireOpen();
            // The leader knows nothing of a hold made here, and may have given the message away.
            requireLeader("resume a delivery");
            MessageQueue queue = queueOfDelivery(queueName);
            if (queue == null || !isHeldUnder(queue, messageId, lease)) {
                return Optional.empty();
            }
            long number = nextLease;
            Optional<Message> held = queue.resumeSuspended(messageId, queue.leaseNumber(messageId),
                    clock.millis(), queue.config().visibilityTimeoutMillis(), number);
            if (held.isEmpty()) {
                return Optional.empty();
            }
            nextLease++;
            resumed = new Delivery(held.get(), number);
            if (resumed.message().hasResidentBody()) {
                return Optional.of(resumed);
            }
            byte[] cached = bodies.get(resumed.message().id());
            if (cached != null) {
                return Optional.of(resumed.with(resumed.message().withBody(cached)));
            }
        }
        return Optional.of(resumed.with(materialise(resumed.message())));
    }

    /**
     * What the body cache is holding and how well it is working.
     *
     * <p>Worth looking at for one reason: {@code misses} is the count of deliveries that went to the
     * disk for a body. On a queue that drains it should be near zero, and a broker where it is not
     * is one whose backlog has outgrown the cache -- which is the condition this design is meant to
     * survive rather than prevent, but is still the thing an operator would want to know.
     *
     * @param bytes     bodies held, in bytes
     * @param maxBytes  the budget they are held against
     * @param count     how many bodies
     * @param hits      deliveries answered from memory
     * @param misses    deliveries that read the log
     * @param evictions bodies dropped to stay inside the budget
     */
    public record BodyCacheStats(long bytes, long maxBytes, int count, long hits, long misses,
                                 long evictions) {
    }

    /** See {@link BodyCacheStats}. */
    public BodyCacheStats bodyCacheStats() {
        synchronized (lock) {
            return new BodyCacheStats(bodies.bytes(), bodies.maxBytes(), bodies.size(),
                    bodies.hits(), bodies.misses(), bodies.evictions());
        }
    }

    /**
     * The clock this broker measures deadlines against.
     *
     * <p>Published because the queue manager is not the only thing holding one. A suspended AMQP
     * link's hold is written down twice -- here, as the deadline on the delivery's lease, and in the
     * server's link registry, as the deadline on the suspension -- and the two have to run out
     * together. Reading the system clock in one place and an injected one in the other meant they
     * only agreed when the injected one happened to be the system clock, which is to say everywhere
     * except a test. That is also why the link registry's half of a hold could not be tested at all.
     */
    public Clock clock() {
        return clock;
    }

    /** How many deliveries are being held for consumers that have gone, across every queue. */
    public int heldDeliveryCount() {
        synchronized (lock) {
            int held = 0;
            for (MessageQueue queue : queues.values()) {
                held += queue.suspendedCount();
            }
            for (MessageQueue queue : retired.values()) {
                held += queue.suspendedCount();
            }
            return held;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Claimed deliveries
    // ----------------------------------------------------------------------------------------

    /**
     * The message id this broker already stored for a claimed delivery, if it holds one.
     *
     * <p>A sender asks this, through its protocol, when it does not know whether its last send
     * arrived: an answer means it did, and resending would duplicate it.
     *
     * <p>A leader's to answer, as a put is a leader's to take. A follower may hold the end of a log
     * that is about to be cut back, and the answer is a promise that the message is kept.
     *
     * @param queue the queue the sender is sending to. A claim on another queue is no answer: the
     *              message it stands for is not where this one is going.
     */
    public OptionalLong recordedDelivery(DeliveryKey key, String queue) {
        synchronized (lock) {
            requireLeader("say which deliveries it holds");
            Unsettled found = unsettled.get(key);
            return found == null || !found.queue().equals(queue)
                    ? OptionalLong.empty() : OptionalLong.of(found.messageId());
        }
    }

    /**
     * Records that a sender has given up its claim on a delivery, so the key may be reused.
     *
     * <p>Logged rather than merely forgotten, because a broker that forgot a settlement in memory
     * and then restarted would report the delivery as unsettled again, and a sender using the same
     * tag for a genuinely new message would have it answered 'already have it' and silently
     * dropped. The record is flushed, not forced: losing it costs one redundant round trip on the
     * next attach, and nothing else.
     *
     * <p>Wherever the claim is. One whose put is still at the disk, or whose transaction is still
     * open, is given up here and now and is never filed, which is why there is nothing for a caller
     * to wait for. The record comes after the put it is about and before the next one under that
     * key, so replay gives up the same one.
     *
     * @return false if this broker was not holding that delivery, which is not an error -- a sender
     *         settling twice, or settling after a restart that had already recorded it, is normal.
     */
    public boolean settleDelivery(DeliveryKey key) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("settle a delivery");
            boolean held = giveUpClaim(key);
            if (held) {
                log.flush();
            }
            return held;
        }
    }

    /** Takes a claim away and logs that, if the log says that there was one. */
    private boolean giveUpClaim(DeliveryKey key) throws IOException {
        List<Unsettled> held = takeClaim(key);
        if (held.stream().anyMatch(claim -> claim.sequence() >= 0)) {
            log.append(new LogRecord.DeliverySettled(key));
        }
        return !held.isEmpty();
    }

    /**
     * Takes away every claim under this key, wherever it is.
     *
     * <p>There may be more than one. A delivery sent in a transaction is not a message this broker has
     * until the commit, so the same one sent again meanwhile is another.
     */
    private List<Unsettled> takeClaim(DeliveryKey key) {
        List<Unsettled> held = new ArrayList<>(1);
        for (Map<DeliveryKey, Unsettled> claims : everyClaim()) {
            Unsettled claim = claims.remove(key);
            if (claim != null) {
                held.add(claim);
            }
        }
        return held;
    }

    /** Where a claim may be: filed, on its way to the disk, or in a transaction not yet resolved. */
    private List<Map<DeliveryKey, Unsettled>> everyClaim() {
        List<Map<DeliveryKey, Unsettled>> all = new ArrayList<>(2 + unsettledInTransaction.size());
        all.add(unsettled);
        all.add(unsettledInFlight);
        all.addAll(unsettledInTransaction.values());
        return all;
    }

    /** Holds a claim aside with the transaction it was made in. */
    private void claimInTransaction(long txnId, DeliveryKey key, Unsettled claim) {
        unsettledInTransaction.computeIfAbsent(txnId, id -> new LinkedHashMap<>()).put(key, claim);
    }

    /** Files the claims made in a transaction that has committed, but for those given up since. */
    private void fileClaimsOf(long txnId) {
        Map<DeliveryKey, Unsettled> claimed = unsettledInTransaction.remove(txnId);
        if (claimed != null) {
            unsettled.putAll(claimed);
        }
    }

    /**
     * Every delivery a sender still has a claim on, on one link to one queue.
     *
     * <p>This is what a recovering sender needs: it reattaches, and the broker tells it which of
     * its deliveries are already here. Anything on this list must not be sent again; anything
     * missing from it never arrived.
     */
    public List<DeliveryKey> unsettledDeliveries(String sender, String link, String queue) {
        synchronized (lock) {
            requireLeader("say which deliveries it holds");
            return Collections.unmodifiableList(claimsOf(unsettled, sender, link, queue));
        }
    }

    private static List<DeliveryKey> claimsOf(Map<DeliveryKey, Unsettled> claims, String sender,
                                              String link, String queue) {
        List<DeliveryKey> found = new ArrayList<>();
        for (Map.Entry<DeliveryKey, Unsettled> claim : claims.entrySet()) {
            DeliveryKey key = claim.getKey();
            if (key.sender().equals(sender) && key.link().equals(link)
                    && claim.getValue().queue().equals(queue)) {
                found.add(key);
            }
        }
        return found;
    }

    /**
     * Forgets every claim on one link to one queue, because the sender has finished with it for good.
     *
     * <p>A sender that closes a link rather than suspending it is saying it will never resume it,
     * so keeping its claims would pin log records nothing can ever release. A sender that merely
     * disconnects says no such thing, and its claims are kept -- that is the difference the whole
     * mechanism rests on.
     *
     * <p>Every one, as {@link #settleDelivery} does, and not only those a sender can be told of.
     *
     * @return how many claims were forgotten.
     */
    public int forgetDeliveries(String sender, String link, String queue) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("forget a sender's deliveries");
            Set<DeliveryKey> going = new LinkedHashSet<>();
            for (Map<DeliveryKey, Unsettled> claims : everyClaim()) {
                going.addAll(claimsOf(claims, sender, link, queue));
            }
            for (DeliveryKey key : going) {
                giveUpClaim(key);
            }
            if (!going.isEmpty()) {
                log.flush();
            }
            return going.size();
        }
    }

    /**
     * Forgets the claims on messages that went to a queue which is no more.
     *
     * <p>Nothing is logged, because replay does the same where it meets the record that removed the
     * queue. A claim outlives its message, which its consumer may have dealt with; it does not
     * outlive its queue, because a sender gives one up on a link to that queue and there can be none.
     * Kept, it would hold on to its part of the log for good.
     */
    private void forgetClaimsOn(String queue) {
        for (Map<DeliveryKey, Unsettled> claims : everyClaim()) {
            claims.values().removeIf(claim -> claim.queue().equals(queue));
        }
    }

    /**
     * Takes back what unresolved transactions have put on a queue which is no more.
     *
     * <p>A subscription may be removed while a transaction has publications for it. They go with it,
     * as the ones on its queue do, whether or not there is another of that name by the time of the
     * commit. Replay does the same with what it is holding back, which is what keeps it from making
     * the queue again for them: a message with no queue is otherwise one whose queue was pruned.
     */
    private void dropPutsTo(String queue) {
        for (Transaction transaction : transactions.unresolved()) {
            transaction.dropPutsTo(queue).forEach(message -> unpin(message.id()));
        }
        uncommitted.values().forEach(records -> dropPutsTo(queue, records));
        preparedRecords.values().forEach(records -> dropPutsTo(queue, records));
    }

    private static void dropPutsTo(String queue, List<Logged> records) {
        ListIterator<Logged> each = records.listIterator();
        while (each.hasNext()) {
            Logged logged = each.next();
            if (logged.record() instanceof LogRecord.Put put && put.queue().equals(queue)) {
                each.remove();
            } else if (logged.record() instanceof LogRecord.Publish publish) {
                List<LogRecord.Publish.Fanout> left = publish.fanout().stream()
                        .filter(copy -> !Subscription.queueNameOf(copy.subscription()).equals(queue))
                        .toList();
                if (left.isEmpty()) {
                    each.remove();
                } else if (left.size() < publish.fanout().size()) {
                    each.set(new Logged(logged.location(), new LogRecord.Publish(publish.txnId(),
                            publish.topic(), publish.priority(), publish.enqueueTime(),
                            publish.expiryTime(), publish.properties(), publish.body(), left)));
                }
            }
        }
    }

    /** How many claimed deliveries this broker is holding, across every sender. */
    public int unsettledDeliveryCount() {
        synchronized (lock) {
            return unsettled.size();
        }
    }

    /** The most claimed deliveries this broker will hold before refusing more. */
    public int maxUnsettledDeliveries() {
        return maxUnsettledDeliveries;
    }

    /**
     * Sets the ceiling on claimed deliveries. Configuration: call it before serving clients.
     *
     * <p>There has to be a ceiling, because every claim pins a log record against pruning, so a
     * sender that claims and never settles would grow the data directory without bound. Reaching it
     * refuses further claimed puts rather than dropping the oldest claims, because forgetting a
     * claim is how duplicates get in.
     */
    public void limitUnsettledDeliveries(int max) {
        if (max < 1) {
            throw new IllegalArgumentException("the unsettled delivery limit must be at least 1");
        }
        synchronized (lock) {
            maxUnsettledDeliveries = max;
        }
    }

    /**
     * Sets the most messages any one queue may hold, or {@link #UNLIMITED_QUEUE_DEPTH} for no limit.
     * Configuration: call it before serving clients.
     *
     * <p>A queue with no limit is bounded by the disk if it is persistent and by the heap if it is
     * not, and a producer that outruns its consumers finds that bound on behalf of every other
     * queue in the broker. With a limit, the producer that is ahead is the one that is told so.
     *
     * <p>One number for every queue, and not recorded in the log: it is how this broker is being
     * run, not something a queue was defined with, so it can be raised by restarting with another
     * number and a replica is free to be run with a different one. A queue already deeper than a
     * newly set limit keeps everything it has and takes nothing more until it has drained below
     * it. Replay and replication never consult it -- a record in the log was accepted once and is
     * not asked again.
     */
    public void limitQueueDepth(int max) {
        if (max < 0) {
            throw new IllegalArgumentException("the queue depth limit must not be negative, got "
                    + max + "; " + UNLIMITED_QUEUE_DEPTH + " means no limit");
        }
        synchronized (lock) {
            maxQueueDepth = max;
        }
    }

    /**
     * Stops this broker taking on new messages while less than {@code floorBytes} is free on the
     * volume holding its data directory. Zero removes the floor. Configuration: call it before
     * serving clients.
     *
     * <p>Only puts and publications that would write a body are refused. Acknowledgements,
     * commits, rollbacks and everything else that finishes work already held go on being accepted,
     * because those are what free space; see {@link FreeSpaceFloor} for why that needs a reserve.
     */
    public void requireFreeSpace(long floorBytes) {
        requireFreeSpace(floorBytes, () -> {
            try {
                return Files.getFileStore(dataDirectory).getUsableSpace();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
    }

    /**
     * As {@link #requireFreeSpace(long)}, asking {@code usableBytes} how much is free.
     *
     * <p>For a store whose free space is not the file system's to report, and for tests, which
     * cannot fill a disk and should not try.
     */
    public void requireFreeSpace(long floorBytes, java.util.function.LongSupplier usableBytes) {
        if (floorBytes < 0) {
            throw new IllegalArgumentException("the free space floor must not be negative, got "
                    + floorBytes + "; zero means no floor");
        }
        synchronized (lock) {
            freeSpace = floorBytes == 0 ? null : new FreeSpaceFloor(floorBytes, usableBytes);
        }
    }

    /**
     * The limits this broker is run with, and how often each has turned a message away.
     *
     * @param maxQueueDepth    the most messages one queue may hold, or
     *                         {@link #UNLIMITED_QUEUE_DEPTH}
     * @param freeSpaceFloor   bytes that must stay free for new messages to be accepted, or zero
     * @param freeSpaceSeen    what the store last reported free, or -1 if there is no floor, it has
     *                         not been asked yet, or it could not say
     * @param refusedQueueFull puts refused because their queue was full
     * @param refusedLowSpace  puts and publications refused because the disk was below the floor
     */
    public record LimitStats(int maxQueueDepth, long freeSpaceFloor, long freeSpaceSeen,
                             long refusedQueueFull, long refusedLowSpace) {
    }

    public LimitStats limitStats() {
        synchronized (lock) {
            return new LimitStats(maxQueueDepth,
                    freeSpace == null ? 0 : freeSpace.floorBytes(),
                    freeSpace == null ? FreeSpaceFloor.UNKNOWN : freeSpace.lastSeenBytes(),
                    refusedQueueFull, refusedLowSpace);
        }
    }

    public boolean release(String queueName, long messageId) throws IOException {
        return release(queueName, messageId, WHOEVER);
    }

    /** Returns one delivery without counting it. False if that lease has lapsed. */
    public boolean release(Leased delivery) throws IOException {
        return release(delivery.queue(), delivery.messageId(), delivery.lease());
    }

    private boolean release(String queueName, long messageId, long lease) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("return a message");
            MessageQueue queue = requireQueueOfDelivery(queueName);
            if (!isHeldUnder(queue, messageId, lease)) {
                return false;
            }
            queue.requeue(queue.takeBack(messageId,
                    MessageQueue.Holder.lease(queue.leaseNumber(messageId))).orElseThrow());
            fireActivity(queueName);
            return true;
        }
    }

    /**
     * Returns a message because a consumer reported that it could not process it.
     *
     * <p>Advances the backout count, which is the count {@code maxRedelivery} is measured against:
     * the consumer has said the message itself is the problem.
     */
    public boolean negativeAcknowledge(String queueName, long messageId) throws IOException {
        return negativeAcknowledge(queueName, messageId, WHOEVER);
    }

    /** Refuses one delivery. False if that lease has lapsed. */
    public boolean negativeAcknowledge(Leased delivery) throws IOException {
        return negativeAcknowledge(delivery.queue(), delivery.messageId(), delivery.lease());
    }

    private boolean negativeAcknowledge(String queueName, long messageId, long lease)
            throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("return a message");
            MessageQueue queue = requireQueueOfDelivery(queueName);
            if (!isHeldUnder(queue, messageId, lease)) {
                return false;
            }
            returnForRedelivery(queue, messageId);
            return true;
        }
    }

    /**
     * The answer to a return, and the wait for its record, as two separate things.
     *
     * <p>Shaped like {@link Acknowledgement} and for the same reason: whether there was anything to
     * return is known before the disk is involved, and a caller with bookkeeping of its own -- a
     * session holding the lease -- must be able to act on that answer without waiting. Only the wait
     * is deferred.
     *
     * @param returned false if the message was not in flight, so there was nothing to return
     * @param durable  completes when the redelivery record is on the disk; already complete when
     *                 there was nothing to write
     */
    public record Returned(boolean returned, CompletableFuture<Void> durable) {

        public Returned {
            Objects.requireNonNull(durable, "durable");
        }
    }

    /**
     * Returns a message a consumer reported it could not process, without holding this thread while
     * the record is forced.
     *
     * <p>The last of the forcing writes to be split at the disk. What it writes is a redelivery
     * record -- the same record a rollback writes for each message it hands back -- and what that
     * record carries is the backout count {@code maxRedelivery} is measured against. The message
     * goes back on the queue only once that record is down, which is the order that matters: a
     * message redelivered with its count lost would be retried past its limit, and a poison message
     * is exactly the one that must not be.
     *
     * <p>A message that has been tried too often is dead-lettered instead, and that path writes more
     * than one record -- the acknowledgement off the source queue and the arrival on the dead letter
     * queue share an internal transaction. They are appended together and the wait is for the
     * commit record that closes it, so the move is still atomic: recovery can never see the message
     * on both queues or on neither.
     *
     * <p>A non-persistent queue writes nothing and is applied on the calling thread.
     *
     * @param applyOn where the in-memory half runs once the record is durable
     * @throws IllegalArgumentException if the queue does not exist
     */
    public Returned negativeAcknowledgeAsync(String queueName, long messageId, Executor applyOn)
            throws IOException {
        return negativeAcknowledgeAsync(queueName, messageId, WHOEVER, applyOn);
    }

    /** Refuses one delivery. Nothing is returned if that lease has lapsed. */
    public Returned negativeAcknowledgeAsync(Leased delivery, Executor applyOn) throws IOException {
        return negativeAcknowledgeAsync(delivery.queue(), delivery.messageId(), delivery.lease(),
                applyOn);
    }

    private Returned negativeAcknowledgeAsync(String queueName, long messageId, long lease,
                                              Executor applyOn) throws IOException {
        Objects.requireNonNull(applyOn, "applyOn");
        PendingReturn planned;
        synchronized (lock) {
            requireOpen();
            requireLeader("return a message");
            MessageQueue queue = requireQueueOfDelivery(queueName);
            if (!isHeldUnder(queue, messageId, lease)) {
                return new Returned(false, CompletableFuture.completedFuture(null));
            }
            planned = planReturn(queue, messageId, currentHolder(queue, messageId),
                    Message::withOneMoreRedelivery);
            if (planned.sequence() < 0) {
                // Nothing was written, so there is nothing to wait for and nothing to hand over.
                //
                // Clarity rather than correctness, and mutation testing says so: breaking this
                // branch breaks no test, because settleWhenDurable would take its own already-durable
                // path for a sequence of -1 (isDurable compares forcedBefore > sequence, and
                // forcedBefore is never negative) and apply on this thread anyway. Kept because
                // falling through would count a write in flight and finish it one line later for no
                // reason, and because a reader should not have to know that -1 happens to be durable.
                applyReturn(planned);
                return new Returned(true, CompletableFuture.completedFuture(null));
            }
            logWritesInFlight++;
        }
        return new Returned(true, settleWhenDurable(planned.sequence(), () -> {
            completeReturn(planned);
            return (Void) null;
        }, failure -> abortLoggedWrite(), applyOn));
    }

    /** Moves a returned message once its records are on the disk. */
    private void completeReturn(PendingReturn planned) {
        synchronized (lock) {
            try {
                applyReturn(planned);
            } finally {
                finishLogWrite();
            }
        }
    }

    /**
     * Returns messages whose consumer went away without saying anything about them.
     *
     * <p>What a server calls when a connection drops, a link is torn down, or a hold for a
     * reattaching link runs out. Each message goes back for another attempt and its abandonment
     * count advances, but its backout count does not, and the distinction is the whole reason this
     * is not {@code negativeAcknowledge}: the broker does not know the same thing in the two cases.
     * A rejection is a consumer reporting a failure; a dropped connection is the broker hearing
     * nothing, and it cannot tell a delivery that failed from one that was never looked at. A
     * consumer with a thousand-message prefetch loses its whole buffer when its socket drops, and
     * counting those as a thousand failed attempts would dead-letter work nobody had touched --
     * which is exactly what this broker used to do. Not free either, though: an abandonment is
     * still counted, against a much larger limit, because a consumer that crashes on the same
     * message every time it starts would otherwise keep its queue stopped for good.
     *
     * <p>Takes the whole set because every caller has one. A client holds as many messages as its
     * prefetch allows, and when its socket goes they all come back at the same instant; handing
     * them back one at a time appended a record and forced it per message, serially, under this
     * class's lock. A consumer with a thousand-message prefetch therefore made its own disconnect
     * into a thousand sequential {@code fsync}s with the whole broker queued behind them -- the
     * same shape of problem the housekeeping sweep had, from the other end of the same path. The
     * records are now appended together, forced once, and applied together.
     *
     * <p>Unlike most of this class it does not refuse what it cannot find. A delivery whose queue
     * has been deleted, or whose lease lapsed just before this ran, is skipped rather than thrown
     * over, because the callers are teardown paths with nothing to tell and nobody to tell it to:
     * every one of them used to catch exactly those two cases per message and log them at
     * {@code FINE}. What they could not do is survive an unwritable log, and that they still
     * cannot -- an {@link IOException} here means the whole batch is undecided and in memory
     * nothing has moved.
     *
     * @return how many messages were actually handed back, which is at most the number asked for
     */
    public int abandonAll(Collection<Leased> deliveries) throws IOException {
        if (deliveries.isEmpty()) {
            return 0;
        }
        synchronized (lock) {
            requireOpen();
            requireLeader("return messages");

            List<PendingReturn> planned = new ArrayList<>(deliveries.size());
            boolean logged = false;
            for (Leased delivery : deliveries) {
                MessageQueue queue = queueOfDelivery(delivery.queue());
                if (queue == null
                        || !isHeldUnder(queue, delivery.messageId(), delivery.lease())) {
                    continue;
                }
                PendingReturn one = planReturn(queue, delivery.messageId(),
                        MessageQueue.Holder.lease(delivery.lease()),
                        Message::withOneMoreAbandonment);
                planned.add(one);
                logged |= one.sequence() >= 0;
            }
            // Two mutations survive here and both are recorded rather than chased. Hard-coding the
            // flag to true breaks no test, because syncThrough returns without touching the disk
            // when everything is already forced -- so the flag saves a call and not a force, and it
            // is kept for the same reason it is kept in planSweep: a teardown on non-persistent
            // queues should not be asking the log for anything. Moving the apply up into the
            // planning loop breaks no test either, because this method holds the lock across both
            // halves, so no other thread can see the half-applied state and a crash in the window
            // takes the whole process with it. The one divergence is the one the javadoc claims: if
            // the force throws, the order below is what leaves the queues as they were. Provoking
            // that needs a log that fails on demand, which this broker has no way to build.
            if (logged) {
                log.sync();
            }
            for (PendingReturn one : planned) {
                applyReturn(one);
            }
            return planned.size();
        }
    }

    // ----------------------------------------------------------------------------------------
    // Transactions
    // ----------------------------------------------------------------------------------------

    /** Begins a transaction and returns its id. */
    public long beginTransaction() {
        synchronized (lock) {
            requireOpen();
            requireLeader("begin a transaction");
            return transactions.begin().id();
        }
    }

    /**
     * Commits a transaction: its puts become visible and its acknowledgements take effect, both at
     * the same instant.
     *
     * <p>The commit record is forced before anything is applied in memory. Up to that force the
     * transaction is not committed and a crash discards it; after it, a crash replays it. There is
     * no window in which it is half done.
     */
    public void commit(long txnId) throws IOException {
        commit(txnId, false);
    }

    private void commit(long txnId, boolean resolvingBranch) throws IOException {
        PendingCommit pending = beginCommit(txnId, resolvingBranch);
        if (pending.needsForce()) {
            // The commit record is forced here, with the lock released, and applied below. Up to the
            // force the transaction is not committed and a crash discards it; after it, a crash
            // replays it. Dropping the lock moves nothing across that line -- it only lets other
            // producers log while this one waits on the disk.
            try {
                log.syncThrough(pending.sequence());
            } catch (IOException | RuntimeException e) {
                abortCommit(pending);
                throw e;
            }
        }
        completeCommit(pending);
    }

    /**
     * Commits without holding this thread while the commit record is forced.
     *
     * <p>The same commit, split at the disk, exactly as {@link #putAsync} splits a put -- and the
     * line it must not move is the sharpest one in this broker. A transaction's puts become visible
     * and its acknowledgements take effect at the instant its commit record is durable, all of them
     * together; before that force a crash discards the whole transaction, after it a crash replays
     * the whole transaction. There is no window in which it is half done, and which thread crosses
     * that line does not change where the line is.
     *
     * <p>A transaction that logged nothing has nothing to force and is applied on the calling
     * thread, exactly as before.
     *
     * @param applyOn where the in-memory half runs once the commit record is durable
     * @throws IllegalArgumentException if the transaction is unknown
     */
    public CompletableFuture<Void> commitAsync(long txnId, Executor applyOn) throws IOException {
        Objects.requireNonNull(applyOn, "applyOn");
        // Thrown rather than returned as a failed future, for the reason given on acknowledgeAsync:
        // a caller that updates its own records before waiting must not do so for a refused commit.
        PendingCommit pending = beginCommit(txnId, false);
        if (!pending.needsForce()) {
            completeCommit(pending);
            return CompletableFuture.completedFuture(null);
        }
        return settleWhenDurable(pending.sequence(), () -> {
            completeCommit(pending);
            return (Void) null;
        }, failure -> abortCommit(pending), applyOn);
    }

    /**
     * A commit whose record is in the log but not yet applied in memory.
     *
     * <p>A sequence of -1 means the transaction logged nothing -- it only read, or it only touched
     * non-persistent queues -- so there is no record to wait for and nothing a crash could replay.
     */
    private record PendingCommit(long txnId, long sequence) {
        boolean needsForce() {
            return sequence >= 0;
        }
    }

    /** Logs the commit record, if there is anything to commit. */
    private PendingCommit beginCommit(long txnId, boolean resolvingBranch) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("commit a transaction");
            Transaction transaction = requireUndecided(txnId);
            requireResolvableById(transaction, resolvingBranch, "committed");

            if (!transaction.hasLoggedWork()) {
                transaction.markDecided();
                return new PendingCommit(txnId, -1);
            }
            long sequence = log.append(new LogRecord.TxnCommit(txnId));
            transaction.markDecided();
            for (Transaction.PendingAck ack : transaction.pendingAcks()) {
                MessageQueue queue = queueOfDelivery(ack.queue());
                if (queue != null) {
                    // Reserved first, for one whose lease ran out while the transaction was open: it
                    // is back among the ready, and would be delivered and could be dead-lettered
                    // while the record that ends it is on its way to the disk.
                    queue.reserve(ack.messageId(), txnId);
                    queue.markEnding(ack.messageId());
                }
            }
            committing.put(txnId, sequence);
            logWritesInFlight++;
            return new PendingCommit(txnId, sequence);
        }
    }

    /** Undoes a commit whose record could not be confirmed: nobody is told that it has a message. */
    private void abortCommit(PendingCommit pending) {
        synchronized (lock) {
            committing.remove(pending.txnId());
            finishLogWrite();
        }
    }

    /**
     * An open transaction, or the answer there would be if it were already over.
     *
     * <p>Between an outcome being logged and being applied it is still among the open ones, and a
     * second outcome would be a record contradicting the first and an apply that found nothing.
     */
    private Transaction requireUndecided(long txnId) {
        Transaction transaction = transactions.require(txnId);
        if (transaction.isDecided()) {
            throw new IllegalArgumentException("no open transaction with id " + txnId);
        }
        return transaction;
    }

    /**
     * A transaction that may be added to, asked before the record that adds to it is written.
     *
     * <p>A put or an acknowledgement written after the record that commits or prepares its transaction
     * is one that replay does not find there. The client would have been told that it was taken, and a
     * restart would undo it.
     */
    private Transaction requireOpenTransaction(long txnId) {
        Transaction transaction = requireUndecided(txnId);
        transaction.requireOpen();
        return transaction;
    }

    /** Applies a committed transaction once its record is on the disk, or at once if it had none. */
    private void completeCommit(PendingCommit pending) {
        synchronized (lock) {
            try {
                applyCommitted(pending.txnId());
            } finally {
                if (pending.needsForce()) {
                    finishLogWrite();
                }
            }
        }
    }

    /** Applies a committed transaction in memory. Holds {@code lock}; the commit record is forced. */
    private void applyCommitted(long txnId) {
        Transaction transaction = transactions.require(txnId);
        committing.remove(txnId);
        fileClaimsOf(txnId);
        for (Message message : transaction.pendingPuts()) {
            MessageQueue queue = queues.get(message.queue());
            if (queue != null) {
                queue.enqueue(message);
            }
        }
        for (Message message : transaction.pendingPuts()) {
            fireActivity(message.queue());
        }
        for (Transaction.PendingAck ack : transaction.pendingAcks()) {
            MessageQueue queue = queueOfDelivery(ack.queue());
            // discard rather than acknowledge, matching what replay does with the same Ack record:
            // a lease that lapsed while the transaction was open put the message back in the ready
            // set, where acknowledge would not find it and replay would. Unpinned only if it was
            // there: one that was dead-lettered meanwhile has a pin that is not this queue's.
            if (queue != null && queue.discard(ack.messageId())) {
                unpin(ack.messageId());
            }
        }

        transaction.markCommitted();
        forgetBranch(transaction);
        transactions.release(txnId);
        transactionFirstSequence.remove(txnId);
    }

    /**
     * Abandons a transaction. Its puts are discarded and the messages it acknowledged go back for
     * redelivery, with their backout counts advanced.
     */
    public void rollback(long txnId) throws IOException {
        rollback(txnId, false);
    }

    private void rollback(long txnId, boolean resolvingBranch) throws IOException {
        PendingRollback pending = beginRollback(txnId, resolvingBranch);
        if (pending.needsForce()) {
            try {
                log.syncThrough(pending.sequence());
            } catch (IOException | RuntimeException e) {
                abortLoggedWrite();
                throw e;
            }
        }
        completeRollback(pending);
    }

    /**
     * Rolls back without holding this thread while the records are forced.
     *
     * <p>The last of the writes to be split at the disk, and the one whose force is paying for the
     * least. The abort record itself needs no force at all: replay buffers an uncommitted
     * transaction and drops it at the end of the log, so a crash that loses the record reaches the
     * same state the record would have produced, and an id is not given out again while there is a
     * record of it, so no later commit can claim the buffer. What the force is really for is the <em>other</em> records a
     * rollback writes -- one per message it hands back, advancing the backout count that decides
     * when a message is poison. Lose those and a message gets one more attempt than its limit
     * allows.
     *
     * <p>Which is why this is a batching change as much as a threading one. Each returned message
     * used to force on its own, so rolling back a transaction of fifty cost fifty serial
     * {@code fsync}s on the caller's thread. They are now appended in one pass with the abort record
     * and forced once, and the in-memory half runs when that force lands.
     *
     * <p>A transaction that logged nothing and held nothing in flight is rolled back on the calling
     * thread, with no record and no force.
     *
     * @param applyOn where the in-memory half runs once the records are durable
     * @throws IllegalArgumentException if the transaction is unknown
     */
    public CompletableFuture<Void> rollbackAsync(long txnId, Executor applyOn) throws IOException {
        Objects.requireNonNull(applyOn, "applyOn");
        // Thrown rather than returned as a failed future, as on acknowledgeAsync and commitAsync.
        PendingRollback pending = beginRollback(txnId, false);
        if (!pending.needsForce()) {
            completeRollback(pending);
            return CompletableFuture.completedFuture(null);
        }
        return settleWhenDurable(pending.sequence(), () -> {
            completeRollback(pending);
            return (Void) null;
        }, failure -> abortLoggedWrite(), applyOn);
    }

    /**
     * A rollback whose records are in the log but whose effect has not happened in memory.
     *
     * <p>A sequence of -1 means nothing was written: the transaction logged no work and held nothing
     * in flight, or everything it touched was on a non-persistent queue.
     */
    private record PendingRollback(long txnId, long sequence, List<PendingReturn> returns) {
        boolean needsForce() {
            return sequence >= 0;
        }
    }

    /** Logs the abort record and every return it implies, applying none of them. */
    private PendingRollback beginRollback(long txnId, boolean resolvingBranch) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("roll back a transaction");
            Transaction transaction = requireUndecided(txnId);
            requireResolvableById(transaction, resolvingBranch, "rolled back");

            long sequence = -1;
            if (transaction.hasLoggedWork()) {
                sequence = log.append(new LogRecord.TxnRollback(txnId));
            }
            List<PendingReturn> returns = new ArrayList<>();
            for (Transaction.PendingAck ack : transaction.pendingAcks()) {
                MessageQueue queue = queueOfDelivery(ack.queue());
                // Null where applyCommitted also checks for it: the queue can have been deleted
                // under the transaction, and a deleted queue has already handed its messages back.
                if (queue == null) {
                    continue;
                }
                // Only what this transaction still has: its own reservation if it was prepared, or the
                // delivery it acknowledged. If that lapsed the message is back already, and may be
                // another consumer's or another transaction's.
                MessageQueue.Holder holder = MessageQueue.Holder.transaction(txnId);
                if (queue.heldBy(ack.messageId(), holder).isEmpty()) {
                    holder = MessageQueue.Holder.lease(ack.lease());
                }
                if (queue.heldBy(ack.messageId(), holder).isPresent()) {
                    PendingReturn planned = planReturn(queue, ack.messageId(), holder,
                            Message::withOneMoreRedelivery);
                    returns.add(planned);
                    sequence = Math.max(sequence, planned.sequence());
                }
            }
            transaction.markDecided();
            if (sequence >= 0) {
                logWritesInFlight++;
            }
            return new PendingRollback(txnId, sequence, returns);
        }
    }

    /** Applies a rolled-back transaction once its records are on the disk, or at once if it had none. */
    private void completeRollback(PendingRollback pending) {
        synchronized (lock) {
            try {
                applyRolledBack(pending);
            } finally {
                if (pending.needsForce()) {
                    finishLogWrite();
                }
            }
        }
    }

    /** Applies a rolled-back transaction in memory. Holds {@code lock}; its records are forced. */
    private void applyRolledBack(PendingRollback pending) {
        Transaction transaction = transactions.require(pending.txnId());
        for (Message message : transaction.pendingPuts()) {
            // Discarded, so its put record pins nothing. The record stays in the log until the
            // segment goes, where replay will drop it for want of a commit.
            unpin(message.id());
        }
        for (PendingReturn planned : pending.returns()) {
            applyReturn(planned);
        }

        // The claims go with the messages. A sender resending after a rollback is sending
        // something this broker does not have, and must be allowed to.
        unsettledInTransaction.remove(pending.txnId());

        transaction.markRolledBack();
        forgetBranch(transaction);
        transactions.release(pending.txnId());
        transactionFirstSequence.remove(pending.txnId());
    }

    public int openTransactionCount() {
        synchronized (lock) {
            return transactions.openCount();
        }
    }

    // ----------------------------------------------------------------------------------------
    // Two-phase commit
    // ----------------------------------------------------------------------------------------

    /**
     * Promises that a transaction can be committed, under a transaction manager's branch name.
     *
     * <p>After this returns, the transaction is <em>in doubt</em>: this broker will not decide its
     * outcome, and nothing -- a dropped connection, a restart, an idle week -- makes it go away. Only
     * {@link #commitPrepared(Xid)} or {@link #rollbackPrepared(Xid)} ends it.
     *
     * <h2>What preparing has to do beyond writing a record</h2>
     *
     * <p>It takes the transaction's acknowledged messages out of circulation. An acknowledgement
     * inside an open transaction leaves its message in flight under the lease of the consumer that
     * acknowledged it, and a lease can lapse: the message goes back to the ready set and another
     * consumer can be handed it, with the eventual commit discarding it from wherever it ended up.
     * For a local transaction that race has a visible outcome and no promise attached. Once this
     * broker has answered "prepared" it has promised an outcome it cannot take back, so the messages
     * are reserved -- held with no deadline, invisible to {@link #get}, untouched by the lease
     * sweeper -- until the outcome arrives. See {@link MessageQueue#reserve}.
     *
     * <p>One of them may have been given to somebody else already, its lease having run out. Then there
     * is nothing to promise, and the prepare is refused: that consumer, or the branch it has since
     * prepared, may have been told the same.
     *
     * <p>The record is forced before this returns, exactly as a commit is. A transaction manager
     * told "prepared" may immediately commit another resource manager's branch on the strength of
     * it, so the promise must be on the disk before the answer leaves. A prepare lost in a crash
     * after being acknowledged is the single failure two-phase commit exists to prevent.
     *
     * @param txnId the transaction to prepare, which must be open
     * @param xid   the branch name, which must not already name a prepared transaction here
     * @throws IllegalArgumentException if there is no such open transaction
     * @throws BranchTakenException     if the branch is prepared, or being prepared, under a different
     *                                  transaction
     * @throws LeaseLostException       if somebody else has a message it acknowledged. Nothing has been
     *                                  written; all that is left for the transaction is to roll back
     */
    public void prepare(long txnId, Xid xid) throws IOException {
        PendingPrepare pending = beginPrepare(txnId, xid);
        if (pending.needsForce()) {
            try {
                log.syncThrough(pending.sequence());
            } catch (IOException | RuntimeException e) {
                // The reservations beginPrepare took are deliberately left in place. A force that
                // threw says nothing about whether the record reached the disk, so this broker may
                // yet come back with the branch in doubt; giving the messages away now and finding
                // the prepare record on restart is the one outcome that cannot be repaired. Holding
                // them costs a rollback, which the transaction manager will ask for anyway once the
                // prepare comes back a failure.
                //
                // The name is given back. That is not a promise to anybody: a log that has failed
                // takes no other prepare, and what this one left in it is settled by the restart.
                synchronized (lock) {
                    preparing.remove(xid, txnId);
                }
                abortLoggedWrite();
                throw e;
            }
        }
        completePrepare(pending);
    }

    private record PendingPrepare(long txnId, Xid xid, long sequence) {
        boolean needsForce() {
            return sequence >= 0;
        }
    }

    private PendingPrepare beginPrepare(long txnId, Xid xid) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("prepare a transaction");
            if (xid == null) {
                throw new IllegalArgumentException("a prepare must name the branch it prepares");
            }
            Transaction transaction = requireUndecided(txnId);
            Long already = preparedByXid.get(xid);
            if (already != null && already != txnId) {
                throw new BranchTakenException("branch " + xid.canonical()
                        + " is already prepared here, by another transaction", already);
            }
            if (transaction.isPrepared()) {
                // Nothing to do and, more to the point, nothing to write. A second prepare record
                // for the same transaction is a record replay would have to reconcile with the
                // first, and the answer to 'prepare this again' is the answer already given.
                if (!xid.equals(transaction.xid())) {
                    throw new IllegalArgumentException("transaction " + txnId
                            + " is already prepared as branch " + transaction.xid().canonical());
                }
                return new PendingPrepare(txnId, xid, -1);
            }
            Long underWay = preparing.get(xid);
            if (underWay != null) {
                // Refused and not made to wait for the answer. Whichever way that goes, this is a
                // transaction manager with one name for two transactions.
                throw new BranchTakenException("branch " + xid.canonical()
                        + " is already being prepared here, by another transaction", underWay);
            }

            // All of them looked at before any is taken, so that a refusal changes nothing.
            for (Transaction.PendingAck ack : transaction.pendingAcks()) {
                MessageQueue queue = queueOfDelivery(ack.queue());
                if (queue != null
                        && queue.isHeldElsewhere(ack.messageId(), ack.lease(), txnId)) {
                    throw new LeaseLostException("transaction " + txnId + " cannot be prepared: the"
                            + " lease on message " + ack.messageId() + " from " + ack.queue()
                            + " ran out after it was acknowledged, and somebody else has it now");
                }
            }

            // Reserved before the record is written, not after. The reservation is what stops the
            // lease sweeper handing one of these messages to somebody else, and the window this
            // closes is exactly the one the force opens.
            for (Transaction.PendingAck ack : transaction.pendingAcks()) {
                MessageQueue queue = queueOfDelivery(ack.queue());
                if (queue != null) {
                    queue.reserve(ack.messageId(), txnId);
                }
            }

            preparing.put(xid, txnId);
            long sequence = -1;
            if (transaction.hasLoggedWork()) {
                try {
                    sequence = log.append(new LogRecord.TxnPrepare(txnId, xid));
                } catch (IOException | RuntimeException | Error e) {
                    preparing.remove(xid);
                    throw e;
                }
                logWritesInFlight++;
            }
            // Until that is applied nothing may be added and nobody else may end it, this broker
            // included as it stops leading: what the log says is that it is in doubt.
            transaction.markDecided();
            return new PendingPrepare(txnId, xid, sequence);
        }
    }

    private void completePrepare(PendingPrepare pending) {
        synchronized (lock) {
            try {
                Transaction transaction = transactions.require(pending.txnId());
                if (!transaction.isPrepared()) {
                    transaction.markPrepared(pending.xid());
                }
                preparedByXid.put(pending.xid(), pending.txnId());
            } finally {
                preparing.remove(pending.xid(), pending.txnId());
                if (pending.needsForce()) {
                    finishLogWrite();
                }
            }
        }
    }

    /**
     * Commits a branch this broker prepared, whether it prepared it before or after the last restart.
     *
     * @throws IllegalArgumentException if no such branch is in doubt here, which is what a
     *                                 transaction manager is told when it asks twice
     */
    public void commitPrepared(Xid xid) throws IOException {
        commit(requirePrepared(xid, "commit"), true);
    }

    /** Rolls back a branch this broker prepared, returning its messages for redelivery. */
    public void rollbackPrepared(Xid xid) throws IOException {
        rollback(requirePrepared(xid, "roll back"), true);
    }

    /** Commits a branch if it is still that transaction; see {@link #preparedAs}. */
    public void commitPrepared(Xid xid, long txnId) throws IOException {
        commit(requirePrepared(xid, txnId, "commit"), true);
    }

    /** Rolls back a branch if it is still that transaction; see {@link #preparedAs}. */
    public void rollbackPrepared(Xid xid, long txnId) throws IOException {
        rollback(requirePrepared(xid, txnId, "roll back"), true);
    }

    /**
     * Which transaction a branch in doubt is here, or 0 if there is no such branch.
     *
     * <p>A branch identifier is the transaction manager's, and once resolved it can be used again.
     * This says which use of it is meant.
     */
    public long preparedAs(Xid xid) {
        synchronized (lock) {
            return preparedByXid.getOrDefault(xid, 0L);
        }
    }

    /**
     * Refuses to resolve a prepared transaction by its local id.
     *
     * <p>Once prepared, a transaction belongs to its branch, and the only things that may end it are
     * {@link #commitPrepared(Xid)} and {@link #rollbackPrepared(Xid)}. Everything else that resolves
     * transactions by id has to be stopped here, and one of those callers is the reason this check
     * exists rather than being left to the wire layer: a client that disconnects has every
     * transaction it owned rolled back, which for a prepared one would be the broker breaking its
     * promise because a socket went away. A transaction manager prepares and then quite normally
     * disconnects, perhaps for hours, before coming back to ask what is in doubt.
     *
     * @param resolvingBranch whether the caller came in through the prepared path and so is the
     *                        transaction manager's own answer
     */
    private void requireResolvableById(Transaction transaction, boolean resolvingBranch,
                                       String what) {
        if (transaction.isPrepared() && !resolvingBranch) {
            throw new IllegalStateException("transaction " + transaction.id()
                    + " is prepared as branch " + transaction.xid().canonical()
                    + " and can only be " + what + " by that branch");
        }
    }

    private long requirePrepared(Xid xid, String what) {
        return requirePrepared(xid, preparedAs(xid), what);
    }

    private long requirePrepared(Xid xid, long expected, String what) {
        synchronized (lock) {
            if (xid == null) {
                throw new IllegalArgumentException("a branch identifier is required");
            }
            requireLeader(what + " a prepared transaction");
            Long txnId = preparedByXid.get(xid);
            if (txnId == null || txnId != expected) {
                // Deliberately the same answer for "never prepared" and "already resolved". A
                // transaction manager recovering from its own crash asks about branches it may have
                // already finished, and telling it which of the two it hit would be inventing a
                // distinction this broker does not keep: once resolved, a branch is forgotten.
                throw new IllegalArgumentException("no prepared transaction to " + what
                        + " for branch " + xid.canonical());
            }
            return txnId;
        }
    }

    /**
     * Every branch this broker has prepared and not yet resolved: XA's {@code recover}.
     *
     * <p>What a transaction manager asks for after its own crash, to find the work it left behind.
     * Sorted by the order they were prepared in, which is the order they are easiest to read in and
     * costs nothing to maintain.
     *
     * <p>A follower names them too, although it can end none of them: they are what it will have to
     * answer for if it is promoted.
     */
    public List<Xid> preparedTransactions() {
        synchronized (lock) {
            List<Xid> branches = new ArrayList<>(preparedByXid.keySet());
            preparedRecords.keySet().forEach(txnId -> branches.add(recoveredBranches.get(txnId).xid()));
            return List.copyOf(branches);
        }
    }

    /** How many transactions are in doubt, for the metrics endpoint and the broker info. */
    public int preparedTransactionCount() {
        synchronized (lock) {
            return preparedByXid.size() + preparedRecords.size();
        }
    }

    // ----------------------------------------------------------------------------------------
    // Housekeeping
    // ----------------------------------------------------------------------------------------

    /**
     * Returns messages whose consumers never acknowledged them in time, and discards expired ones,
     * across every queue.
     *
     * <p>A server calls this on a timer. It is exposed so that tests can drive it deterministically
     * against a controlled clock rather than waiting on wall time.
     *
     * @return how many messages were reclaimed for redelivery
     */
    public int runHousekeeping() throws IOException {
        synchronized (lock) {
            requireOpen();
            if (!role.isLeader()) {
                // A follower's leases are its leader's business, and reclaiming one here would mean
                // writing a record of its own. Returns zero rather than refusing, because a server
                // runs housekeeping on a timer and a role change should not start logging failures.
                return 0;
            }
            // Planned across every queue and forced once for the lot. A broker with fifty queues
            // whose consumers all went at the same time pays one force for the sweep, not one per
            // queue and not one per message -- and since this whole method holds the lock, that is
            // also how long everything else waits.
            //
            // One clock reading for the whole sweep, so that a queue visited late is not judged
            // against a later instant than one visited early.
            long sweptAt = clock.millis();
            List<Swept> swept = new ArrayList<>();
            boolean logged = false;
            List<MessageQueue> all = new ArrayList<>(queues.values());
            all.addAll(retired.values());
            for (MessageQueue queue : all) {
                Swept one = planSweep(queue, sweptAt);
                swept.add(one);
                logged |= one.logged();
            }
            if (logged) {
                log.sync();
            }
            int reclaimed = 0;
            for (Swept one : swept) {
                reclaimed += applySweep(one);
            }
            // After the sweep, which has just taken back what nobody came back for.
            retired.values().removeIf(this::isDone);
            return reclaimed;
        }
    }

    /**
     * Discards the parts of the log that recovery would no longer read, and reports what went.
     *
     * <p>A queue manager that is never pruned grows for as long as it runs, because the log records
     * every acknowledgement as faithfully as every put. This is the operation that bounds it.
     *
     * <h2>What makes a record redundant</h2>
     *
     * <p>Replaying the log rebuilds the queues. A record can go only if replaying without it would
     * rebuild exactly the same queues, which is true of every record below the <em>horizon</em>: the
     * earliest log position that any live message or open transaction still depends on. Everything
     * below it describes messages that have since been acknowledged, expired, or moved aside.
     *
     * <h2>Why the definitions are re-stated first</h2>
     *
     * <p>Queue settings are logged once, when the queue is created, so they sit at the very front of
     * the log — exactly the region pruning wants to drop. Each prune therefore writes every
     * persistent queue's definition again, above the horizon, before deleting anything, and with them
     * whatever else only the oldest records may say, such as how far ids have got. The cost is
     * a handful of small records per prune; the alternative is a broker that forgets its dead letter
     * targets the first time it tidies up.
     *
     * <h2>Interruption</h2>
     *
     * <p>Safe to lose power in the middle of. The definitions are forced before the first deletion,
     * and {@link WriteAheadLog#pruneBefore} removes whole segments oldest-first, so whatever
     * survives is still an unbroken run of the log with its definitions intact.
     */
    public PruneReport pruneLog() throws IOException {
        synchronized (lock) {
            requireOpen();
            // A prune re-states the queue definitions, which means appending records. A follower's
            // log has to stay byte-identical to its leader's, so it cannot. See the known limits in
            // the README: a follower's log grows until it is promoted.
            requireLeader("prune the log");
            // A message moved to a dead letter queue is pinned as the move is applied. One whose
            // records are down and not yet applied is pinned by nothing, and would be pruned away.
            awaitAppliedLog("prune the log");
            long horizon = horizonSequence();

            // Rolled first so the re-stated definitions begin a segment of their own. Appending them
            // to the segment that is currently open would weld them to whatever redundant records it
            // already holds, and pin that segment in place for as long as the definitions matter.
            log.roll();
            boolean restated = false;
            if (epoch > 0) {
                // The epoch is re-stated along with the definitions, and for the same reason: the
                // record that said which epoch is in force may be in a segment about to be deleted,
                // and a log whose records cannot be dated is a log no replica can be checked against.
                //
                // The one its last record was written in, where that is known. A broker that voted
                // in a later epoch and was then started by itself is in that one, without a record
                // to say that it began. Said here, it would be one that begins, and what is open
                // across this prune would be dropped by the next replay as its leader's before it.
                long last = log.nextSequence() - 1;
                long inForce = epochAt(last);
                log.append(inForce == 0 || inForce == epoch ? new LogRecord.EpochBegin(epoch, leaderId)
                        : new LogRecord.EpochBegin(inForce, leaderAt(last)));
                restated = true;
            }
            if (!membership.isEmpty()) {
                // And the membership, for a third version of the same reason. Until a replica can be
                // reseeded this was invisible: a surviving broker keeps its membership in the
                // consensus file, so pruning the record away cost it nothing. A broker reseeded from
                // this log has no consensus file worth anything and learns the cluster only from
                // what it is sent -- so a log that does not say leaves it unable to vote, and a
                // cluster one short of the majority it needs.
                log.append(new LogRecord.MembershipChange(membership));
                restated = true;
            }
            for (MessageQueue queue : queues.values()) {
                if (queue.config().persistent()) {
                    log.append(defineRecord(queue.config()));
                    restated = true;
                }
            }
            for (Subscribed entry : subscriptions.values()) {
                if (entry.subscription().durable()) {
                    // And the subscriptions, for the same reason as the definitions: the record that
                    // created one may be in a segment about to be deleted, and a broker that comes
                    // back with the subscription's queue but not its routing entry is a durable
                    // subscriber that is still connected, still acknowledging, and receiving nothing
                    // new ever again.
                    log.append(new LogRecord.SubscriptionCreate(entry.subscription().name(),
                            entry.subscription().filter().text(), entry.subscription().selector()));
                    restated = true;
                }
            }
            if (transactions.anyBegun()) {
                // And how far transaction ids have got, or a log with none left in it would have the
                // next start give them out again from the first. A replica may still be holding the
                // records of one that this broker never ended, and would commit them with the new
                // one's. As the end of a transaction that has no records, which changes nothing
                // wherever it is read. Not of one that has been given out: that may still be open.
                log.append(new LogRecord.TxnRollback(transactions.nextInternalId()));
                restated = true;
            }
            if (nextMessageId > 1) {
                // And message ids, which a consumer may keep so as to know a message that it is sent
                // twice. Given out again after a restart, one would have it take a new message for an
                // old one and drop it. As the acknowledgement of a message there never was, on no
                // queue at all, which finds nothing to do.
                log.append(new LogRecord.Ack(LogRecord.AUTOCOMMIT, "", nextMessageId++));
                restated = true;
            }
            if (restated) {
                log.sync();
            }

            WriteAheadLog.PruneResult result = log.pruneBefore(horizon, newOldest -> {
                // The epoch of the record just below what will survive. A replica resuming at the
                // new oldest record asks about exactly that position, and after this prune nothing
                // in the log can answer it.
                consensus.recordEpochFloor(newOldest, epochAt(newOldest));
                String ledBy = leaderAt(newOldest);
                epochStarts.headMap(newOldest, false).clear();
                epochLeaders.headMap(newOldest, false).clear();
                noteEpochStart(newOldest, consensus.epochFloorEpoch(), ledBy);
            });
            PruneReport report = new PruneReport(horizon, result.segmentsRemoved(),
                    result.bytesReclaimed(), log.segmentCount(), log.totalBytes());
            LOG.log(Level.INFO, () -> "pruned the log below sequence " + report.horizonSequence()
                    + ": removed " + report.segmentsRemoved() + " segment(s), "
                    + report.bytesReclaimed() + " byte(s); " + report.segmentsRemaining()
                    + " segment(s) and " + report.bytesRemaining() + " byte(s) remain");
            return report;
        }
    }

    /**
     * The earliest log position recovery would still have to read.
     *
     * <p>Computed by scanning every pin rather than kept incrementally on purpose: a stale minimum
     * would delete a record something still needs, and pruning is rare enough that walking the live
     * set costs nothing worth saving.
     */
    private long horizonSequence() {
        // With nothing live, everything already written is redundant.
        long horizon = log.nextSequence();
        for (long sequence : putSequence.values()) {
            horizon = Math.min(horizon, sequence);
        }
        for (long sequence : transactionFirstSequence.values()) {
            horizon = Math.min(horizon, sequence);
        }
        // A claimed delivery pins the put it was recorded in, even after that message has been
        // consumed and acknowledged: the record is the only evidence that this broker already took
        // the delivery, and pruning it would let a resend through as a new message.
        for (Unsettled claim : unsettled.values()) {
            if (claim.sequence() >= 0) {
                horizon = Math.min(horizon, claim.sequence());
            }
        }
        for (Map<DeliveryKey, Unsettled> pending : unsettledInTransaction.values()) {
            for (Unsettled claim : pending.values()) {
                if (claim.sequence() >= 0) {
                    horizon = Math.min(horizon, claim.sequence());
                }
            }
        }
        return horizon;
    }

    private void noteTransactionRecord(long txnId, long sequence) {
        transactionFirstSequence.putIfAbsent(txnId, sequence);
    }

    /** A point-in-time view of the log, for monitoring and for deciding when to prune. */
    /** How many times the log has forced the disk; see {@link WriteAheadLog#forceCount()}. */
    public long forceCount() {
        return log.forceCount();
    }

    /**
     * How long the log has spent in {@code fsync}; see {@link WriteAheadLog.ForceStats}.
     *
     * <p>Deliberately not behind the lock. These are atomics on the log, and a metrics scrape must
     * never be able to queue behind a write -- an exporter that contends with the hot path is a
     * monitoring system that makes the thing it is monitoring slower.
     */
    /** Ready messages evaluated against a selector, across every get; see {@link #selectorScans}. */
    public long selectorScans() {
        synchronized (lock) {
            return selectorScans;
        }
    }

    public WriteAheadLog.ForceStats forceStats() {
        return log.forceStats();
    }


    public LogStats logStats() throws IOException {
        synchronized (lock) {
            return new LogStats(log.segmentCount(), log.totalBytes(), log.nextSequence(),
                    putSequence.size(), transactions.openCount(), unsettled.size());
        }
    }

    /**
     * One queue's worth of a sweep: decided and written, not yet applied.
     *
     * @param expired messages already off the ready set, whose acknowledgement records are written
     *                and whose bookkeeping has still to be forgotten
     * @param returns lapsed leases planned by {@link #planReturn}
     * @param logged  whether anything was appended, and so whether a force is owed
     */
    private record Swept(List<Long> expired, List<PendingReturn> returns, boolean logged) {

        static final Swept NOTHING = new Swept(List.of(), List.of(), false);
    }

    /**
     * Decides what one sweep of a queue does and writes it down, forcing nothing.
     *
     * <p>Split from {@link #applySweep} so that a sweep costs one force rather than one per message.
     * It used to cost one each, and a sweep is the one place where "one per message" is not a
     * figure of speech: a consumer with a thousand-message prefetch that drops its socket leaves a
     * thousand leases to lapse at the same instant, and every one of them was appending a record and
     * forcing it on its own, in a loop, under this class's lock. Both callers hold that lock across
     * the whole sweep -- housekeeping does, and so does {@code get} -- so those forces were not only
     * slow, they were slow with every other operation on the broker waiting behind them.
     *
     * <p>Expiries are the one thing here that touches memory before its record is written, because
     * {@code removeExpired} both finds and removes them. That order is safe for this case and only
     * this case: an expired message whose acknowledgement is lost in a crash comes back on replay,
     * is found to be expired again, and is removed again. Nothing else in a sweep is self-healing
     * that way, which is why nothing else is done here.
     */
    private Swept planSweep(MessageQueue queue, long now) throws IOException {
        List<Message> expired = queue.removeExpired(now);
        // A delivery being held for a link that may come back is reclaimed by this same path when
        // its hold runs out; see MessageQueue.Lease for why it is not treated differently.
        List<Long> lapsed = queue.lapsedLeaseIds(now);
        if (expired.isEmpty() && lapsed.isEmpty()) {
            return Swept.NOTHING;
        }

        boolean logged = false;
        List<Long> expiredIds = new ArrayList<>(expired.size());
        for (Message message : expired) {
            if (queue.config().persistent()) {
                log.append(new LogRecord.Ack(LogRecord.AUTOCOMMIT, queue.name(), message.id()));
                logged = true;
            }
            expiredIds.add(message.id());
        }

        List<PendingReturn> returns = new ArrayList<>(lapsed.size());
        for (long messageId : lapsed) {
            // Abandoned, not failed. A lease that runs out is the broker hearing nothing, and under
            // a large prefetch it is the commonest way to hear nothing: messages sit in a consumer's
            // buffer while it works through the ones in front, and their leases lapse without the
            // application ever seeing them.
            PendingReturn planned = planReturn(queue, messageId, currentHolder(queue, messageId),
                    Message::withOneMoreAbandonment);
            returns.add(planned);
            logged |= planned.sequence() >= 0;
        }
        // The flag saves a call, not a force, and mutation testing says so: hard-coding it to true
        // breaks no test, because syncThrough returns without touching the disk when everything is
        // already forced. Kept because a sweep of non-persistent queues should not be asking the log
        // to do anything at all, and because the alternative leaves a reader wondering whether it
        // forces.
        return new Swept(expiredIds, returns, logged);
    }

    /** Applies what {@link #planSweep} decided, its records already on the disk. */
    private int applySweep(Swept swept) {
        for (long messageId : swept.expired()) {
            unpin(messageId);
        }
        for (PendingReturn planned : swept.returns()) {
            applyReturn(planned);
        }
        return swept.returns().size();
    }

    /** Sweeps one queue, forcing once for all of it. Holds {@code lock}, as both callers do. */
    private int sweep(MessageQueue queue, long now) throws IOException {
        Swept swept = planSweep(queue, now);
        if (swept.logged()) {
            log.sync();
        }
        return applySweep(swept);
    }

    /**
     * Puts a message back because a consumer said it tried and failed.
     *
     * <p>The backout count is written to the log before the message becomes visible again, so a
     * restart cannot reset it. Without that, a message that poisons its consumer would be retried
     * forever across restarts instead of landing on the dead letter queue.
     */
    private void returnForRedelivery(MessageQueue queue, long messageId) throws IOException {
        returnToQueue(queue, messageId, Message::withOneMoreRedelivery);
    }

    /**
     * The shared half: advance whichever count applies, then requeue or dead-letter.
     *
     * @param advance which count this return advances, and therefore what the broker is claiming to
     *                know about the delivery that has just ended
     */
    private void returnToQueue(MessageQueue queue, long messageId, UnaryOperator<Message> advance)
            throws IOException {
        PendingReturn planned =
                planReturn(queue, messageId, currentHolder(queue, messageId), advance);
        if (planned.sequence() >= 0) {
            log.sync();
        }
        applyReturn(planned);
    }

    /**
     * One message on its way back from a consumer: decided and logged, not yet moved in memory.
     *
     * <p>The split exists for {@link #rollbackAsync}. A rollback hands back every message its
     * transaction had acknowledged, and each of those used to cost a force of its own -- a
     * transaction of fifty rolled back serially through fifty {@code fsync}s. Planned this way they
     * are appended in one pass and forced once, together with the abort record, and the in-memory
     * half runs afterwards with nothing left to wait for.
     *
     * <p>Nothing here moves a message. That is the point: a force that fails must leave the broker
     * as it found it, and the only way to be sure of that is for the deciding half to decide and write
     * and no more. All that changes is the number of the lease, which is what stops the consumer that
     * gave the message back from settling it again meanwhile. The pins move in {@link #applyReturn} with the queues, late, even
     * though they are bookkeeping about records already written.
     *
     * @param sequence the last record appended for this return, or -1 if it was not logged at all --
     *                 a non-persistent queue has nothing to write and nothing to wait for
     */
    private sealed interface PendingReturn {
        long sequence();

        /**
         * Back on its own queue, to be tried again.
         *
         * @param holder who it is taken back from, which has to be who still has it by then
         */
        record Requeue(MessageQueue queue, long messageId, MessageQueue.Holder holder,
                       Message retried, long sequence) implements PendingReturn {
        }

        /** Tried too often, and the queue is configured to throw it away rather than keep it. */
        record Discard(MessageQueue queue, long messageId, long sequence) implements PendingReturn {
        }

        /**
         * Moved to another queue: tried too often, or requeued from where that had put it.
         *
         * @param moved       the message as it will sit on the other queue: a new location, no body, and
         *                    the new queue's name on it
         * @param newSequence the record the moved message is to be read back from, or -1 if the other
         *                    queue is not persistent and there is nothing to read back
         */
        record Move(MessageQueue source, MessageQueue target, Message moved,
                    long newSequence, long sequence) implements PendingReturn {
        }
    }

    /** The consumer that has this message now, whoever it is. */
    private static MessageQueue.Holder currentHolder(MessageQueue queue, long messageId) {
        return MessageQueue.Holder.lease(queue.leaseNumber(messageId));
    }

    /**
     * Decides what happens to a returned message and writes it down, without applying anything.
     *
     * @param holder who is giving it back, which the caller has checked is who has it
     */
    private PendingReturn planReturn(MessageQueue queue, long messageId, MessageQueue.Holder holder,
                                     UnaryOperator<Message> advance) throws IOException {
        Message delivered = queue.heldBy(messageId, holder)
                .orElseThrow(() -> new IllegalStateException(
                        "message " + messageId + " is not in flight on " + queue.name()));
        Message retried = advance.apply(delivered);

        if (returnedTooOften(queue.config(), retried)) {
            Message whole = wholeIfReadable(queue, retried);
            if (whole != null) {
                PendingReturn planned = planDeadLetter(queue, whole);
                queue.markEnding(messageId);
                return planned;
            }
        }

        long sequence = -1;
        if (queue.config().persistent()) {
            sequence = log.append(new LogRecord.Redeliver(queue.name(), retried.id(),
                    retried.redeliveryCount(), retried.abandonedCount()));
        }
        if (!holder.transaction()) {
            // On a queue that is not persistent as well: a rollback that has something else to write
            // gives those messages back when that is on the disk, with the rest.
            queue.markReturning(messageId, holder.number(), nextLease);
            holder = MessageQueue.Holder.lease(nextLease++);
        }
        return new PendingReturn.Requeue(queue, messageId, holder, retried, sequence);
    }

    /**
     * Whether a queue gives up on a message.
     *
     * <p>What counts is what happened on this queue. A dead letter arrives with the counts it was given
     * up on for, and held against it again those had the dead letter queue give up on it at the first
     * look anybody took, which where there is no further queue to move it to is throwing it away.
     *
     * <p>A queue that puts up with any number of failures, has nowhere to send a message and has the
     * ordinary limit on deliveries nobody answered is a dead letter queue this broker made. That limit is
     * there only because nobody chose it, and it is not kept to: a message given up on there is gone.
     */
    private static boolean returnedTooOften(QueueConfig config, Message message) {
        if (config.maxRedelivery() == Integer.MAX_VALUE && !config.hasDeadLetterQueue()
                && config.maxAbandoned() == QueueConfig.DEFAULT_MAX_ABANDONED) {
            return false;
        }
        return message.redeliveriesHere() > config.maxRedelivery()
                || message.abandonmentsHere() > config.maxAbandoned();
    }

    /**
     * A message with the body a move to the dead letter queue has to write again, or null if the log
     * will not give it up.
     *
     * <p>Such a message goes back on its own queue instead, its count past the limit, and is tried
     * again the next time round. Failing here would take with it every other message being returned in
     * the same pass, whose records are already written, and one damaged record would stop the
     * housekeeping of every queue on the broker.
     */
    private Message wholeIfReadable(MessageQueue queue, Message message) {
        if (!queue.config().hasDeadLetterQueue()) {
            return message;
        }
        try {
            return materialise(message);
        } catch (IOException e) {
            LOG.log(Level.SEVERE, "message " + message.id() + " on " + queue.name() + " has been"
                    + " returned too often, and stays there because its body could not be read to"
                    + " move it to " + queue.config().deadLetterQueue(), e);
            return null;
        }
    }

    /** Moves a returned message in memory, its records already on the disk. */
    private void applyReturn(PendingReturn planned) {
        switch (planned) {
            case PendingReturn.Requeue requeue -> {
                if (requeue.queue().takeBack(requeue.messageId(), requeue.holder()).isEmpty()) {
                    // Somebody got there first. Only reachable since rollbackAsync widened the gap
                    // between deciding on a return and making it: a lease that lapses in that gap
                    // puts the message back itself, and requeueing it again would duplicate it, or
                    // take it from the consumer it has been given to since. Or it was acknowledged in
                    // that gap, and is going. The record stays in the log and
                    // replay reaches the same place, because a redelivery record only advances a
                    // count.
                    return;
                }
                // A redelivery is the same arrival again, not a new one, so the arrival count stands.
                requeue.queue().requeue(requeue.retried());
                fireActivity(requeue.queue().name());
            }
            case PendingReturn.Discard discard -> {
                discard.queue().discard(discard.messageId());
                unpin(discard.messageId());
            }
            case PendingReturn.Move move -> {
                // The message keeps its id across the move, so this overwrites the pin rather than
                // adding one: what has to survive now is the arrival on the other queue.
                long id = move.moved().id();
                unpin(id);
                if (move.newSequence() >= 0) {
                    putSequence.put(id, move.newSequence());
                }
                move.source().discard(id);
                move.target().enqueue(move.moved());
                fireActivity(move.target().name());
            }
        }
    }

    /** Moves a poison message off its queue, or discards it if that is what the queue is set to do. */
    private PendingReturn planDeadLetter(MessageQueue source, Message message) throws IOException {
        if (!source.config().hasDeadLetterQueue()) {
            // Configured to discard. Still logged, or recovery would resurrect it.
            long sequence = -1;
            if (source.config().persistent()) {
                sequence = log.append(
                        new LogRecord.Ack(LogRecord.AUTOCOMMIT, source.name(), message.id()));
            }
            return new PendingReturn.Discard(source, message.id(), sequence);
        }

        String dlqName = source.config().deadLetterQueue();
        MessageQueue dlq = queues.get(dlqName);
        if (dlq == null) {
            // Created here rather than in the applying half, because the records written below name
            // this queue and must not name one that does not exist. It is the one piece of memory
            // this half touches, and it is safe to leave behind if the force never lands: defining a
            // queue is idempotent, and a crash either replays the definition or reaches this again.
            dlq = createQueue(new QueueConfig(dlqName, source.config().persistent(),
                    Integer.MAX_VALUE, null, QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
        }

        // Its body was read back by the caller. A message on its way to the dead letter queue is one
        // whose body has usually been in the log for a while, and the move writes a new record under
        // the new queue's name -- so this is the one path that has to hold the body to do its work.
        // It is also the rarest, which is why it may pay for the read.
        return planMove(source, dlq, message.movedTo(dlqName));
    }

    /**
     * Writes down that a message goes from one queue to another, atomically.
     *
     * <p>The removal and the arrival share one transaction in the log, so recovery can never see the
     * message on both queues or on neither.
     *
     * @param moved the message as it is to be on {@code target}, with its body
     */
    private PendingReturn planMove(MessageQueue source, MessageQueue target, Message moved)
            throws IOException {
        if (!source.config().persistent() && !target.config().persistent()) {
            return new PendingReturn.Move(source, target, moved, -1, -1);
        }

        long internalTxn = transactions.nextInternalId();
        if (source.config().persistent()) {
            log.append(new LogRecord.Ack(internalTxn, source.name(), moved.id()));
        }
        long newSequence = -1;
        if (target.config().persistent()) {
            WriteAheadLog.Location written = log.appendLocating(toPutRecord(internalTxn, moved));
            newSequence = written.sequence();
            // Pointed at the new record, not the old one: the old put is being acknowledged
            // away in this same transaction, and may be pruned the moment it is.
            moved = moved.at(written).withoutBody();
        }
        long sequence = log.append(new LogRecord.TxnCommit(internalTxn));
        return new PendingReturn.Move(source, target, moved, newSequence, sequence);
    }

    // ----------------------------------------------------------------------------------------

    /**
     * Forgets everything this broker was keeping for a message that has gone.
     *
     * <p>The pin against pruning and the cached body end together, because they answer the same
     * question from opposite sides: the pin says the log record must survive while the message
     * might still be read, and the cached body is that read made cheap. A message that has been
     * acknowledged, purged, deleted or moved will not be read again.
     *
     * <p>One method rather than two calls at fourteen sites, so that the two cannot drift apart. A
     * stale pin is an unprunable log; a stale body is the cache's budget spent on messages that no
     * longer exist, which on a queue that drains quickly is most of it.
     */
    private void unpin(long messageId) {
        putSequence.remove(messageId);
        bodies.forget(messageId);
    }

    private MessageQueue requireQueue(String name) {
        return required(name, queues.get(name));
    }

    /**
     * The queue somebody has a delivery from, or null if there is none. It may be one that nobody can
     * be given anything more from; see {@link #retired}.
     */
    private MessageQueue queueOfDelivery(String name) {
        MessageQueue queue = queues.get(name);
        return queue != null ? queue : retired.get(name);
    }

    private MessageQueue requireQueueOfDelivery(String name) {
        return required(name, queueOfDelivery(name));
    }

    private static MessageQueue required(String name, MessageQueue queue) {
        if (queue == null) {
            throw new IllegalArgumentException("no such queue: " + name);
        }
        return queue;
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("queue manager is closed");
        }
    }

    private void requireLeader(String operation) {
        if (!role.isLeader()) {
            throw new NotLeaderException(operation, leaderId);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Replication
    // ----------------------------------------------------------------------------------------

    /** What this queue manager is, and under whose authority. */
    public record ReplicationState(ReplicationRole role, long epoch, String leaderId,
                                   long nextSequence, Membership membership) {

        /** The state of a broker whose membership nobody asked about. */
        public ReplicationState(ReplicationRole role, long epoch, String leaderId,
                long nextSequence) {
            this(role, epoch, leaderId, nextSequence, Membership.NONE);
        }
    }

    public ReplicationState replicationState() {
        synchronized (lock) {
            return new ReplicationState(role, epoch, leaderId, log.nextSequence(), membership);
        }
    }

    /** Who is in the cluster, as this broker last heard. */
    public Membership membership() {
        synchronized (lock) {
            return membership;
        }
    }

    /**
     * Adopts a membership this broker was configured with, having found none in its log.
     *
     * <p>The bootstrap, and the only way a membership is ever set other than by a record. A cluster
     * has to start somewhere: the first brokers read each other's addresses out of a configuration
     * file, because there is no log to read them from and no leader to ask. From the first
     * membership record onwards the file is ignored, which is what makes the record authoritative --
     * an operator who edits the file afterwards changes nothing, and that is the point of the
     * milestone rather than a limitation of it.
     *
     * @return true if it was adopted, false if the log already said who is in the cluster
     */
    public boolean bootstrapMembership(Membership configured) throws IOException {
        Objects.requireNonNull(configured, "configured");
        synchronized (lock) {
            requireOpen();
            if (!membership.isEmpty() || configured.isEmpty()) {
                return false;
            }
            membership = configured;
            consensus.recordMembership(membership);
            return true;
        }
    }

    /**
     * Writes a new membership to the log, putting it in force here as it lands.
     *
     * <p>Leader-only, and deliberately nothing more than one record: the <em>sequencing</em> of a
     * change -- joint configuration first, then the destination, each waiting for the one before to
     * be committed -- belongs to the broker that can see the replicas, not to the queue manager. What
     * belongs here is that the record is written, forced, and in force in that order, and that it is
     * ordered against the writes around it by the same sequence numbers as everything else.
     *
     * @return the sequence the record took, which is what a caller waits to see replicated
     */
    public long changeMembership(Membership next) throws IOException {
        Objects.requireNonNull(next, "next");
        synchronized (lock) {
            requireOpen();
            requireLeader("change the cluster's membership");
            long sequence = log.append(new LogRecord.MembershipChange(next));
            log.sync();
            membership = next;
            consensus.recordMembership(membership);
            return sequence;
        }
    }

    public ReplicationRole role() {
        synchronized (lock) {
            return role;
        }
    }

    public long epoch() {
        synchronized (lock) {
            return epoch;
        }
    }

    /**
     * The sequence the next log record will take; a replica's position is expressed against this.
     *
     * <p>A write is replicated once every replica has reached at least this value, read after the
     * write. Reading it after rather than capturing it during the write is deliberately
     * conservative: another write may have landed in between, so waiting for this sequence waits for
     * slightly more than was asked, which is always safe. Waiting for less never is.
     */
    public long nextSequence() {
        synchronized (lock) {
            return log.nextSequence();
        }
    }

    /**
     * Registers a listener told the new end of the log after every append.
     *
     * <p>So that a replica parked on a fetch wakes the moment there is something to send it, rather
     * than when its wait runs out. Registered on the log rather than on this class because the log is
     * the one place every append passes through, replicated appends included.
     *
     * <p>The listener runs on the appending thread while the queue manager's lock is held, so it must
     * do nothing but hand the number off — anything that blocks here blocks every writer.
     */
    public void onLogAppend(java.util.function.LongConsumer listener) {
        synchronized (lock) {
            log.onAppend(listener);
        }
    }

    /**
     * Registers a listener told when a write to the log has failed.
     *
     * <p>From then on this broker can accept nothing, acknowledge nothing and settle nothing until
     * it is restarted: the log refuses every write rather than put one where recovery would not
     * find it. The listener may be called holding any lock here, so it must do no more than hand
     * the news to another thread. Told at once if it has already happened.
     */
    public void onLogFailure(java.util.function.Consumer<IOException> listener) {
        log.onFailure(listener);
    }

    /** Whether a write to the log has failed, so that this broker can do nothing until restarted. */
    public boolean logHasFailed() {
        return log.hasFailed();
    }

    /** The log beneath this. Visible for tests. */
    WriteAheadLog log() {
        return log;
    }

    /**
     * The epoch the record at {@code sequence} was written in.
     *
     * <p>{@code 0} means this broker cannot say: the position is before its log begins, or the
     * records that said were pruned away and no floor was written. Zero is never a real epoch, so a
     * caller can tell "written in epoch zero" apart from "unknown", and the agreement check treats
     * unknown as disagreement rather than guessing.
     */
    public long epochAt(long sequence) {
        synchronized (lock) {
            if (sequence < 0) {
                return 0;
            }
            var boundary = epochStarts.floorEntry(sequence);
            return boundary == null ? 0 : boundary.getValue();
        }
    }

    /** Who led the epoch the record at {@code sequence} was written in, or empty if unknown. */
    private String leaderAt(long sequence) {
        Long start = sequence < 0 ? null : epochStarts.floorKey(sequence);
        return start == null ? "" : epochLeaders.getOrDefault(start, "");
    }

    private void noteEpochStart(long sequence, long epoch, String leaderId) {
        epochStarts.put(sequence, epoch);
        if (leaderId == null || leaderId.isBlank()) {
            epochLeaders.remove(sequence);
        } else {
            epochLeaders.put(sequence, leaderId);
        }
    }

    /** Who led the epoch of the last record in this log, or empty if this broker cannot say. */
    public String lastLeader() {
        synchronized (lock) {
            return leaderAt(log.nextSequence() - 1);
        }
    }

    /** Whether this broker leads, and leads that epoch and not a later one. */
    public boolean leadsEpoch(long epoch) {
        synchronized (lock) {
            return role.isLeader() && this.epoch == epoch;
        }
    }

    /** The epoch of the last record in this log, which is what a vote is judged against. */
    public long lastEpoch() {
        synchronized (lock) {
            return epochAt(log.nextSequence() - 1);
        }
    }

    /**
     * Where this broker's log ends and what epoch it ends in: its position, as a candidate states it.
     *
     * @param nextSequence one past the last record
     * @param lastEpoch    the epoch that last record was written in
     */
    public record LogPosition(long nextSequence, long lastEpoch) {

        /**
         * Whether a log ending here is at least as up to date as one ending at {@code other}.
         *
         * <p>Raft's rule, and the whole reason an election cannot lose a committed record: a later
         * epoch wins outright, and at the same epoch the longer log wins. A candidate that cannot
         * say this of every voter in its majority is a candidate that would have taken over missing
         * something a client was told was safe.
         */
        public boolean isAtLeastAsUpToDateAs(LogPosition other) {
            if (lastEpoch != other.lastEpoch) {
                return lastEpoch > other.lastEpoch;
            }
            return nextSequence >= other.nextSequence;
        }
    }

    public LogPosition logPosition() {
        synchronized (lock) {
            return new LogPosition(log.nextSequence(), epochAt(log.nextSequence() - 1));
        }
    }

    /**
     * Whether a replica resuming at {@code fromSequence} agrees with this log about what came before.
     *
     * <p>The check a leader makes before shipping anything, and the reason replication is safe once
     * more than one broker can win a leadership. The replica states the epoch of its last record;
     * if this log has a different epoch at that position, the two logs have diverged there and
     * everything the replica holds from that point on belongs to a leadership that was superseded.
     *
     * <p>Agreement gives back {@code fromSequence} itself. Disagreement says how much has to go, and
     * no more than that: what the two logs share may have been acknowledged on the strength of both,
     * and until the replica has fetched it again this broker would be the only one holding it. Which
     * end of the disagreement can be known here depends on whose epoch is the later:
     *
     * <ul>
     *   <li>This broker's. The replica has none of the epoch in force here, and what it holds from
     *       the start of that epoch onwards is wrong, so it goes back to there.
     *   <li>The replica's. This broker has none of <em>its</em> epoch, and everything the replica
     *       holds of it is wrong. Where that began only the replica knows, so it is told to discard
     *       the epoch and works out the rest. One that cannot be told goes back to the start of the
     *       epoch in force here, which is safe and may be much further.
     *   <li>Neither, but two brokers led an epoch of that number. Both of the above.
     * </ul>
     *
     * <p>Either way the replica jumps to a point the two logs could agree at rather than walking back
     * one record at a time, and asks again from there.
     *
     * @param claimedLeader        who the replica says led that epoch, or empty if it does not say
     * @param canDiscardAnEpoch    whether the replica understands being told to
     */
    public Agreement reconcile(long fromSequence, long claimedEpoch, String claimedLeader,
                               boolean canDiscardAnEpoch) {
        synchronized (lock) {
            if (fromSequence > log.nextSequence()) {
                // It holds more than this log does. A leader has everything written in its epoch, so
                // the rest was written by nobody who still counts, whatever epoch it says.
                return new Agreement(log.nextSequence(), false);
            }
            long here = epochAt(fromSequence - 1);
            long resumeFrom = resumeFrom(fromSequence, claimedEpoch, here);
            if (resumeFrom < 0 || fromSequence == 0) {
                return new Agreement(resumeFrom, false);
            }
            if (resumeFrom == fromSequence) {
                String ledHere = leaderAt(fromSequence - 1);
                if (here == 0 || claimedLeader.isEmpty() || ledHere.isEmpty()
                        || ledHere.equals(claimedLeader)) {
                    return new Agreement(fromSequence, false);
                }
                return new Agreement(epochStarts.floorKey(fromSequence - 1), true);
            }
            if (claimedEpoch > here && canDiscardAnEpoch) {
                return new Agreement(fromSequence - 1, true);
            }
            return new Agreement(resumeFrom, false);
        }
    }

    /**
     * What a replica has to do before it can be sent anything.
     *
     * @param resumeFrom   where to resume from: what was asked for if the logs agree, less if they do
     *                     not, and -1 if this broker cannot say
     * @param discardEpoch whether everything the replica holds of its last epoch goes too
     */
    public record Agreement(long resumeFrom, boolean discardEpoch) {
    }

    private long resumeFrom(long fromSequence, long claimedEpoch, long here) {
        synchronized (lock) {
            if (fromSequence == 0) {
                // Nothing precedes the first record, so there is nothing to disagree about.
                return 0;
            }
            if (here == claimedEpoch && here != 0) {
                return fromSequence;
            }
            if (here == 0) {
                if (claimedEpoch == 0 && fromSequence > 0
                        && fromSequence == consensus.epochFloorSequence()) {
                    // Both logs begin at this very position, and neither holds anything below it, so
                    // there is nothing to agree or disagree about -- the same argument that makes
                    // sequence zero unconditionally agreed, applied to a log that legitimately starts
                    // higher. Without this a reseeded replica is reseeded for ever: it asks from the
                    // leader's base, the leader finds it cannot date the record before the base --
                    // because the records that said are the ones it pruned -- and sends it back to
                    // the base it is already at.
                    //
                    // The claim of zero is what makes it safe, and it is the replica saying "I hold
                    // nothing below the position I am asking from". A replica that does hold records
                    // there can date them and names a real epoch, so it fails this test and is
                    // reseeded, which is right: a prefix neither side can check is a prefix that must
                    // be discarded rather than assumed. The one log that could claim zero while
                    // holding records below is one pruned without a floor being written, which this
                    // code cannot produce -- the floor and the deletion are the same operation.
                    return fromSequence;
                }
                // This broker cannot say what epoch that position holds. Refused rather than
                // guessed; the caller sends the replica back to this log's base to start again.
                return -1;
            }
            // Back to the start of the epoch in force at the disputed position. Everything in that
            // epoch is in doubt together: the replica's claim names a different epoch, so one of the
            // two leaderships wrote records the other never had, and the earliest they could agree
            // again is where that epoch began.
            Long boundary = epochStarts.floorKey(fromSequence - 1);
            return boundary == null ? -1 : boundary;
        }
    }

    /**
     * Notes which broker this one is being served by, so a refused client can be redirected.
     *
     * <p>A hint, not a decision, and deliberately not made durable: it is only ever used to put a
     * name into a {@code NOT_LEADER} refusal. The authoritative record of who holds an epoch is the
     * {@code EpochBegin} record in the log, and this exists because a follower that has just joined
     * an epoch may be answering clients before it has applied that record — in which case it knows
     * perfectly well who is serving it and should say so.
     */
    public void observeLeader(String leaderId) {
        synchronized (lock) {
            if (!role.isLeader() && leaderId != null && !leaderId.isBlank()) {
                this.leaderId = leaderId;
            }
        }
    }

    /**
     * Records a vote, durably, before it is given.
     *
     * @throws IllegalArgumentException if the epoch has already been left behind
     */
    public void recordVote(long epoch, String candidate) throws IOException {
        synchronized (lock) {
            requireOpen();
            consensus.recordVote(epoch, candidate);
            if (epoch > this.epoch) {
                this.epoch = epoch;
            }
        }
    }

    /** Who this broker has voted for in {@link #epoch()}, or empty if nobody. */
    public String votedFor() {
        synchronized (lock) {
            return consensus.epoch() == epoch ? consensus.votedFor() : ConsensusState.NOBODY;
        }
    }

    /**
     * Moves to a later epoch without taking authority in it, forgetting any earlier vote.
     *
     * <p>What a broker does on hearing of an epoch beyond its own, whoever it hears it from. Durable
     * before anything is done about it, because the point of moving is to stop acting in the epoch
     * that has been superseded.
     */
    public void observeEpoch(long epoch, String leaderId) throws IOException {
        synchronized (lock) {
            requireOpen();
            if (epoch <= this.epoch) {
                return;
            }
            consensus.advanceEpoch(epoch);
            this.epoch = epoch;
            if (leaderId != null && !leaderId.isBlank()) {
                this.leaderId = leaderId;
            }
        }
    }

    /**
     * The oldest sequence this broker still holds, below which its log has been pruned.
     *
     * <p>A replica asking for a record below this cannot be served: the records are gone, and
     * answering with what is there would number them wrongly. Such a replica has to be reseeded from
     * a copy of the leader's data directory.
     */
    public long oldestSequence() throws IOException {
        synchronized (lock) {
            requireOpen();
            return log.oldestSequence();
        }
    }

    /**
     * Records the start of this broker's leadership in its own log.
     *
     * <p>Called by a server that has replication configured, and only then: a standalone broker has
     * no authority to establish and writing an epoch record on every start would add a record to
     * every log for nobody's benefit.
     *
     * @return the epoch now in force
     */
    public long beginEpoch(String leaderId) throws IOException {
        synchronized (lock) {
            requireOpen();
            requireLeader("begin an epoch");
            this.epoch = Math.max(epoch, 0) + 1;
            this.leaderId = leaderId;
            // Durable before the record that claims it. A leader that wrote EpochBegin and then
            // forgot the epoch in a crash would come back willing to vote in it.
            consensus.recordVote(this.epoch, leaderId);
            noteEpochStart(log.append(new LogRecord.EpochBegin(epoch, leaderId)), epoch, leaderId);
            log.sync();
            LOG.log(Level.INFO, () -> "epoch " + epoch + " begins, led by " + leaderId);
            return epoch;
        }
    }

    /**
     * Reads encoded records for shipping to a replica.
     *
     * <p>Returns fewer than asked for when the log has no more, which is how a caught-up replica
     * finds out it is caught up.
     */
    public List<byte[]> readReplicationRecords(long fromSequence, int maxRecords, int maxBytes)
            throws IOException {
        synchronized (lock) {
            requireOpen();
        }
        // Outside the lock, because this is the disk: a replica that is catching up asks for sixteen
        // megabytes at a time without a pause, and every producer and consumer needs the lock.
        return log.readEncodedFrom(fromSequence, maxRecords, maxBytes);
    }

    /**
     * Gives up leadership and becomes a replica of {@code leaderId}.
     *
     * <p>A leader does this when it learns a higher epoch exists — it was partitioned away and
     * somebody else was promoted. Stepping down is not optional at that point: the records it holds
     * beyond the new leader's log exist nowhere else, and continuing to write would make a second
     * history rather than a copy of the one that now counts.
     *
     * <p>Open transactions are rolled back first, so the messages they were holding are released
     * rather than left invisible. Their rollback records are written to a log that is about to be
     * the follower's, which is why {@link #repairDivergence} is what runs next. Prepared ones stay,
     * because stepping down is not an outcome either -- whoever leads next inherits the doubt.
     *
     * <p>What it has in memory and not in its log stays too, until there is another leader's record to
     * apply. A broker that stands down for want of a majority may well be the next to lead.
     */
    public void demote(String leaderId) throws IOException {
        synchronized (lock) {
            requireOpen();
            if (!role.isLeader()) {
                return;
            }
            rollbackOpenTransactions();
            role = ReplicationRole.FOLLOWER;
            rebuildFirst = true;
            this.leaderId = leaderId;
            LOG.log(Level.WARNING, () -> "stepped down from epoch " + epoch
                    + (leaderId == null || leaderId.isBlank()
                            ? "; no leader is known yet"
                            : "; following " + leaderId));
            tellListeners(ActivityListener::onSteppedDown, "having stepped down");
        }
    }

    /**
     * Applies a batch of a leader's records, in order, and makes them durable.
     *
     * <p>Appended and forced <em>before</em> being applied in memory, which is the same ordering
     * every other write in this class obeys and matters for the same reason: the position this
     * replica reports back is a promise about disk, and the leader may be counting that promise
     * towards a client's acknowledgement.
     *
     * @param epoch        the epoch the sending leader claims
     * @param fromSequence the sequence of the first record, which must be this log's next
     * @param records      the encoded records, exactly as the leader wrote them
     * @return the sequence this replica now wants next
     * @throws StaleEpochException    if the sender's epoch has been superseded
     * @throws IllegalArgumentException if the batch does not begin where this log ends
     * @throws UnsupportedLogFormatException if a record in the batch is one this build cannot read,
     *                                       which is what a leader on a newer release sends;
     *                                       nothing from the batch has been written
     */
    public long applyReplicated(long epoch, long fromSequence, List<byte[]> records)
            throws IOException {
        synchronized (lock) {
            awaitWhatItWroteAsLeader();
            if (role.isLeader()) {
                throw new IllegalStateException(
                        "this broker is the leader of epoch " + this.epoch
                                + " and will not apply another leader's records");
            }
            if (epoch < this.epoch) {
                throw new StaleEpochException(epoch, this.epoch);
            }
            if (epoch > this.epoch) {
                // A new leader has taken over. Adopting its epoch here rather than waiting for the
                // EpochBegin record means a replica is fenced against the previous leader from the
                // first batch of the new one, not from the first record it happens to apply.
                //
                // Made durable first: this broker has just acknowledged a later epoch, and if it
                // forgot that in a crash it would be free to vote again in an epoch whose leader it
                // has already accepted.
                consensus.advanceEpoch(epoch);
                this.epoch = epoch;
            }
            long expected = log.nextSequence();
            if (fromSequence != expected) {
                throw new IllegalArgumentException(
                        "replication batch starts at " + fromSequence + " but this log ends at "
                                + expected + "; a replica must be sent records from where it is");
            }
            if (records.isEmpty()) {
                return expected;
            }
            if (rebuildFirst) {
                long replayed = rebuildFromLog();
                LOG.log(Level.INFO, () -> "rebuilt from " + replayed + " record(s) of this log, to "
                        + "follow with nothing that is not in it");
            }

            // Decoded first, so a batch with an unreadable record in it is refused before any of it
            // is written. A half-applied batch would leave this replica's log ending mid-transaction
            // with no way to say so.
            List<LogRecord> decoded = new ArrayList<>(records.size());
            for (byte[] encoded : records) {
                try {
                    decoded.add(RecordCodec.decode(encoded, 0, encoded.length));
                } catch (CorruptLogException e) {
                    // These bytes are the leader's own, read back off its disk under a checksum, so
                    // a record this broker cannot read is far more likely to be one it has never
                    // heard of than one that was damaged: the leader is running a newer release.
                    // That happens in the middle of a rolling upgrade, to whichever broker has not
                    // been upgraded yet, and it needs telling what to do rather than that something
                    // is corrupt.
                    throw new UnsupportedLogFormatException("the leader sent a record this broker"
                            + " cannot read (" + e.getMessage() + "). A leader on a newer release"
                            + " writes records an older one does not know; if that is what"
                            + " happened, upgrade this broker to the leader's release and it will"
                            + " catch up. Nothing from this batch was written.", e);
                }
            }
            // Where each record landed in *this* log, learned as it is written. A replica's messages
            // live in its own segments at its own offsets; the leader's are no use to it.
            List<WriteAheadLog.Location> written = new ArrayList<>(records.size());
            for (byte[] encoded : records) {
                written.add(log.appendEncodedLocating(encoded));
            }
            log.sync();
            for (int i = 0; i < decoded.size(); i++) {
                applyLogRecord(written.get(i), decoded.get(i));
            }
            // After the batch, not inside it: applyLogRecord cannot fail and writing a file can, and
            // a batch carrying two membership records should mirror the one that won rather than
            // both in turn. The record is already durable, so the mirror lagging it by a moment
            // costs nothing -- replay reads the log, which is ahead.
            consensus.recordMembership(membership);
            nextMessageId = Math.max(nextMessageId, counters[2] + 1);
            transactions.resumeAfter(highestTxnId);
            return log.nextSequence();
        }
    }

    /**
     * Takes over as leader, in a new epoch.
     *
     * <p>Transactions the old leader opened and never resolved are dropped, which is the same answer
     * recovery gives: no commit record means no client was ever told it committed. Messages that were
     * in flight on the old leader come back as ready, because a lease is consumer state and was never
     * logged — so they are redelivered, which is what at-least-once promises.
     *
     * @return the epoch this broker now leads
     */
    public long promote(String leaderId) throws IOException {
        return promote(leaderId, 0);
    }

    /**
     * Takes over as leader, in an epoch later than one this broker has heard is in use.
     *
     * @param taken an epoch somebody else is known to be in, which must not be taken a second time
     */
    public long promote(String leaderId, long taken) throws IOException {
        return promote(leaderId, taken, cluster -> { });
    }

    /**
     * The same, for a caller with something to get ready before anybody can find this broker leading.
     *
     * @param beforeLeading told the membership this broker is about to lead, when it is certain that
     *                      it will. Runs holding this class's lock, so that no write can be accepted
     *                      and no membership record applied between it and the leadership. It must not
     *                      wait for anything
     */
    public long promote(String leaderId, long taken, Consumer<Membership> beforeLeading)
            throws IOException {
        synchronized (lock) {
            requireOpen();
            if (role.isLeader()) {
                throw new IllegalStateException("this broker already leads epoch " + epoch);
            }
            int abandoned = settleBufferedTransactions();
            nextMessageId = Math.max(nextMessageId, counters[2] + 1);
            beforeLeading.accept(membership);
            role = ReplicationRole.LEADER;
            this.epoch = Math.max(epoch, taken) + 1;
            this.leaderId = leaderId;
            // A promotion is this broker voting for itself in the new epoch, recorded as such so it
            // cannot also vote for somebody else in that epoch after a restart.
            consensus.recordVote(this.epoch, leaderId);
            noteEpochStart(log.append(new LogRecord.EpochBegin(epoch, leaderId)), epoch, leaderId);
            log.sync();
            LOG.log(Level.WARNING, () -> "promoted to leader of epoch " + epoch + " as " + leaderId
                    + "; dropped " + abandoned + " transaction(s) the previous leader left open");
            return epoch;
        }
    }

    /**
     * Takes leadership of an epoch this broker has already won an election for.
     *
     * <p>The difference from {@link #promote} is where the epoch comes from. A promotion is an
     * operator's decision and invents the next epoch; this is the end of an election, and the epoch
     * was fixed when the votes were cast. Inventing another one here would mean taking authority in
     * an epoch nobody voted in.
     *
     * @return the epoch this broker now leads
     */
    public long assumeLeadership(long epoch, String leaderId) throws IOException {
        return assumeLeadership(epoch, leaderId, cluster -> { });
    }

    /**
     * The same, for a caller with something to get ready before anybody can find this broker leading.
     *
     * @param beforeLeading as for {@link #promote(String, long, Consumer)}
     */
    public long assumeLeadership(long epoch, String leaderId, Consumer<Membership> beforeLeading)
            throws IOException {
        synchronized (lock) {
            requireOpen();
            if (epoch < this.epoch) {
                throw new StaleEpochException(epoch, this.epoch);
            }
            if (role.isLeader() && epoch == this.epoch) {
                return this.epoch;
            }
            int abandoned = settleBufferedTransactions();
            // After it, not only after each batch. A message in a prepared transaction is counted
            // when the transaction is put back in doubt, which is here, and giving its id to another
            // would leave two messages with one body between them and a commit that cannot apply.
            nextMessageId = Math.max(nextMessageId, counters[2] + 1);
            beforeLeading.accept(membership);
            role = ReplicationRole.LEADER;
            this.epoch = epoch;
            this.leaderId = leaderId;
            // Durable before the record that claims it, and recorded as a vote because that is what
            // it is: this broker holding the epoch it voted for itself in.
            consensus.recordVote(epoch, leaderId);
            noteEpochStart(log.append(new LogRecord.EpochBegin(epoch, leaderId)), epoch, leaderId);
            log.sync();
            LOG.log(Level.WARNING, () -> "took leadership of epoch " + epoch + " as " + leaderId
                    + "; dropped " + abandoned + " transaction(s) the previous leader left open");
            return epoch;
        }
    }

    /**
     * Discards this replica's records from {@code sequence} onwards and rebuilds from what is left.
     *
     * <p>For a replica whose log holds records its leader does not: it followed a leader that was
     * superseded before those records reached anybody else, or it was promoted from behind and then
     * demoted. Either way those records exist nowhere else, and keeping them would mean two logs
     * that both claim to be the record of what happened.
     *
     * <p>In-memory state is rebuilt by replaying the truncated log from the beginning rather than by
     * undoing the applied records. There is no correct way to un-apply a record — an acknowledgement
     * does not remember what it removed — and a replica is serving nobody, so the cost of a full
     * replay is cost nobody is waiting on.
     *
     * @param epoch the epoch the leader asking for this leads
     * @return how many records were discarded
     * @throws StaleEpochException if this broker has moved past that epoch, in which case the records
     *                             may be ones its successor acknowledged
     */
    public long repairDivergence(long epoch, long sequence) throws IOException {
        return repairDivergence(epoch, sequence, false);
    }

    /**
     * Discards from {@code sequence} onwards, and everything of this log's last epoch.
     *
     * @param discardEpoch the leader has no part of the epoch this log ends in; see
     *                     {@link #reconcile}
     */
    public long repairDivergence(long epoch, long sequence, boolean discardEpoch)
            throws IOException {
        synchronized (lock) {
            long from = discardEpoch ? Math.min(sequence, startOfLastEpoch()) : sequence;
            return discardFrom(epoch, from);
        }
    }

    /**
     * Where the epoch this log ends in began, as far back as the log goes.
     *
     * <p>Not simply the last boundary. Pruning says again which epoch it is in the segment it is
     * about to keep, so one leadership can have several.
     */
    private long startOfLastEpoch() {
        var start = epochStarts.floorEntry(log.nextSequence() - 1);
        if (start == null) {
            return 0;
        }
        while (true) {
            var before = epochStarts.lowerEntry(start.getKey());
            if (before == null || !before.getValue().equals(start.getValue())) {
                return start.getKey();
            }
            start = before;
        }
    }

    private long discardFrom(long epoch, long sequence) throws IOException {
        synchronized (lock) {
            awaitWhatItWroteAsLeader();
            if (role.isLeader()) {
                throw new IllegalStateException(
                        "a leader does not truncate its own log; demote it first");
            }
            if (epoch < this.epoch) {
                throw new StaleEpochException(epoch, this.epoch);
            }
            long removed = log.truncateFrom(sequence);
            if (removed == 0) {
                return 0;
            }

            // The discarded records included whatever epochs began among them.
            epochStarts.tailMap(sequence, true).clear();
            epochLeaders.tailMap(sequence, true).clear();
            // A branch whose prepare record was among the discarded ones is gone after this, which is
            // correct: those records existed on no other replica, so nobody was ever told that branch
            // was prepared.
            long replayed = rebuildFromLog();
            LOG.log(Level.WARNING, () -> "repaired divergence: discarded " + removed
                    + " record(s) and rebuilt from the remaining " + replayed);
            return removed;
        }
    }

    /**
     * Throws this broker's log away and renumbers it to start where a leader's log now starts.
     *
     * <p>What an operator used to do by hand: stop the broker, empty its data directory, copy the
     * leader's, start it again. The README said so in three places. This is that, done by the broker
     * itself and without stopping it, and it is the answer to every case where a replica cannot be
     * served records at all:
     *
     * <ul>
     *   <li>its position is below the leader's oldest record, because the leader pruned past it
     *       while it was down;</li>
     *   <li>it and the leader disagree about the log at a position neither can date, because the
     *       records that said were pruned.</li>
     * </ul>
     *
     * <p>Both mean the same thing: what this broker holds is not a prefix of the leader's log, and
     * no number of records the leader is still able to send would make it one.
     *
     * <h2>Why a snapshot is not needed to do this</h2>
     *
     * <p>Because {@link #pruneLog()} already builds one. Before it deletes anything it rolls a fresh
     * segment and re-states, into that segment, the epoch, the membership and every persistent
     * queue's definition — so the leader's surviving log is self-contained: a header that describes
     * the world, followed by the records that have happened since. That is a snapshot and a tail,
     * written in the ordinary log format, and shipping it needs nothing the replication path does
     * not already do. A separate snapshot format would be a second encoding of the same state, a
     * second installer for it, and a second thing to get wrong -- while recovery, replication and
     * reseeding all go through {@link #applyLogRecord} exactly as they do today.
     *
     * <p>So this method does not install any state. It empties the broker and renumbers the log, and
     * the fetch that follows carries the state in as ordinary records.
     *
     * <h2>What makes it safe to discard</h2>
     *
     * <p>The vote restriction, the same argument as {@link #repairDivergence}: a broker cannot win a
     * leadership without holding every acknowledged record, so anything this broker holds that the
     * leader does not was never acknowledged to anybody. {@code epoch} is the leadership asking for
     * this and is checked against the one in force first -- a superseded leader must not be able to
     * talk a replica into wiping itself.
     *
     * <p>The membership is deliberately kept. It is not evidence from the log being discarded; it is
     * this broker's belief about who the cluster is, and dropping it would stop it voting in an
     * election that might be the very thing the cluster needs while it catches up. The leader
     * re-states the membership into its surviving log, so a reseed replaces that belief shortly
     * anyway.
     *
     * @param epoch        the epoch of the leadership instructing this
     * @param baseSequence the sequence the leader's log now begins at
     * @param baseEpoch    the epoch the record at {@code baseSequence} was written in, which becomes
     *                     this broker's epoch floor -- the thing standing in for the pruned records
     *                     that would otherwise say
     * @return how many records were discarded
     * @throws StaleEpochException if a superseded leadership asked for this
     */
    public long reseedFrom(long epoch, long baseSequence, long baseEpoch) throws IOException {
        synchronized (lock) {
            awaitWhatItWroteAsLeader();
            if (role.isLeader()) {
                throw new IllegalStateException(
                        "this broker is the leader of epoch " + this.epoch
                                + " and will not discard its own log; demote it first");
            }
            if (epoch < this.epoch) {
                throw new StaleEpochException(epoch, this.epoch);
            }
            if (baseEpoch <= 0 || baseEpoch > epoch) {
                // Zero is "the leader cannot say", and a base above the leadership asking would mean
                // records from a future it has not reached. Neither is a floor worth writing down,
                // and a wrong floor is worse than none: it is the answer the agreement check gives
                // for every position below the log, for ever.
                throw new IllegalArgumentException("cannot reseed from sequence " + baseSequence
                        + " in epoch " + baseEpoch + " on behalf of epoch " + epoch
                        + ": the epoch of the oldest record must be a real epoch no later than that");
            }
            if (epoch > this.epoch) {
                // Durable before anything is deleted, for the reason applyReplicated advances it
                // early: this broker is acting on a later leadership's say-so and must not be able
                // to forget that and vote again in an epoch it has already accepted.
                consensus.advanceEpoch(epoch);
                this.epoch = epoch;
            }

            // The floor before the deletion, like pruning's hook and for the same reason: a reseed
            // whose floor was never written costs a replica, and one that did not happen costs
            // nothing. If this throws -- a full disk, a read-only directory -- the log is still
            // whole and the broker tries again on the next fetch; the other order would wipe the log
            // and then lose the answer to where it now begins.
            //
            // Swapping these two lines is a mutation no test here catches, and the reason is worth
            // writing down rather than hiding. The crash window it opens turns out to be closed by
            // something else: pruning re-states an EpochBegin as the first record of the surviving
            // log, so a replica that crashed between the deletion and the floor comes back with an
            // empty log, claims to hold nothing below its base -- which reconcile agrees with
            // vacuously -- and gets the epoch back in the first record it is sent. What the order
            // protects against is the write *failing*, not the process dying, and nothing in these
            // tests makes a consensus write fail. Writing the floor first costs nothing, so it is
            // kept on the argument rather than on the evidence.
            consensus.recordEpochFloor(baseSequence, baseEpoch);

            long discarded = log.resetTo(baseSequence);

            epochStarts.clear();
            epochLeaders.clear();
            epochStarts.put(baseSequence, baseEpoch);
            forgetAll();
            rebuildFirst = false; // There is nothing in the log now, and nothing here.
            partlyRebuilt = false;

            LOG.log(Level.WARNING, () -> "reseeded from epoch " + epoch + ": discarded " + discarded
                    + " record(s) and renumbered this log to begin at " + baseSequence
                    + ", whose epoch is " + baseEpoch);
            return discarded;
        }
    }

    public Path dataDirectory() {
        return dataDirectory;
    }

    /**
     * Rolls back every open transaction and closes the log.
     *
     * <p>Open transactions are rolled back rather than left dangling so that the messages they were
     * holding become available again immediately, instead of waiting for their leases to lapse
     * after the next start.
     */
    @Override
    public void close() throws IOException {
        synchronized (lock) {
            if (closed) {
                return;
            }
            // Let the writes that are mid-force finish and apply. Closing the log out from under
            // them would fail puts whose records are already on the disk, so that recovery would
            // deliver messages this broker had told their producers it could not accept.
            awaitAppliedLog();
            try {
                if (!log.hasFailed()) {
                    // A log that takes no more writes cannot be told of a rollback, and does not
                    // have to be: recovery discards what never committed.
                    rollbackOpenTransactions();
                }
            } finally {
                // Whatever became of that. A log left open keeps its file from being moved, and
                // its threads from ending.
                closed = true;
                try {
                    log.close();
                } finally {
                    unlockDirectory();
                }
            }
        }
    }

    /**
     * Stops as a process kill would: no rollback of open transactions, no final force, nothing
     * written. Whatever is on disk is what a crash would have left there.
     *
     * <p>This is how recovery is tested. A clean {@link #close()} rolls open transactions back in
     * memory and forces the log, so reopening after one proves very little; reopening after this
     * proves the guarantee.
     *
     * <p>Unlike {@link #close()} this does <em>not</em> wait for writes that are part-way through
     * their force. It is imitating a process kill, and a process kill does not wait: a producer
     * inside one finds the log shut under it, which is exactly what it would find on a real crash.
     */
    public void stopAbruptly() throws IOException {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                log.closeAbruptly();
            } finally {
                unlockDirectory();
            }
        }
    }

    /**
     * Rolls back every transaction that is still open, leaving the prepared ones alone.
     *
     * <p>What a shutdown and a step-down both do. Neither is an outcome: an open transaction has
     * been promised nothing and its messages are better released now than left invisible until
     * their leases lapse, while a prepared one is waiting for a decision that this broker is not
     * entitled to make on its own.
     */
    private void rollbackOpenTransactions() throws IOException {
        for (long txnId : new ArrayList<>(openTransactionIds())) {
            // Nor one whose outcome is in the log already. Its own apply finishes it, and an answer
            // from here would contradict what the log says.
            if (transactions.find(txnId).map(t -> t.isPrepared() || t.isDecided()).orElse(false)) {
                continue;
            }
            rollback(txnId);
        }
    }

    private List<Long> openTransactionIds() {
        List<Long> ids = new ArrayList<>();
        for (long id = 1; id < transactions.nextIdForTesting(); id++) {
            if (transactions.find(id).isPresent()) {
                ids.add(id);
            }
        }
        return ids;
    }
}
