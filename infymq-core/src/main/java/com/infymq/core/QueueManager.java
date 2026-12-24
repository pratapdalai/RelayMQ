package com.infymq.core;

import com.infymq.core.queue.Message;
import com.infymq.core.queue.MessageQueue;
import com.infymq.core.queue.QueueConfig;
import com.infymq.core.txn.Transaction;
import com.infymq.core.txn.TransactionManager;
import com.infymq.core.wal.LogRecord;
import com.infymq.core.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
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
 * <p>Every public method synchronises on a single lock. That is deliberate for this milestone: the
 * durability argument above is much easier to make, and to test, against one serialised writer.
 * The lock is the first thing to break up when throughput work starts, and the log's design — one
 * writer, group-forceable — anticipates that.
 */
public final class QueueManager implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(QueueManager.class.getName());

    /** Options for a single put. */
    public record PutOptions(byte priority, Map<String, String> properties, Duration timeToLive, long txnId) {

        public PutOptions {
            properties = Map.copyOf(properties);
        }

        /** Default priority, no properties, no expiry, not transactional. */
        public static PutOptions defaults() {
            return new PutOptions(Message.DEFAULT_PRIORITY, Map.of(), Duration.ZERO, LogRecord.AUTOCOMMIT);
        }

        public PutOptions withPriority(int priority) {
            return new PutOptions((byte) priority, properties, timeToLive, txnId);
        }

        public PutOptions withProperties(Map<String, String> properties) {
            return new PutOptions(priority, properties, timeToLive, txnId);
        }

        public PutOptions withTimeToLive(Duration timeToLive) {
            return new PutOptions(priority, properties, timeToLive, txnId);
        }

        public PutOptions inTransaction(long txnId) {
            return new PutOptions(priority, properties, timeToLive, txnId);
        }
    }

    /** What recovery found and did. Worth logging at startup and asserting on in tests. */
    public record RecoveryReport(
            long recordsReplayed,
            int queuesRecovered,
            long messagesRecovered,
            int transactionsDiscarded,
            long danglingAcks,
            long highestMessageId) {
    }

    /** A point-in-time view of one queue, for monitoring. */
    public record QueueStats(
            String name,
            boolean persistent,
            int depth,
            int inFlight,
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
        for (ActivityListener listener : activityListeners) {
            try {
                listener.onQueueActivity(queue);
            } catch (RuntimeException e) {
                // A broken listener must not fail the put that triggered it: the message is already
                // durable and the caller is entitled to be told it succeeded.
                LOG.log(Level.WARNING, "a queue activity listener failed for " + queue, e);
            }
        }
    }

    private final Path dataDirectory;
    private final WriteAheadLog log;
    private final Clock clock;
    private final Map<String, MessageQueue> queues = new LinkedHashMap<>();
    private final TransactionManager transactions = new TransactionManager();
    private final Object lock = new Object();

    private long nextMessageId = 1;
    private RecoveryReport recoveryReport;
    private boolean closed;

    private QueueManager(Path dataDirectory, WriteAheadLog log, Clock clock) {
        this.dataDirectory = dataDirectory;
        this.log = log;
        this.clock = clock;
    }

    /**
     * Opens a queue manager over a data directory, recovering whatever is already there.
     *
     * <p>Returns only once recovery is complete, so a caller that gets a queue manager back is
     * holding one whose queues already reflect every committed change from before the last stop.
     */
    public static QueueManager open(Path dataDirectory, WriteAheadLog.Config walConfig, Clock clock)
            throws IOException {
        WriteAheadLog log = WriteAheadLog.open(dataDirectory.resolve("wal"), walConfig);
        QueueManager manager = new QueueManager(dataDirectory, log, clock);
        try {
            manager.recover();
        } catch (IOException | RuntimeException e) {
            log.close();
            throw e;
        }
        return manager;
    }

    /** Opens with the system clock and assured-delivery log settings. */
    public static QueueManager open(Path dataDirectory) throws IOException {
        return open(dataDirectory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    // ----------------------------------------------------------------------------------------
    // Recovery
    // ----------------------------------------------------------------------------------------

    private void recover() throws IOException {
        // Records belonging to a transaction are held here until its fate is known. Anything still
        // buffered when the log ends belonged to a transaction that was open when the broker
        // stopped, and is discarded: no commit record means the client was never told it committed.
        Map<Long, List<LogRecord>> uncommitted = new TreeMap<>();
        long[] counters = new long[3]; // messages applied, dangling acks, highest message id
        long[] highestTxnId = {0};

        long records = log.recover(record -> {
            if (record.txnId() > highestTxnId[0]) {
                highestTxnId[0] = record.txnId();
            }
            switch (record) {
                case LogRecord.QueueDefine define -> applyQueueDefine(define);
                case LogRecord.TxnCommit commit -> {
                    List<LogRecord> buffered = uncommitted.remove(commit.txnId());
                    if (buffered != null) {
                        for (LogRecord buffer : buffered) {
                            applyRecovered(buffer, counters);
                        }
                    }
                }
                case LogRecord.TxnRollback rollback -> uncommitted.remove(rollback.txnId());
                default -> {
                    if (record.txnId() == LogRecord.AUTOCOMMIT) {
                        applyRecovered(record, counters);
                    } else {
                        uncommitted.computeIfAbsent(record.txnId(), id -> new ArrayList<>()).add(record);
                    }
                }
            }
        });

        nextMessageId = counters[2] + 1;
        transactions.resumeAfter(highestTxnId[0]);
        recoveryReport = new RecoveryReport(records, queues.size(), counters[0],
                uncommitted.size(), counters[1], counters[2]);
    }

    private void applyQueueDefine(LogRecord.QueueDefine define) {
        QueueConfig config = new QueueConfig(
                define.queue(),
                true,
                define.maxRedelivery(),
                define.deadLetterQueue().isEmpty() ? null : define.deadLetterQueue(),
                Duration.ofMillis(define.visibilityTimeoutMillis()));
        queues.putIfAbsent(define.queue(), new MessageQueue(config));
    }

    private void applyRecovered(LogRecord record, long[] counters) {
        switch (record) {
            case LogRecord.Put put -> {
                MessageQueue queue = queues.get(put.queue());
                if (queue == null) {
                    // A put for a queue with no define record. Rather than drop the message, rebuild
                    // the queue with defaults: losing a queue's settings is recoverable, losing a
                    // message that was acknowledged as persistent is not.
                    queue = new MessageQueue(QueueConfig.persistent(put.queue()));
                    queues.put(put.queue(), queue);
                }
                queue.enqueue(toMessage(put));
                counters[0]++;
                if (put.messageId() > counters[2]) {
                    counters[2] = put.messageId();
                }
            }
            case LogRecord.Ack ack -> {
                MessageQueue queue = queues.get(ack.queue());
                if (queue == null || !queue.remove(ack.messageId())) {
                    counters[1]++;
                } else {
                    counters[0]--;
                }
                if (ack.messageId() > counters[2]) {
                    counters[2] = ack.messageId();
                }
            }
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
                        queue.requeue(new Message(m.id(), m.queue(), m.priority(), m.persistent(),
                                m.enqueueTime(), m.expiryTime(), redeliver.redeliveryCount(),
                                m.properties(), m.bodyNoCopy()));
                    }
                }
            }
            default -> throw new IllegalStateException(
                    "record type cannot appear here during recovery: " + record);
        }
    }

    private static Message toMessage(LogRecord.Put put) {
        return new Message(put.messageId(), put.queue(), put.priority(), true, put.enqueueTime(),
                put.expiryTime(), put.redeliveryCount(), put.properties(), put.body());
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
            if (queues.containsKey(config.name())) {
                throw new IllegalStateException("queue " + config.name() + " already exists");
            }
            createQueue(config);
        }
    }

    private MessageQueue createQueue(QueueConfig config) throws IOException {
        if (config.persistent()) {
            log.append(new LogRecord.QueueDefine(
                    config.name(),
                    config.maxRedelivery(),
                    config.hasDeadLetterQueue() ? config.deadLetterQueue() : "",
                    config.visibilityTimeoutMillis()));
            log.sync();
        }
        MessageQueue queue = new MessageQueue(config);
        queues.put(config.name(), queue);
        return queue;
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
                    queue.depth(), queue.inFlightCount(),
                    queue.totalEnqueued(), queue.totalAcknowledged()));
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
        synchronized (lock) {
            requireOpen();
            MessageQueue queue = requireQueue(queueName);
            long now = clock.millis();
            long expiry = options.timeToLive().isZero() || options.timeToLive().isNegative()
                    ? Message.NEVER_EXPIRES
                    : now + options.timeToLive().toMillis();

            Message message = new Message(nextMessageId++, queueName, options.priority(),
                    queue.config().persistent(), now, expiry, 0, options.properties(), body);

            if (options.txnId() == LogRecord.AUTOCOMMIT) {
                if (queue.config().persistent()) {
                    log.append(toPutRecord(LogRecord.AUTOCOMMIT, message));
                    log.sync();
                }
                queue.enqueue(message);
                fireActivity(queueName);
            } else {
                Transaction transaction = transactions.require(options.txnId());
                if (queue.config().persistent()) {
                    log.append(toPutRecord(transaction.id(), message));
                    transaction.markLogged();
                }
                transaction.addPut(message);
            }
            return message.id();
        }
    }

    private static LogRecord.Put toPutRecord(long txnId, Message message) {
        return new LogRecord.Put(txnId, message.id(), message.queue(), message.priority(),
                message.enqueueTime(), message.expiryTime(), message.redeliveryCount(),
                message.properties(), message.bodyNoCopy());
    }

    // ----------------------------------------------------------------------------------------
    // Consuming
    // ----------------------------------------------------------------------------------------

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
        synchronized (lock) {
            requireOpen();
            MessageQueue queue = requireQueue(queueName);
            long now = clock.millis();
            discardExpired(queue, now);
            reclaimLapsedLeases(queue, now);
            return queue.poll(now, queue.config().visibilityTimeoutMillis());
        }
    }

    /**
     * Confirms a message is handled, so the broker may forget it.
     *
     * <p>Outside a transaction this returns once the acknowledgement is durable. Inside one, the
     * message stays in flight until {@link #commit}, and a {@link #rollback} returns it for
     * redelivery.
     *
     * @return false if the lease had already lapsed and the message was given to another consumer,
     *         in which case this acknowledgement had no effect
     */
    public boolean acknowledge(String queueName, long messageId) throws IOException {
        return acknowledge(queueName, messageId, LogRecord.AUTOCOMMIT);
    }

    /** Acknowledges within a transaction; see {@link #acknowledge(String, long)}. */
    public boolean acknowledge(String queueName, long messageId, long txnId) throws IOException {
        synchronized (lock) {
            requireOpen();
            MessageQueue queue = requireQueue(queueName);

            if (txnId == LogRecord.AUTOCOMMIT) {
                if (!queue.isInFlight(messageId)) {
                    return false;
                }
                // Logged and forced before the message leaves memory. The reverse order would let a
                // crash in between lose the acknowledgement of a message already dropped in memory.
                if (queue.config().persistent()) {
                    log.append(new LogRecord.Ack(LogRecord.AUTOCOMMIT, queueName, messageId));
                    log.sync();
                }
                queue.acknowledge(messageId);
                return true;
            }

            Transaction transaction = transactions.require(txnId);
            if (!queue.contains(messageId)) {
                return false;
            }
            if (queue.config().persistent()) {
                log.append(new LogRecord.Ack(transaction.id(), queueName, messageId));
                transaction.markLogged();
            }
            transaction.addAck(queueName, messageId);
            return true;
        }
    }

    /**
     * Gives a message back unhandled. It is redelivered, or dead-lettered once it has failed more
     * than the queue tolerates.
     *
     * @return false if the lease had already lapsed
     */
    public boolean negativeAcknowledge(String queueName, long messageId) throws IOException {
        synchronized (lock) {
            requireOpen();
            MessageQueue queue = requireQueue(queueName);
            if (queue.peekInFlight(messageId).isEmpty()) {
                return false;
            }
            returnForRedelivery(queue, messageId);
            return true;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Transactions
    // ----------------------------------------------------------------------------------------

    /** Begins a transaction and returns its id. */
    public long beginTransaction() {
        synchronized (lock) {
            requireOpen();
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
        synchronized (lock) {
            requireOpen();
            Transaction transaction = transactions.require(txnId);

            if (transaction.hasLoggedWork()) {
                log.append(new LogRecord.TxnCommit(txnId));
                log.sync();
            }

            for (Message message : transaction.pendingPuts()) {
                queues.get(message.queue()).enqueue(message);
            }
            for (Message message : transaction.pendingPuts()) {
                fireActivity(message.queue());
            }
            for (Transaction.PendingAck ack : transaction.pendingAcks()) {
                queues.get(ack.queue()).acknowledge(ack.messageId());
            }

            transaction.markCommitted();
            transactions.release(txnId);
        }
    }

    /**
     * Abandons a transaction. Its puts are discarded and the messages it acknowledged go back for
     * redelivery, with their backout counts advanced.
     */
    public void rollback(long txnId) throws IOException {
        synchronized (lock) {
            requireOpen();
            Transaction transaction = transactions.require(txnId);

            if (transaction.hasLoggedWork()) {
                log.append(new LogRecord.TxnRollback(txnId));
                log.sync();
            }

            for (Transaction.PendingAck ack : transaction.pendingAcks()) {
                MessageQueue queue = queues.get(ack.queue());
                if (queue.isInFlight(ack.messageId())) {
                    returnForRedelivery(queue, ack.messageId());
                }
            }

            transaction.markRolledBack();
            transactions.release(txnId);
        }
    }

    public int openTransactionCount() {
        synchronized (lock) {
            return transactions.openCount();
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
            long now = clock.millis();
            int reclaimed = 0;
            for (MessageQueue queue : List.copyOf(queues.values())) {
                discardExpired(queue, now);
                reclaimed += reclaimLapsedLeases(queue, now);
            }
            return reclaimed;
        }
    }

    private int reclaimLapsedLeases(MessageQueue queue, long now) throws IOException {
        List<Long> lapsed = queue.lapsedLeaseIds(now);
        for (long messageId : lapsed) {
            returnForRedelivery(queue, messageId);
        }
        return lapsed.size();
    }

    private void discardExpired(MessageQueue queue, long now) throws IOException {
        for (Message message : queue.removeExpired(now)) {
            if (queue.config().persistent()) {
                log.append(new LogRecord.Ack(LogRecord.AUTOCOMMIT, queue.name(), message.id()));
                log.sync();
            }
        }
    }

    /**
     * Puts a message back for another attempt, or moves it aside if it has failed too often.
     *
     * <p>The backout count is written to the log before the message becomes visible again, so a
     * restart cannot reset it. Without that, a message that poisons its consumer would be retried
     * forever across restarts instead of landing on the dead letter queue.
     */
    private void returnForRedelivery(MessageQueue queue, long messageId) throws IOException {
        Message delivered = queue.peekInFlight(messageId)
                .orElseThrow(() -> new IllegalStateException(
                        "message " + messageId + " is not in flight on " + queue.name()));
        Message retried = delivered.withOneMoreRedelivery();

        if (retried.redeliveryCount() > queue.config().maxRedelivery()) {
            deadLetter(queue, retried);
            return;
        }

        if (queue.config().persistent()) {
            log.append(new LogRecord.Redeliver(queue.name(), retried.id(), retried.redeliveryCount()));
            log.sync();
        }
        queue.takeInFlight(messageId);
        // A redelivery is the same arrival again, not a new one, so the arrival count stands.
        queue.requeue(retried);
        fireActivity(queue.name());
    }

    /**
     * Moves a poison message off its queue, atomically.
     *
     * <p>The removal and the arrival on the dead letter queue share one transaction in the log, so
     * recovery can never see the message on both queues or on neither.
     */
    private void deadLetter(MessageQueue source, Message message) throws IOException {
        if (!source.config().hasDeadLetterQueue()) {
            // Configured to discard. Still logged, or recovery would resurrect it.
            if (source.config().persistent()) {
                log.append(new LogRecord.Ack(LogRecord.AUTOCOMMIT, source.name(), message.id()));
                log.sync();
            }
            source.remove(message.id());
            return;
        }

        String dlqName = source.config().deadLetterQueue();
        MessageQueue dlq = queues.get(dlqName);
        if (dlq == null) {
            dlq = createQueue(new QueueConfig(dlqName, source.config().persistent(),
                    Integer.MAX_VALUE, null, QueueConfig.DEFAULT_VISIBILITY_TIMEOUT));
        }

        Message dead = message.movedTo(dlqName);
        boolean logged = source.config().persistent() || dlq.config().persistent();

        if (logged) {
            long internalTxn = transactions.nextInternalId();
            if (source.config().persistent()) {
                log.append(new LogRecord.Ack(internalTxn, source.name(), message.id()));
            }
            if (dlq.config().persistent()) {
                log.append(toPutRecord(internalTxn, dead));
            }
            log.append(new LogRecord.TxnCommit(internalTxn));
            log.sync();
        }
        source.remove(message.id());
        dlq.enqueue(dead);
        fireActivity(dlqName);
    }

    // ----------------------------------------------------------------------------------------

    private MessageQueue requireQueue(String name) {
        MessageQueue queue = queues.get(name);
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
            for (long txnId : new ArrayList<>(openTransactionIds())) {
                rollback(txnId);
            }
            closed = true;
            log.close();
        }
    }

    /**
     * Stops as a process kill would: no rollback of open transactions, no final force, nothing
     * written. Whatever is on disk is what a crash would have left there.
     *
     * <p>This is how recovery is tested. A clean {@link #close()} rolls open transactions back in
     * memory and forces the log, so reopening after one proves very little; reopening after this
     * proves the guarantee.
     */
    public void stopAbruptly() throws IOException {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            log.closeAbruptly();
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
