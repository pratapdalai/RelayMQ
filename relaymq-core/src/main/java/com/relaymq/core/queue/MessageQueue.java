package com.relaymq.core.queue;

import com.relaymq.api.selector.Selector;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

/**
 * The in-memory state of one queue: what is ready to deliver, and what is out with a consumer.
 *
 * <p>A message is in exactly one of two places. It is <em>ready</em>, ordered by priority and then
 * by arrival, or it is <em>in flight</em>, meaning a consumer has it and holds a lease. A lease that
 * lapses returns the message for redelivery, which is what makes a consumer that dies mid-work
 * harmless rather than a cause of message loss.
 *
 * <h2>What this class deliberately does not do</h2>
 *
 * <p>It does not write to the log, and it does not decide a poison message's fate. It reports which
 * messages lapsed or expired and lets {@link com.relaymq.core.QueueManager} choose between
 * redelivery and the dead letter queue, because that choice has to be made in the same
 * transaction as the log write. Keeping policy out of here is what lets this class be tested as a
 * pure state machine.
 *
 * <p>Not thread safe. The queue manager above it holds a lock across every mutation.
 */
public final class MessageQueue {

    /** Highest priority first, then oldest first, with the id as a tie-break to keep ordering total. */
    private static final Comparator<Message> DELIVERY_ORDER = Comparator
            .comparingInt((Message m) -> -m.priority())
            .thenComparingLong(Message::enqueueTime)
            .thenComparingLong(Message::id);

    /**
     * A message handed out and not yet finished with.
     *
     * <p>{@code suspended} marks one whose consumer has gone but which is being kept for it rather
     * than offered to anybody else, because the link it went out on may be resumed. Only two things
     * turn on the flag: such a delivery may be handed back to the link that had it, and it is
     * counted separately so an operator can see why messages are in flight with nobody holding them.
     *
     * <p>What does <em>not</em> turn on it is what happens when the deadline passes. A hold that
     * runs out is a consumer that never came back, which is the same thing a lapsed lease has always
     * meant, and it takes the same path: the message goes back on the queue with its backout count
     * advanced. A client that asked to be waited for and then was not there within its own stated
     * window has failed by its own definition.
     */
    private record Lease(Message message, long expiresAt, boolean suspended) {

        Lease(Message message, long expiresAt) {
            this(message, expiresAt, false);
        }
    }

    private static final Comparator<Lease> LEASE_ORDER = Comparator
            .comparingLong(Lease::expiresAt)
            .thenComparingLong(lease -> lease.message().id());

    private QueueConfig config;
    private final TreeSet<Message> ready = new TreeSet<>(DELIVERY_ORDER);
    private final Map<Long, Message> readyById = new HashMap<>();
    private final Map<Long, Lease> inFlight = new HashMap<>();
    private final TreeSet<Lease> leasesByExpiry = new TreeSet<>(LEASE_ORDER);

    private long totalEnqueued;
    private long totalAcknowledged;

    /**
     * How many of the in-flight leases are suspended.
     *
     * <p>Kept rather than counted on demand, because the figure is read by every statistics request
     * and the queue manager reads it under the lock the whole broker shares. Counting a few thousand
     * leases there is work done while nothing else can put or get. Every write to {@link #inFlight}
     * goes through {@link #lease} or {@link #unlease} so this cannot drift.
     */
    private int suspended;

    /** How far the last poll had to scan; see {@link #lastScanLength()}. */
    private int lastScanLength;

    public MessageQueue(QueueConfig config) {
        this.config = config;
    }

    public QueueConfig config() {
        return config;
    }

    /**
     * Replaces this queue's settings with another set for the same queue.
     *
     * <p>Only recovery needs this. A pruned log re-states its queue definitions at its end, so a
     * define record can arrive after the messages that queue holds have already been replayed, by
     * which point the queue exists with default settings and has to be corrected in place.
     *
     * <p>Correcting it in place is safe because settings are decisions the queue consults, not state
     * it stores: nothing already enqueued has to move.
     *
     * @throws IllegalArgumentException if the replacement names a different queue
     */
    public void reconfigure(QueueConfig replacement) {
        if (!replacement.name().equals(config.name())) {
            throw new IllegalArgumentException(
                    "cannot reconfigure " + config.name() + " with settings for " + replacement.name());
        }
        this.config = replacement;
    }

    public String name() {
        return config.name();
    }

    /**
     * Makes a message available for delivery.
     *
     * @throws IllegalStateException if the id is already present, which would mean the log replayed
     *                               a message twice or an id was reused
     */
    public void enqueue(Message message) {
        makeReady(message);
        totalEnqueued++;
    }

    /**
     * Makes a message available again without counting it as a new arrival.
     *
     * <p>This is how a redelivery re-seats a message. It matters for more than tidiness: a
     * redelivery that counted as an arrival would leave {@code totalEnqueued} permanently ahead of
     * {@code totalAcknowledged}, so a queue that had ever redelivered anything would report
     * outstanding work forever, even once every message had been acknowledged. That is precisely
     * the queue an operator is watching, and the number has to be trustworthy there.
     */
    public void requeue(Message message) {
        makeReady(message);
    }

    private void makeReady(Message message) {
        long id = message.id();
        if (readyById.containsKey(id) || inFlight.containsKey(id)) {
            throw new IllegalStateException(
                    "message " + id + " is already on queue " + config.name());
        }
        ready.add(message);
        readyById.put(id, message);
    }

    /**
     * Hands the highest priority ready message to a consumer and starts its lease.
     *
     * <p>Expired messages are not returned. Call {@link #removeExpired} first so that they are
     * accounted for rather than silently skipped on every poll.
     *
     * @param nowMillis   current time
     * @param leaseMillis how long the consumer may hold it before it is offered to someone else
     * @return the message, or empty if nothing is ready
     */
    public Optional<Message> poll(long nowMillis, long leaseMillis) {
        return poll(nowMillis, leaseMillis, Selector.ALL);
    }

    /**
     * Hands over the first ready message the selector accepts, and starts its lease.
     *
     * <h2>What a selector does and does not change</h2>
     *
     * <p>It changes which message is taken, and nothing else. The ready set is walked in the delivery
     * order it is already kept in, and the first match is taken, so <em>among the messages a selector
     * accepts</em> priority and arrival order hold exactly as they would without one. A selector
     * cannot reorder a queue; it can only skip.
     *
     * <p>Skipped messages are left ready, untouched: not leased, not counted as delivered, not
     * advanced in any way. A consumer's selector is not a claim on a message and leaves no trace on
     * one it passed over, which is what lets two consumers with different selectors read the same
     * queue without either having to know about the other.
     *
     * <p>A message no consumer's selector accepts therefore stays ready indefinitely. That is the
     * feature rather than a leak -- it is waiting for a consumer that wants it -- and it is why a
     * queue's depth can stay high while every connected consumer sees nothing. Such a message still
     * expires on time, because expiry is swept before this is called and does not consult selectors.
     *
     * <h2>What it costs</h2>
     *
     * <p>A scan, bounded by the ready depth. The common cases are cheap: no selector returns the
     * first message without evaluating anything, and a selector most messages match stops within a
     * few. The expensive case is a selector almost nothing matches on a deep queue, which walks the
     * whole of it on every poll and finds nothing -- so the cost is paid per <em>unsuccessful</em>
     * get, by the consumer that asked for something rare. {@link #lastScanLength()} reports it.
     *
     * @param selector which messages this consumer will take; {@link Selector#ALL} for any
     * @return the message, or empty if nothing ready matches
     */
    public Optional<Message> poll(long nowMillis, long leaseMillis, Selector selector) {
        Message next = firstMatch(selector);
        if (next == null) {
            return Optional.empty();
        }
        ready.remove(next);
        readyById.remove(next.id());
        lease(new Lease(next, nowMillis + leaseMillis));
        return Optional.of(next);
    }

    /** The first ready message this selector accepts, or null. Records the scan length. */
    private Message firstMatch(Selector selector) {
        if (selector.matchesEverything()) {
            lastScanLength = ready.isEmpty() ? 0 : 1;
            return ready.isEmpty() ? null : ready.first();
        }
        int scanned = 0;
        for (Message candidate : ready) {
            scanned++;
            if (selector.matches(MessageFields.of(candidate))) {
                lastScanLength = scanned;
                return candidate;
            }
        }
        lastScanLength = scanned;
        return null;
    }

    /**
     * How many messages the last {@link #poll} looked at before it answered.
     *
     * <p>The figure that says what a selector is costing. One means it took the first message it
     * saw; the ready depth means it walked the whole queue, and if it then delivered nothing, that
     * work bought nothing. An operator watching this climb is watching a selector that wants
     * something the queue mostly has not got.
     */
    public int lastScanLength() {
        return lastScanLength;
    }

    /**
     * Drops a message permanently; the consumer is done with it.
     *
     * @return true if it was in flight, false if the lease had already lapsed and it was handed to
     *         another consumer, in which case this acknowledgement must not take effect
     */
    public boolean acknowledge(long messageId) {
        if (unlease(messageId) == null) {
            return false;
        }
        totalAcknowledged++;
        return true;
    }

    /**
     * Takes a message back from its consumer without acknowledging it, as on an explicit negative
     * acknowledgement or a rolled back transaction. The caller decides where it goes next.
     *
     * @return the message as it was delivered, or empty if its lease had already lapsed
     */
    public Optional<Message> takeInFlight(long messageId) {
        Lease lease = unlease(messageId);
        return lease == null ? Optional.empty() : Optional.of(lease.message());
    }

    /**
     * Holds a message for a link that has gone, instead of offering it to anybody else.
     *
     * <p>The message stays exactly where it is -- out of the ready set, in flight, under the same
     * delivery -- so that the consumer which had it can be handed the very same delivery if it
     * reattaches. Only the deadline changes, and what happens when it passes.
     *
     * @return false if the message was not in flight, which means its lease had already lapsed and
     *         it has gone to somebody else; there is then nothing to hold.
     */
    public boolean suspend(long messageId, long untilMillis) {
        Lease lease = inFlight.get(messageId);
        if (lease == null) {
            return false;
        }
        unlease(messageId);
        lease(new Lease(lease.message(), untilMillis, true));
        return true;
    }

    /**
     * Hands a suspended message back to the link that had it, with a fresh lease.
     *
     * @return the message as it was first delivered, or empty if it is not being held
     */
    public Optional<Message> resumeSuspended(long messageId, long nowMillis, long leaseMillis) {
        Lease lease = inFlight.get(messageId);
        if (lease == null || !lease.suspended()) {
            return Optional.empty();
        }
        unlease(messageId);
        Lease revived = new Lease(lease.message(), nowMillis + leaseMillis, false);
        lease(revived);
        return Optional.of(revived.message());
    }

    /** Whether this message is being held for a link rather than worked on by a consumer. */
    public boolean isSuspended(long messageId) {
        Lease lease = inFlight.get(messageId);
        return lease != null && lease.suspended();
    }

    /** Messages being held for links that have gone. */
    public int suspendedCount() {
        return suspended;
    }

    /** Puts a lease in flight, keeping the suspended count in step. */
    private void lease(Lease lease) {
        inFlight.put(lease.message().id(), lease);
        leasesByExpiry.add(lease);
        if (lease.suspended()) {
            suspended++;
        }
    }

    /**
     * Takes a lease out of flight, keeping the suspended count in step.
     *
     * @return the lease that was there, or null if the message was not in flight
     */
    private Lease unlease(long messageId) {
        Lease lease = inFlight.remove(messageId);
        if (lease == null) {
            return null;
        }
        leasesByExpiry.remove(lease);
        if (lease.suspended()) {
            suspended--;
        }
        return lease;
    }

    /**
     * Names every message whose lease has lapsed, without taking any of them back yet.
     *
     * <p>Reporting rather than removing is deliberate. The caller has to write to the log before it
     * may move a message, and if it had already been taken out of here, a failed log write would
     * leave the message in neither the ready set nor in flight -- lost until the next recovery.
     *
     * @return the lapsed message ids, oldest lease first
     */
    public List<Long> lapsedLeaseIds(long nowMillis) {
        List<Long> lapsed = new ArrayList<>();
        for (Lease lease : leasesByExpiry) {
            if (lease.expiresAt() > nowMillis) {
                break;
            }
            lapsed.add(lease.message().id());
        }
        return lapsed;
    }

    /**
     * Removes ready messages that have passed their expiry time. In-flight messages are left alone;
     * a consumer already holding one is allowed to finish with it.
     *
     * @return the expired messages
     */
    public List<Message> removeExpired(long nowMillis) {
        List<Message> expired = new ArrayList<>();
        for (Message message : new ArrayList<>(ready)) {
            if (message.isExpired(nowMillis)) {
                ready.remove(message);
                readyById.remove(message.id());
                // Counted as handled: it has left the queue, so it is no longer outstanding work.
                // See discard(long) for why the two counters have to stay reconcilable.
                totalAcknowledged++;
                expired.add(message);
            }
        }
        return expired;
    }

    /**
     * Removes a message outright, wherever it currently sits.
     *
     * <p>Used by log replay, where an acknowledgement means "this message is gone" rather than
     * "a consumer finished with it": nothing is in flight during recovery, because leases are
     * consumer state and are deliberately not logged.
     *
     * @return true if the message was present
     */
    public boolean remove(long messageId) {
        Message readyMessage = readyById.remove(messageId);
        if (readyMessage != null) {
            ready.remove(readyMessage);
            return true;
        }
        return unlease(messageId) != null;
    }

    /**
     * Removes every message, in flight ones included, and reports their ids.
     *
     * <p>Messages already leased to a consumer go too. A purge is an administrator saying the
     * contents are unwanted, and leaving the in-flight ones behind would mean a purged queue that
     * still delivers: the consumer holding one would acknowledge it afterwards and find its lease
     * gone, which is the same answer it already gets for a lapsed lease.
     *
     * <p>The acknowledgement counter advances by what was removed, so a purge reads as work that
     * left the queue rather than as messages that silently evaporated.
     *
     * @return the ids of the messages removed, for the caller to stop tracking
     */
    public List<Long> clear() {
        List<Long> removed = new ArrayList<>(readyById.size() + inFlight.size());
        removed.addAll(readyById.keySet());
        removed.addAll(inFlight.keySet());
        ready.clear();
        readyById.clear();
        inFlight.clear();
        leasesByExpiry.clear();
        suspended = 0;
        totalAcknowledged += removed.size();
        return removed;
    }

    /**
     * Removes a message because it has left this queue for good, counting it as handled.
     *
     * <p>The difference from {@link #remove(long)} is the counter, and the counter is the whole
     * point. {@code remove} is the mechanical primitive that replay and re-seating use, where
     * nothing has actually happened to the message; this is for a message whose time here is over —
     * dead-lettered, or expired and dropped.
     *
     * <p>Without this distinction {@link #totalAcknowledged()} counts only the messages a consumer
     * acknowledged, while {@link #totalEnqueued()} counts every arrival, so the difference between
     * them — the figure an operator reads as "still outstanding" — never returns to zero on any
     * queue that has ever dead-lettered or expired a message.
     *
     * @return true if the message was present
     */
    public boolean discard(long messageId) {
        if (!remove(messageId)) {
            return false;
        }
        totalAcknowledged++;
        return true;
    }

    /** The ready message with this id, if it is ready rather than in flight or absent. */
    public Optional<Message> findReady(long messageId) {
        return Optional.ofNullable(readyById.get(messageId));
    }

    /** The ready messages in delivery order. A copy, for monitoring and for tests. */
    public List<Message> snapshotReady() {
        return List.copyOf(ready);
    }

    /** Whether a consumer currently holds this message under a lease. */
    public boolean isInFlight(long messageId) {
        return inFlight.containsKey(messageId);
    }

    /** The in-flight message with this id, without taking it back from its consumer. */
    public Optional<Message> peekInFlight(long messageId) {
        Lease lease = inFlight.get(messageId);
        return lease == null ? Optional.empty() : Optional.of(lease.message());
    }

    /** Whether this queue holds the given message, ready or in flight. */
    public boolean contains(long messageId) {
        return readyById.containsKey(messageId) || inFlight.containsKey(messageId);
    }

    /** Messages ready for delivery. This is the depth an operator watches. */
    public int depth() {
        return ready.size();
    }

    /** Messages handed out but not yet acknowledged. */
    public int inFlightCount() {
        return inFlight.size();
    }

    public long totalEnqueued() {
        return totalEnqueued;
    }

    public long totalAcknowledged() {
        return totalAcknowledged;
    }

    /** The earliest lease expiry, used to decide when the reaper next needs to run. */
    public Optional<Long> nextLeaseExpiry() {
        return leasesByExpiry.isEmpty()
                ? Optional.empty()
                : Optional.of(leasesByExpiry.first().expiresAt());
    }

    @Override
    public String toString() {
        return "MessageQueue[" + config.name() + ", depth=" + depth()
                + ", inFlight=" + inFlightCount() + "]";
    }
}
