package com.relaymq.core.queue;

import com.relaymq.api.selector.Selector;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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
     *
     * <p>{@code number} tells this delivery from every other one, of this message as well as of the
     * rest. A lease that lapses is followed by another on the same message, held by somebody else,
     * and the id alone would let the first holder settle what is now the second's.
     */
    private record Lease(Message message, long expiresAt, boolean suspended, long number) {
    }

    /** A message kept for a prepared transaction, and which one. */
    private record Reservation(Message message, long txnId) {
    }

    /**
     * Who has a message that is out of the ready set: a consumer, by the number of its lease, or a
     * prepared transaction, by its id.
     *
     * <p>Whoever takes a message back says who it takes it from. Between a return being logged and
     * being applied the message can have lapsed and gone to somebody else, and taking it back by id
     * alone would take it from them.
     */
    public record Holder(boolean transaction, long number) {

        public static Holder lease(long number) {
            return new Holder(false, number);
        }

        public static Holder transaction(long txnId) {
            return new Holder(true, txnId);
        }
    }

    /** The lease number of a message nobody has leased. No delivery is ever given it. */
    public static final long NOT_LEASED = 0;

    private static final Comparator<Lease> LEASE_ORDER = Comparator
            .comparingLong(Lease::expiresAt)
            .thenComparingLong(lease -> lease.message().id());

    private QueueConfig config;
    private final TreeSet<Message> ready = new TreeSet<>(DELIVERY_ORDER);
    private final Map<Long, Message> readyById = new HashMap<>();
    private final Map<Long, Lease> inFlight = new HashMap<>();

    /**
     * Messages a prepared transaction has acknowledged, held until its outcome is known.
     *
     * <p>Not a lease, and deliberately not expressed as one. Every lease in this queue has a
     * deadline and something that fires when it passes -- a lapsed lease redelivers, a hold that
     * runs out redelivers -- and both are exactly wrong here. This broker has told a transaction
     * manager it can commit these acknowledgements, so nothing may hand the messages to another
     * consumer, however long the answer takes. A reservation therefore has no deadline and nothing
     * sweeps it; it ends only when the transaction is committed, in which case the message is gone,
     * or rolled back, in which case it goes back on the queue.
     *
     * <p>The alternative considered was a suspended lease with a deadline far in the future, which
     * is the same thing with a bug in it: the suspended-delivery sweeper would eventually reclaim a
     * message this broker has promised away, and nothing would notice until a commit arrived for a
     * message somebody else had already consumed.
     */
    private final Map<Long, Reservation> reserved = new HashMap<>();
    private final TreeSet<Lease> leasesByExpiry = new TreeSet<>(LEASE_ORDER);

    /**
     * Messages out of the ready set whose end is in the log and not yet applied here.
     *
     * <p>A durable end is logged, forced and only then applied, and for the length of that force the
     * message is still in this queue. It must not be given a second end meanwhile. Two moves to the
     * dead letter queue are two records putting one message there, and the second cannot be applied,
     * live or on replay: that was a broker that would not start.
     */
    private final Set<Long> ending = new HashSet<>();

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

    /**
     * Messages accepted for this queue whose records are still being forced.
     *
     * <p>A durable put is logged, forced and only then enqueued, so for the length of a disk flush
     * a message this queue has taken is in none of its collections. A depth limit that counted only
     * the collections would let every producer waiting on the same flush through at once -- under
     * group commit that is all of them. Three writers, all in the queue manager: a put counts one
     * in when it is logged, and counts it out when it is enqueued or when its force failed.
     */
    private int arriving;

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
     * @param number      what this delivery is known by; never used before, and not
     *                    {@link #NOT_LEASED}
     * @return the message, or empty if nothing is ready
     */
    public Optional<Message> poll(long nowMillis, long leaseMillis, long number) {
        return poll(nowMillis, leaseMillis, Selector.ALL, number);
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
    public Optional<Message> poll(long nowMillis, long leaseMillis, Selector selector,
                                  long number) {
        Message next = firstMatch(selector);
        if (next == null) {
            return Optional.empty();
        }
        leaseReady(next, Deadline.after(nowMillis, leaseMillis), number);
        return Optional.of(next);
    }

    /**
     * Leases one particular ready message.
     *
     * <p>For a consumer whose lease ran out before it was done, when nobody else has been given the
     * message since. What it did still counts, so it is given the message again rather than told that
     * it was too late.
     *
     * @return false if the message is not ready: gone, or with somebody
     */
    public boolean leaseAgain(long messageId, long nowMillis, long leaseMillis, long number) {
        Message waiting = readyById.get(messageId);
        if (waiting == null) {
            return false;
        }
        leaseReady(waiting, Deadline.after(nowMillis, leaseMillis), number);
        return true;
    }

    private void leaseReady(Message message, long expiresAt, long number) {
        ready.remove(message);
        readyById.remove(message.id());
        lease(new Lease(message, expiresAt, false, number));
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
     * The number of the lease this message is out under, or {@link #NOT_LEASED}.
     *
     * <p>A message whose end is in the log is leased to nobody, though it has still to leave: its
     * consumer has settled it, and there is nothing more for anybody to decide. Nor is one a prepared
     * transaction has: that took the lease away.
     */
    public long leaseNumber(long messageId) {
        Lease lease = inFlight.get(messageId);
        return lease == null || ending.contains(messageId) ? NOT_LEASED : lease.number();
    }

    /** Whether the message is out under that very lease, and its end is still to be decided. */
    public boolean isLeasedUnder(long messageId, long number) {
        return number != NOT_LEASED && leaseNumber(messageId) == number;
    }

    /** The message this holder has, or empty if it no longer has it or its end is decided. */
    public Optional<Message> heldBy(long messageId, Holder holder) {
        if (ending.contains(messageId)) {
            return Optional.empty();
        }
        if (holder.transaction()) {
            Reservation reservation = reserved.get(messageId);
            return reservation == null || reservation.txnId() != holder.number()
                    ? Optional.empty() : Optional.of(reservation.message());
        }
        Lease lease = inFlight.get(messageId);
        return lease == null || lease.number() != holder.number()
                ? Optional.empty() : Optional.of(lease.message());
    }

    /**
     * Takes a message back from its holder without acknowledging it, as on an explicit negative
     * acknowledgement or a rolled back transaction. The caller decides where it goes next.
     *
     * @return the message as it was delivered, or empty if that holder no longer has it or its end is
     *         already decided
     */
    public Optional<Message> takeBack(long messageId, Holder holder) {
        Optional<Message> held = heldBy(messageId, holder);
        if (held.isPresent()) {
            unlease(messageId);
            reserved.remove(messageId);
        }
        return held;
    }

    /**
     * Says that this message's end is in the log, so that nothing gives it another before it is
     * applied.
     *
     * <p>It stays where it is and still counts towards what this queue holds, but its lease no longer
     * runs out, and whatever asks whether it may be taken back or settled is told that it may not.
     * Only {@link #remove(long)}, {@link #discard(long)} and {@link #clear()} reach it.
     *
     * <p>For a message that goes for good: acknowledged, committed, moved or thrown away. For one on
     * its way back to be tried again there is {@link #markReturning}, because the lease of that has to
     * go on running in case it is never applied.
     */
    public void markEnding(long messageId) {
        Lease lease = inFlight.get(messageId);
        if (lease != null) {
            leasesByExpiry.remove(lease);
            ending.add(messageId);
        } else if (reserved.containsKey(messageId)) {
            ending.add(messageId);
        }
    }

    /**
     * Says that this message is on its way back to be tried again, so that the delivery which is over
     * settles nothing more.
     *
     * <p>Without it the consumer that gave the message back still has it until that is applied, and
     * could put it in a transaction out of which it is then taken. The deadline stays what it was.
     *
     * @param number the lease it was out under, which has been checked
     * @param fresh  what it is out under now, and nobody has been given
     */
    public void markReturning(long messageId, long number, long fresh) {
        if (isLeasedUnder(messageId, number)) {
            Lease lease = unlease(messageId);
            lease(new Lease(lease.message(), lease.expiresAt(), lease.suspended(), fresh));
        }
    }

    /** Whether this message's end is in the log and only has to be applied. */
    public boolean isEnding(long messageId) {
        return ending.contains(messageId);
    }

    /**
     * Takes a message out of circulation on behalf of a prepared transaction.
     *
     * <p>Called when a transaction that acknowledged this message is prepared, and again for each
     * such acknowledgement when a prepared transaction is recovered from the log. The message is
     * taken from wherever it currently is -- in flight under the lease of the consumer that
     * acknowledged it, or back in the ready set if that lease lapsed while the transaction was open
     * -- and held with no deadline.
     *
     * <p>Taking it from the ready set is the case that matters and the reason this exists. An
     * acknowledgement inside an <em>open</em> transaction leaves its message in flight, so a lease
     * that lapses can return it to the queue and a second consumer can be given it; the commit then
     * discards it from wherever it ended up, and for a local transaction that is a tolerable race
     * with a visible outcome. Once prepared it is not tolerable at all, because the broker has
     * promised an outcome it can no longer take back.
     *
     * <p>It does not ask who has the message. A transaction being prepared has to, first, with
     * {@link #isHeldElsewhere}; one that is being committed, or was prepared before a restart, has its
     * answer in the log already.
     *
     * @return true if the message was found and reserved; false if it is no longer in this queue at
     *         all or is about to leave it, which means another consumer has already acknowledged it
     *         and the promise this reservation exists to keep has already been broken elsewhere
     */
    public boolean reserve(long messageId, long txnId) {
        if (ending.contains(messageId)) {
            return false;
        }
        if (reserved.containsKey(messageId)) {
            return true;
        }
        Lease lease = unlease(messageId);
        if (lease != null) {
            reserved.put(messageId, new Reservation(lease.message(), txnId));
            return true;
        }
        Message waiting = readyById.get(messageId);
        if (waiting == null) {
            return false;
        }
        ready.remove(waiting);
        readyById.remove(messageId);
        reserved.put(messageId, new Reservation(waiting, txnId));
        return true;
    }

    /**
     * Whether somebody has this message who is neither the consumer with that lease nor that
     * transaction. A message that is ready is nobody's, and one that is gone or going is nobody's to
     * give.
     */
    public boolean isHeldElsewhere(long messageId, long number, long txnId) {
        if (ending.contains(messageId)) {
            return false;
        }
        Lease lease = inFlight.get(messageId);
        if (lease != null) {
            return lease.number() != number;
        }
        Reservation reservation = reserved.get(messageId);
        return reservation != null && reservation.txnId() != txnId;
    }

    /**
     * Whether a prepared transaction is holding this message.
     *
     * <p>There is deliberately no method to give a reservation back. A commit of the transaction
     * that made it uses {@link #discard(long)} and a rollback uses {@link #takeBack}, both of which
     * already reach reservations -- and both of which do the rest of the bookkeeping the outcome
     * implies. A third way in would be a fourth place to get that bookkeeping wrong.
     */
    public boolean isReserved(long messageId) {
        return reserved.containsKey(messageId);
    }

    /**
     * Holds a message for a link that has gone, instead of offering it to anybody else.
     *
     * <p>The message stays exactly where it is -- out of the ready set, in flight, under the same
     * delivery -- so that the consumer which had it can be handed the very same delivery if it
     * reattaches. Only the deadline changes, and what happens when it passes. The number does not: an
     * acknowledgement already on its way when the connection dropped is still that consumer's.
     *
     * @return false if the message is not out under that lease, which means it had already lapsed and
     *         may have gone to somebody else; there is then nothing to hold.
     */
    public boolean suspend(long messageId, long number, long untilMillis) {
        if (!isLeasedUnder(messageId, number)) {
            return false;
        }
        Lease lease = unlease(messageId);
        lease(new Lease(lease.message(), untilMillis, true, number));
        return true;
    }

    /**
     * Hands a suspended message back to the link that had it, with a fresh lease.
     *
     * @param number      the lease it was suspended under
     * @param freshNumber what this delivery is known by, so that what the old connection still has to
     *                    say about the one before is not taken to be about this one
     * @return the message as it was first delivered, or empty if it is not being held under that lease
     */
    public Optional<Message> resumeSuspended(long messageId, long number, long nowMillis,
                                             long leaseMillis, long freshNumber) {
        if (!isSuspended(messageId) || !isLeasedUnder(messageId, number)) {
            return Optional.empty();
        }
        Lease lease = unlease(messageId);
        lease(new Lease(lease.message(), Deadline.after(nowMillis, leaseMillis), false, freshNumber));
        return Optional.of(lease.message());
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
        ending.remove(messageId);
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
        if (unlease(messageId) != null) {
            return true;
        }
        // Reservations last: a message held for a prepared transaction is still in this queue, and
        // a commit arriving for it has to be able to remove it. Leaving it unreachable from here
        // would make discard() report "no such message" for one the broker is holding on purpose.
        ending.remove(messageId);
        return reserved.remove(messageId) != null;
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
        List<Long> removed =
                new ArrayList<>(readyById.size() + inFlight.size() + reserved.size());
        removed.addAll(readyById.keySet());
        removed.addAll(inFlight.keySet());
        // Reserved messages go too. A purge is an operator saying the contents are unwanted, and
        // they are contents. What it does not do is resolve the transaction holding them: that
        // stays in doubt, and its commit will find nothing left to acknowledge -- which is the same
        // answer a purge already gives the consumer holding a leased message. An operator purging a
        // queue with messages in doubt is destroying somebody's half-finished work either way; the
        // honest thing is to do what was asked and let the administration API show the in-doubt
        // transaction that is now short of its messages.
        removed.addAll(reserved.keySet());
        ready.clear();
        readyById.clear();
        inFlight.clear();
        reserved.clear();
        leasesByExpiry.clear();
        ending.clear();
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

    /**
     * The ready messages in delivery order from a place on, as they are: not to be kept, nor read while
     * one is taken.
     *
     * @param place what {@link #placeOf} says of the message before the first of them, which need not be
     *              here any more, or empty for all of them
     */
    public Collection<Message> waitingAfter(String place) {
        if (place.isEmpty()) {
            return Collections.unmodifiableCollection(ready);
        }
        String[] parts = place.split("\\.", -1);
        try {
            if (parts.length == 3) {
                Message there = new Message(Long.parseLong(parts[2]), name(), Byte.parseByte(parts[0]),
                        false, Long.parseLong(parts[1]), Message.NEVER_EXPIRES, 0, 0, Map.of(), new byte[0]);
                return Collections.unmodifiableCollection(ready.tailSet(there, false));
            }
        } catch (IllegalArgumentException e) {
            // Said below.
        }
        throw new IllegalArgumentException("not a place on a queue: " + place);
    }

    /** Where a message is among the others of its queue, which outlasts its being there. */
    public static String placeOf(Message message) {
        return message.priority() + "." + message.enqueueTime() + "." + message.id();
    }

    /** Whether this queue still holds the given message, wherever it currently sits. */
    public boolean contains(long messageId) {
        return readyById.containsKey(messageId)
                || inFlight.containsKey(messageId)
                || reserved.containsKey(messageId);
    }

    /** Messages ready for delivery. This is the depth an operator watches. */
    public int depth() {
        return ready.size();
    }

    /**
     * Messages handed out but not yet acknowledged, reservations included.
     *
     * <p>A reserved message counts here because that is what the figure means to the person reading
     * it: work this queue has given out and not finished with. Leaving it out would make a queue
     * holding a long-forgotten in-doubt transaction look empty and settled, which is the one thing
     * it is not. {@link #reservedCount()} says how much of it is in doubt.
     */
    public int inFlightCount() {
        return inFlight.size() + reserved.size();
    }

    /** Counts in a message that has been accepted for this queue and is not yet on it. */
    public void expectArrival() {
        arriving++;
    }

    /** Counts that message out again: it has been enqueued, or it is not coming. */
    public void arrivalSettled() {
        if (arriving == 0) {
            throw new IllegalStateException("queue " + config.name()
                    + " is not expecting a message; an arrival was settled twice");
        }
        arriving--;
    }

    /**
     * Everything this queue is answerable for: ready, in flight, in doubt, and on its way in.
     *
     * <p>This is what a depth limit is measured against, not {@link #depth()}. A message a consumer
     * is holding has not left -- it comes back if the consumer fails -- so a limit that stopped
     * counting it at delivery would let a queue with slow consumers grow without bound, which is
     * the case a limit exists for.
     */
    public int occupancy() {
        return ready.size() + inFlight.size() + reserved.size() + arriving;
    }

    /** Of the messages in flight, those a prepared transaction has acknowledged. */
    public int reservedCount() {
        return reserved.size();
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
