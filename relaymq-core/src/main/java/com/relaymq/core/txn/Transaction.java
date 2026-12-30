package com.relaymq.core.txn;

import com.relaymq.api.txn.Xid;

import com.relaymq.core.queue.Message;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A unit of work whose puts and acknowledgements take effect together, or not at all.
 *
 * <p>Records for an open transaction are written to the log as the work happens, but are not
 * applied to queue state until commit. That ordering is what makes the guarantee hold across a
 * crash: the log already holds everything the transaction intended, and the presence or absence of
 * a commit record decides whether replay applies it.
 *
 * <p>Puts and acknowledgements are held back differently, because they are hidden in different
 * directions. A put must stay invisible until commit, so the message is kept here and enqueued
 * only then. An acknowledgement concerns a message the consumer already holds, so the message
 * stays in flight — invisible to other consumers either way — and commit simply drops it while
 * rollback returns it for redelivery.
 */
public final class Transaction {

    public enum State {
        OPEN,

        /**
         * Prepared, and therefore in doubt: this broker has promised a transaction manager that it
         * <em>can</em> commit, and may no longer decide for itself either way.
         *
         * <p>That promise is the whole of two-phase commit and it is expensive. An open transaction
         * is abandoned when its connection drops and discarded when the broker restarts, because
         * nobody was ever told it would survive. A prepared one is neither: it holds its messages
         * and its acknowledgements across both, indefinitely, until a transaction manager says which
         * way it went. Until then the work cannot be thrown away -- another resource manager may
         * already have committed its own half on the strength of this promise -- and cannot be
         * applied, because it may yet be rolled back.
         */
        PREPARED,

        COMMITTED,
        ROLLED_BACK
    }

    /** An acknowledgement awaiting commit. */
    public record PendingAck(String queue, long messageId) {
    }

    private final long id;
    private final List<Message> pendingPuts = new ArrayList<>();

    /**
     * In the order they were made, and each once. A client may acknowledge a message twice in one
     * transaction, and a rollback that returned it twice could move it to the dead letter queue twice.
     */
    private final Set<PendingAck> pendingAcks = new LinkedHashSet<>();

    /**
     * How many of {@link #pendingPuts} are for each queue.
     *
     * <p>Kept beside the list rather than counted from it, because the count is asked for on every
     * put once a queue has a depth limit, and walking the list each time would make a transaction
     * of a hundred thousand puts cost five thousand million comparisons. Written where the list is,
     * in {@link #addPut} and {@link #dropPutsTo}, so the two cannot disagree.
     */
    private final Map<String, Integer> pendingPutsByQueue = new HashMap<>();
    private State state = State.OPEN;
    private boolean loggedWork;
    private boolean decided;

    /** The branch a transaction manager prepared, or null while this is nobody's branch but ours. */
    private Xid xid;

    public Transaction(long id) {
        this.id = id;
    }

    public long id() {
        return id;
    }

    public State state() {
        return state;
    }

    public boolean isOpen() {
        return state == State.OPEN;
    }

    /** Whether this is in doubt, awaiting an outcome only a transaction manager may decide. */
    public boolean isPrepared() {
        return state == State.PREPARED;
    }

    /** The branch this was prepared as, or null if it was never prepared. */
    public Xid xid() {
        return xid;
    }

    /**
     * Records that this transaction is prepared under a transaction manager's branch name.
     *
     * <p>Refused unless it is open: preparing twice is a transaction manager that has lost track of
     * its own branch, and preparing something already resolved would put a decided transaction back
     * into doubt.
     */
    public void markPrepared(Xid branch) {
        requireOpen();
        if (branch == null) {
            throw new IllegalArgumentException("a prepared transaction needs a branch identifier");
        }
        this.xid = branch;
        state = State.PREPARED;
    }

    public void addPut(Message message) {
        requireOpen();
        pendingPuts.add(message);
        pendingPutsByQueue.merge(message.queue(), 1, Integer::sum);
    }

    /**
     * Forgets what was put on a queue which is no more, and says what that was.
     *
     * <p>Whatever the transaction's state: one in doubt has promised that it can commit, and it can,
     * but not to a queue that somebody has since removed.
     */
    public List<Message> dropPutsTo(String queue) {
        if (pendingPutsByQueue.remove(queue) == null) {
            return List.of();
        }
        List<Message> dropped = new ArrayList<>();
        pendingPuts.removeIf(message -> message.queue().equals(queue) && dropped.add(message));
        return dropped;
    }

    /** How many messages this transaction is holding for one queue, to enqueue if it commits. */
    public int pendingPutsTo(String queue) {
        return pendingPutsByQueue.getOrDefault(queue, 0);
    }

    public void addAck(String queue, long messageId) {
        requireOpen();
        pendingAcks.add(new PendingAck(queue, messageId));
    }

    /** Whether this transaction has already acknowledged that message. */
    public boolean hasAcknowledged(String queue, long messageId) {
        return pendingAcks.contains(new PendingAck(queue, messageId));
    }

    /** Messages to enqueue on commit, in the order they were put. */
    public List<Message> pendingPuts() {
        return Collections.unmodifiableList(pendingPuts);
    }

    /** Acknowledgements to apply on commit. */
    public Collection<PendingAck> pendingAcks() {
        return Collections.unmodifiableSet(pendingAcks);
    }

    /** Whether this transaction has done anything at all. */
    public boolean hasWork() {
        return !pendingPuts.isEmpty() || !pendingAcks.isEmpty();
    }

    /**
     * Records that this transaction has written at least one record to the log.
     *
     * <p>A transaction touching only non-persistent queues writes nothing, and so needs no commit
     * or rollback record either. Tracking this avoids forcing the log for work that was never
     * logged, which would make every non-persistent commit pay a disk round trip for nothing.
     */
    public void markLogged() {
        loggedWork = true;
    }

    /** Whether a commit or rollback record has to be logged to resolve this transaction. */
    public boolean hasLoggedWork() {
        return loggedWork;
    }

    /**
     * Records that this transaction's outcome is written down and only has to be applied.
     *
     * <p>It stays open until then, because the apply needs what it holds. Nothing may give it another
     * outcome meanwhile, a broker rolling back what is open as it stops leading included.
     */
    public void markDecided() {
        decided = true;
    }

    /** Whether the outcome is written down, whether or not it has been applied. */
    public boolean isDecided() {
        return decided;
    }

    public void markCommitted() {
        requireUnresolved();
        state = State.COMMITTED;
    }

    public void markRolledBack() {
        requireUnresolved();
        state = State.ROLLED_BACK;
    }

    /** Refuses work on anything that is not still being built: prepared counts as finished. */
    private void requireOpen() {
        if (state != State.OPEN) {
            throw new IllegalStateException("transaction " + id + " is already " + state);
        }
    }

    /**
     * Refuses an outcome for a transaction that already has one.
     *
     * <p>Separate from {@link #requireOpen()} because a prepared transaction may still be committed
     * or rolled back -- being able to is what preparing it bought -- while it may not take any more
     * work.
     */
    private void requireUnresolved() {
        if (state == State.COMMITTED || state == State.ROLLED_BACK) {
            throw new IllegalStateException("transaction " + id + " is already " + state);
        }
    }

    @Override
    public String toString() {
        return "Transaction[id=" + id + ", state=" + state
                + (xid == null ? "" : ", branch=" + xid.canonical())
                + ", puts=" + pendingPuts.size() + ", acks=" + pendingAcks.size() + "]";
    }
}
