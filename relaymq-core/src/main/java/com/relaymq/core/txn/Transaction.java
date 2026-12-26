package com.relaymq.core.txn;

import com.relaymq.core.queue.Message;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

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
        COMMITTED,
        ROLLED_BACK
    }

    /** An acknowledgement awaiting commit. */
    public record PendingAck(String queue, long messageId) {
    }

    private final long id;
    private final List<Message> pendingPuts = new ArrayList<>();
    private final List<PendingAck> pendingAcks = new ArrayList<>();
    private State state = State.OPEN;
    private boolean loggedWork;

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

    public void addPut(Message message) {
        requireOpen();
        pendingPuts.add(message);
    }

    public void addAck(String queue, long messageId) {
        requireOpen();
        pendingAcks.add(new PendingAck(queue, messageId));
    }

    /** Messages to enqueue on commit, in the order they were put. */
    public List<Message> pendingPuts() {
        return Collections.unmodifiableList(pendingPuts);
    }

    /** Acknowledgements to apply on commit. */
    public List<PendingAck> pendingAcks() {
        return Collections.unmodifiableList(pendingAcks);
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

    public void markCommitted() {
        requireOpen();
        state = State.COMMITTED;
    }

    public void markRolledBack() {
        requireOpen();
        state = State.ROLLED_BACK;
    }

    private void requireOpen() {
        if (state != State.OPEN) {
            throw new IllegalStateException("transaction " + id + " is already " + state);
        }
    }

    @Override
    public String toString() {
        return "Transaction[id=" + id + ", state=" + state
                + ", puts=" + pendingPuts.size() + ", acks=" + pendingAcks.size() + "]";
    }
}
