package com.relaymq.core.txn;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Allocates transaction ids and tracks the transactions currently open.
 *
 * <p>Ids start above {@code 0}, which the log reserves to mean "not transactional", and never
 * restart from the beginning within the lifetime of a queue manager. After recovery, allocation
 * resumes above the highest id seen in the log, so that a transaction id from before a crash can
 * never collide with one issued after it.
 *
 * <p>Not thread safe; the queue manager serialises access.
 */
public final class TransactionManager {

    private final Map<Long, Transaction> open = new HashMap<>();
    private long nextId = 1;

    /**
     * Moves id allocation past every transaction seen during recovery.
     *
     * <p>Called once, with the highest transaction id in the log, before any new transaction is
     * begun.
     */
    public void resumeAfter(long highestRecoveredId) {
        if (highestRecoveredId >= nextId) {
            nextId = highestRecoveredId + 1;
        }
    }

    /**
     * Takes back a transaction that was prepared before the last restart, under its original id.
     *
     * <p>Recovery's counterpart to {@link #begin()}. The id is not allocated here but read from the
     * log, because a transaction manager that committed one branch and crashed before committing
     * this one will come back naming the branch, and this broker has to be able to find the same
     * transaction it promised rather than a new one.
     *
     * @throws IllegalStateException if that id is already open, which would mean the log named the
     *                               same transaction as prepared twice without resolving it
     */
    public Transaction adopt(long txnId) {
        if (open.containsKey(txnId)) {
            throw new IllegalStateException("transaction " + txnId + " is already open");
        }
        Transaction transaction = new Transaction(txnId);
        open.put(txnId, transaction);
        if (txnId >= nextId) {
            nextId = txnId + 1;
        }
        return transaction;
    }

    public Transaction begin() {
        Transaction transaction = new Transaction(nextId++);
        open.put(transaction.id(), transaction);
        return transaction;
    }

    /**
     * Reserves a transaction id for an internal atomic group that the broker resolves itself,
     * such as moving a poison message to the dead letter queue. No {@link Transaction} is
     * registered, because nobody will ever ask about it by id; the id exists only so that the
     * commit record in the log cannot collide with a client transaction.
     */
    public long nextInternalId() {
        return nextId++;
    }

    /** Whether any id has been given out, here or by whoever wrote the log this resumed after. */
    public boolean anyBegun() {
        return nextId > 1;
    }

    public Optional<Transaction> find(long txnId) {
        return Optional.ofNullable(open.get(txnId));
    }

    /**
     * Looks up an open transaction, failing if it is unknown.
     *
     * @throws IllegalArgumentException if no such transaction is open, which means the caller used
     *                                  an id that was never issued or has already been resolved
     */
    public Transaction require(long txnId) {
        Transaction transaction = open.get(txnId);
        if (transaction == null) {
            throw new IllegalArgumentException("no open transaction with id " + txnId);
        }
        return transaction;
    }

    /** Forgets a transaction once it has been committed or rolled back. */
    public void release(long txnId) {
        open.remove(txnId);
    }

    /** Every transaction that is unresolved, prepared ones included, as they are now. */
    public List<Transaction> unresolved() {
        return List.copyOf(open.values());
    }

    /**
     * How many transactions are unresolved, prepared ones included.
     *
     * <p>A prepared transaction is counted because it is still holding messages and still has to be
     * resolved; what it is not is <em>open</em> in the sense of a client being able to add work to
     * it. How many of these are in doubt is a separate figure.
     */
    public int openCount() {
        return open.size();
    }

    public long nextIdForTesting() {
        return nextId;
    }
}
