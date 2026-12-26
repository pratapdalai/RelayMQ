package com.relaymq.core.txn;

import java.util.HashMap;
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

    public int openCount() {
        return open.size();
    }

    public long nextIdForTesting() {
        return nextId;
    }
}
