package com.relaymq.server;

import com.relaymq.api.txn.Xid;
import com.relaymq.server.security.Principal;

import com.relaymq.core.QueueManager.Leased;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * What the server remembers about one connection.
 *
 * <p>Transactions and leases belong to a session, not to the broker at large. That matters at
 * disconnect: a client that vanishes must not leave transactions open holding messages nobody can
 * see, nor leave messages leased to a consumer that no longer exists. Tracking both here is what
 * lets {@link CommandHandler#onDisconnect} put everything back promptly, rather than waiting for
 * leases to lapse.
 *
 * <h2>Why this is synchronised</h2>
 *
 * <p>Most of a connection's commands are handled on the single broker thread that connection is
 * pinned to, and for a long time that was taken to mean this needed no locking. It is not enough.
 * Two paths reach a session from another thread entirely:
 *
 * <ul>
 *   <li>a parked {@code Get}, which is retried by whichever broker thread the arriving message woke,
 *       and which adds a lease when it succeeds; and
 *   <li>a write answered through a continuation, whose in-memory half runs on a broker thread chosen
 *       when the disk released it.
 * </ul>
 *
 * <p>So two threads can be in here at once, and the collections below are ordinary ones. Several of
 * these operations are also compound -- {@link #removeLease} drops a queue's entry once its last
 * lease goes, {@link #removeTransaction} releases every lease a transaction acknowledged -- and a
 * reader that saw half of one would believe a message was leased to a session that had let it go.
 * Locking the lot is cheap: a session's collections hold one connection's work, the operations are
 * short and none of them touches a disk.
 *
 * <p>Locking makes each operation safe; it does not make a sequence of them atomic. Where the order
 * of two commands matters -- an acknowledgement inside a transaction and the commit that follows it
 * -- the caller keeps them in order by doing both on the connection's own thread, before waiting for
 * any disk. See {@link CommandHandler#acknowledgeAsync}.
 *
 * <p>The principal is set once, by a successful {@code Connect}, and never replaced. A session
 * whose identity could change partway would mean an authorization decision made at one moment
 * could be relied upon at another.
 */
public final class Session {

    /**
     * Guards everything mutable below. A lock of its own rather than the session itself, so that no
     * caller can take it and no caller can be blocked by one that has.
     */
    private final Object lock = new Object();

    private final String sessionId;
    private final Set<Long> openTransactions = new LinkedHashSet<>();

    /** What this session holds: for each queue, the messages and the lease it has each under. */
    private final Map<String, Map<Long, Long>> leasedByQueue = new LinkedHashMap<>();
    private final Map<Long, List<Leased>> acknowledgedInTransaction = new LinkedHashMap<>();
    private final Map<Xid, Long> preparedHere = new LinkedHashMap<>();

    private final boolean encrypted;
    private final String remoteAddress;

    private boolean connected;

    /** Whether this session was counted against the connection limit and has yet to be counted out. */
    private boolean holdsConnectionSlot;
    private String clientId = "(unidentified)";
    private Principal principal;

    /** A session on a connection whose encryption and origin are not known; for tests. */
    public Session() {
        this(false, "(unknown)");
    }

    /**
     * @param encrypted     whether this connection is carried over TLS. Decided by the pipeline, not
     *                      by anything the client says, because a client could otherwise claim it.
     * @param remoteAddress where the connection came from, for the audit log
     */
    public Session(boolean encrypted, String remoteAddress) {
        this(UUID.randomUUID().toString(), encrypted, remoteAddress);
    }

    /**
     * One request of somebody whose session outlives it, which over HTTP every one does.
     *
     * @param sessionId what the audit log calls that longer session, so that everything done in it
     *                  can be found together
     */
    public Session(String sessionId, boolean encrypted, String remoteAddress) {
        this.sessionId = Objects.requireNonNull(sessionId, "sessionId");
        this.encrypted = encrypted;
        this.remoteAddress = remoteAddress == null ? "(unknown)" : remoteAddress;
    }

    public String sessionId() {
        return sessionId;
    }

    /** Whether this connection is encrypted. Taken from the channel, never from the client. */
    public boolean isEncrypted() {
        return encrypted;
    }

    public String remoteAddress() {
        return remoteAddress;
    }

    public boolean isConnected() {
        synchronized (lock) {
            return connected;
        }
    }

    public void markConnected(String clientId, Principal principal) {
        java.util.Objects.requireNonNull(principal, "principal");
        synchronized (lock) {
            if (connected) {
                throw new IllegalStateException("this session is already connected");
            }
            this.connected = true;
            this.clientId = clientId == null || clientId.isBlank() ? "(unnamed)" : clientId;
            this.principal = principal;
        }
    }

    /** Records that this session has been counted against the broker's connection limit. */
    public void holdConnectionSlot() {
        synchronized (lock) {
            holdsConnectionSlot = true;
        }
    }

    /**
     * Gives up this session's place in the connection count, once.
     *
     * <p>Returns whether there was one to give up, so the caller decrements the count exactly as
     * many times as it was incremented: a session made for a single administration request never
     * held a place, and a disconnect reported twice must not free two.
     */
    public boolean giveUpConnectionSlot() {
        synchronized (lock) {
            boolean held = holdsConnectionSlot;
            holdsConnectionSlot = false;
            return held;
        }
    }

    public String clientId() {
        synchronized (lock) {
            return clientId;
        }
    }

    /**
     * Who this session belongs to.
     *
     * @throws IllegalStateException if the session has not connected. Returning null here would let
     *                               a missing identity be mistaken for an authorized one at a call
     *                               site that forgot to check.
     */
    public Principal principal() {
        synchronized (lock) {
            if (principal == null) {
                throw new IllegalStateException(
                        "session " + sessionId + " has no principal; it has not authenticated");
            }
            return principal;
        }
    }

    public void addTransaction(long txnId) {
        synchronized (lock) {
            openTransactions.add(txnId);
        }
    }

    /** Whether this session owns the transaction, so one client cannot resolve another's. */
    public boolean ownsTransaction(long txnId) {
        synchronized (lock) {
            return openTransactions.contains(txnId);
        }
    }

    /**
     * Forgets a resolved transaction, releasing the leases acknowledged inside it.
     *
     * <p>Either outcome ends this session's hold on those messages: a commit drops them, and a
     * rollback returns them to the queue for somebody else. Leaving them in the lease set would
     * make disconnect try to return messages the session no longer has.
     */
    public void removeTransaction(long txnId) {
        synchronized (lock) {
            openTransactions.remove(txnId);
            List<Leased> released = acknowledgedInTransaction.remove(txnId);
            if (released != null) {
                released.forEach(this::removeLease);
            }
        }
    }

    /**
     * Records that this session prepared a branch, so it may resolve it without being an
     * administrator.
     *
     * <p>The ordinary shape of a distributed transaction is prepare and then commit on the same
     * connection, moments apart. Making that the privileged operation -- the one that needs rights
     * over the whole broker -- would put two-phase commit out of reach of the applications it
     * exists for. Rights are needed to resolve a branch this session did not prepare, which is
     * recovery after a crash, and is an operational act done by an operational principal.
     *
     * <p>Kept per session and not per principal: the claim is "I am the connection that was told
     * prepared", which is as specific as this broker can be without inventing an owner for a
     * transaction that outlives every connection.
     *
     * @param txnId which transaction the branch is, because the identifier can be used again
     */
    public void addPreparedBranch(Xid xid, long txnId) {
        synchronized (lock) {
            preparedHere.put(xid, txnId);
        }
    }

    /** Whether this session has prepared a branch of that name and not been told that it is over. */
    public boolean preparedBranch(Xid xid) {
        synchronized (lock) {
            return preparedHere.containsKey(xid);
        }
    }

    /** Whether this session is the one that prepared that transaction as this branch. */
    public boolean preparedBranch(Xid xid, long txnId) {
        synchronized (lock) {
            return preparedHere.getOrDefault(xid, 0L) == txnId;
        }
    }

    /** Which transaction this session last prepared as this branch, or 0 if it has none. */
    public long preparedHereAs(Xid xid) {
        synchronized (lock) {
            return preparedHere.getOrDefault(xid, 0L);
        }
    }

    /**
     * Forgets a branch this session prepared, once it has been told for good that it is resolved.
     *
     * @param txnId which use of the identifier is over, because this session may have prepared another
     *              under it before it heard
     */
    public void removePreparedBranch(Xid xid, long txnId) {
        synchronized (lock) {
            preparedHere.remove(xid, txnId);
        }
    }

    /** Records that a message was acknowledged inside a transaction, pending its outcome. */
    public void addTransactionalAck(long txnId, Leased delivery) {
        synchronized (lock) {
            acknowledgedInTransaction
                    .computeIfAbsent(txnId, id -> new ArrayList<>())
                    .add(delivery);
        }
    }

    public List<Long> openTransactions() {
        synchronized (lock) {
            return List.copyOf(openTransactions);
        }
    }

    /**
     * Notes a delivery to this session.
     *
     * <p>The later of two deliveries of one message is the one that counts, and they need not be noted
     * in the order they were made: a get that waited is finished on another thread.
     */
    public void addLease(Leased delivery) {
        synchronized (lock) {
            leasedByQueue.computeIfAbsent(delivery.queue(), name -> new LinkedHashMap<>())
                    .merge(delivery.messageId(), delivery.lease(), Math::max);
        }
    }

    /**
     * The last delivery of that message to this session, whether or not its lease has since run out.
     *
     * <p>Asked before any command that settles a delivery, because a command names a queue and an id
     * and nothing else. Without this a client with {@code CONSUME} on a queue could acknowledge, nack
     * or release a message leased to a different consumer, by id: taking work away from a consumer
     * that was doing it, or discarding work that consumer was about to confirm.
     *
     * <p>This session is not told when a lease runs out, so what it has here may be over, and the
     * message with somebody else. That is for the queue manager to say, which is given the lease and
     * not only the id. A caller gets the same answer to both, so no client learns from an error whether
     * another consumer holds a message it has guessed the id of.
     */
    public Optional<Leased> leaseOn(String queue, long messageId) {
        synchronized (lock) {
            Map<Long, Long> leases = leasedByQueue.get(queue);
            Long lease = leases == null ? null : leases.get(messageId);
            return lease == null
                    ? Optional.empty() : Optional.of(new Leased(queue, messageId, lease));
        }
    }

    /**
     * Forgets a delivery that has been settled, unless the message has been delivered here again.
     *
     * <p>Which can happen before the settling of the first is noted, because a returned message goes
     * at once to a get that is waiting.
     */
    public void removeLease(Leased delivery) {
        synchronized (lock) {
            Map<Long, Long> leases = leasedByQueue.get(delivery.queue());
            if (leases != null) {
                leases.remove(delivery.messageId(), delivery.lease());
                if (leases.isEmpty()) {
                    leasedByQueue.remove(delivery.queue());
                }
            }
        }
    }

    /**
     * Drops every lease this session held on a queue, without returning the messages.
     *
     * <p>For a purge or a delete, where the messages themselves are gone: trying to hand them back
     * afterwards would fail, and remembering leases on messages that no longer exist would have the
     * session return them again when it disconnected.
     */
    public void forgetLeases(String queue) {
        synchronized (lock) {
            leasedByQueue.remove(queue);
        }
    }

    public List<Leased> leases() {
        synchronized (lock) {
            // A copy, not a view: the caller hands these back to the queue manager one at a time,
            // and iterating the session's own collections while doing so would be iterating them
            // while removeLease changed them.
            List<Leased> all = new ArrayList<>();
            leasedByQueue.forEach((queue, leases) -> leases.forEach(
                    (id, lease) -> all.add(new Leased(queue, id, lease))));
            return all;
        }
    }

    public int leaseCount() {
        synchronized (lock) {
            return leasedByQueue.values().stream().mapToInt(Map::size).sum();
        }
    }

    @Override
    public String toString() {
        synchronized (lock) {
            return "Session[" + sessionId + ", client=" + clientId
                    + ", principal=" + (principal == null ? "(none)" : principal.name())
                    + ", tls=" + encrypted
                    + ", transactions=" + openTransactions.size() + ", leases=" + leaseCount() + "]";
        }
    }
}
