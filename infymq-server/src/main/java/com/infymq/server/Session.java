package com.infymq.server;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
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
 * <p>Confined to one thread. Each connection's commands are handled on a single executor thread,
 * so this needs no synchronisation of its own.
 */
public final class Session {

    private final String sessionId = UUID.randomUUID().toString();
    private final Set<Long> openTransactions = new LinkedHashSet<>();
    private final Map<String, Set<Long>> leasedByQueue = new LinkedHashMap<>();
    private final Map<Long, List<Lease>> acknowledgedInTransaction = new LinkedHashMap<>();

    private boolean connected;
    private String clientId = "(unidentified)";

    public String sessionId() {
        return sessionId;
    }

    public boolean isConnected() {
        return connected;
    }

    public void markConnected(String clientId) {
        this.connected = true;
        this.clientId = clientId == null || clientId.isBlank() ? "(unnamed)" : clientId;
    }

    public String clientId() {
        return clientId;
    }

    public void addTransaction(long txnId) {
        openTransactions.add(txnId);
    }

    /** Whether this session owns the transaction, so one client cannot resolve another's. */
    public boolean ownsTransaction(long txnId) {
        return openTransactions.contains(txnId);
    }

    /**
     * Forgets a resolved transaction, releasing the leases acknowledged inside it.
     *
     * <p>Either outcome ends this session's hold on those messages: a commit drops them, and a
     * rollback returns them to the queue for somebody else. Leaving them in the lease set would
     * make disconnect try to return messages the session no longer has.
     */
    public void removeTransaction(long txnId) {
        openTransactions.remove(txnId);
        List<Lease> released = acknowledgedInTransaction.remove(txnId);
        if (released != null) {
            released.forEach(lease -> removeLease(lease.queue(), lease.messageId()));
        }
    }

    /** Records that a message was acknowledged inside a transaction, pending its outcome. */
    public void addTransactionalAck(long txnId, String queue, long messageId) {
        acknowledgedInTransaction
                .computeIfAbsent(txnId, id -> new ArrayList<>())
                .add(new Lease(queue, messageId));
    }

    public List<Long> openTransactions() {
        return List.copyOf(openTransactions);
    }

    public void addLease(String queue, long messageId) {
        leasedByQueue.computeIfAbsent(queue, name -> new LinkedHashSet<>()).add(messageId);
    }

    public void removeLease(String queue, long messageId) {
        Set<Long> leases = leasedByQueue.get(queue);
        if (leases != null) {
            leases.remove(messageId);
            if (leases.isEmpty()) {
                leasedByQueue.remove(queue);
            }
        }
    }

    /** Every message this session still holds, as (queue, messageId) pairs. */
    public List<Lease> leases() {
        List<Lease> all = new ArrayList<>();
        leasedByQueue.forEach((queue, ids) -> ids.forEach(id -> all.add(new Lease(queue, id))));
        return all;
    }

    public int leaseCount() {
        return leasedByQueue.values().stream().mapToInt(Set::size).sum();
    }

    public record Lease(String queue, long messageId) {
    }

    @Override
    public String toString() {
        return "Session[" + sessionId + ", client=" + clientId
                + ", transactions=" + openTransactions.size() + ", leases=" + leaseCount() + "]";
    }
}
