package com.relaymq.client;

import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;

import java.nio.charset.StandardCharsets;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A unit of work whose puts and acknowledgements take effect together, or not at all.
 *
 * <pre>{@code
 * try (ClientTransaction txn = client.beginTransaction()) {
 *     RelayMqMessage order = client.get("ORDERS").orElseThrow();
 *     txn.acknowledge(order);
 *     txn.put("SHIPPING", shipmentFor(order));
 *     txn.commit();
 * }
 * }</pre>
 *
 * <p>Consuming one message and producing another is the case this exists for. Done without a
 * transaction, a crash between the two either loses the shipment or reprocesses the order; done
 * inside one, neither can happen.
 *
 * <h2>Closing rolls back</h2>
 *
 * <p>{@link #close} rolls the transaction back unless it has already been resolved, so an early
 * return or a thrown exception inside a try-with-resources cannot leave a transaction open holding
 * messages no other consumer can see. Committing is therefore something that has to be said
 * explicitly, which is the right way round: forgetting to commit loses work that was never
 * promised, while forgetting to roll back strands messages.
 *
 * <h2>Unless it has been prepared</h2>
 *
 * <p>{@link #prepare} hands the transaction to a distributed transaction's coordinator, and from
 * that moment this handle can no longer resolve it: not {@link #commit}, not {@link #rollback}, and
 * not {@link #close}. That is the promise preparing makes. Resolving it afterwards means naming the
 * branch, through {@link RelayMqClient#commitPrepared} or {@link RelayMqClient#rollbackPrepared},
 * and it can be done from another connection or after a restart of either end.
 *
 * <p>Not thread safe. A transaction is a conversation, and interleaving two threads' work inside one
 * is almost never what was meant.
 */
public final class ClientTransaction implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(ClientTransaction.class.getName());

    private final RelayMqClient client;
    private final long id;
    private final long sessionEpoch;

    private boolean resolved;
    private boolean prepared;
    private boolean sessionLost;

    ClientTransaction(RelayMqClient client, long id, long sessionEpoch) {
        this.client = client;
        this.id = id;
        this.sessionEpoch = sessionEpoch;
    }

    /** The broker's id for this transaction. */
    public long id() {
        return id;
    }

    /** Whether this transaction has been committed or rolled back. */
    public boolean isResolved() {
        return resolved;
    }

    /** Whether this transaction has been prepared, and so is no longer this handle's to resolve. */
    public boolean isPrepared() {
        return prepared;
    }

    /** Sends a UTF-8 string as part of this transaction. */
    public long put(String queue, String body) {
        return put(queue, body.getBytes(StandardCharsets.UTF_8), PutOptions.defaults());
    }

    /** Sends a message as part of this transaction. */
    public long put(String queue, byte[] body) {
        return put(queue, body, PutOptions.defaults());
    }

    /**
     * Sends a message as part of this transaction.
     *
     * <p>The message is logged by the broker now but stays invisible to consumers until
     * {@link #commit}.
     */
    public long put(String queue, byte[] body, PutOptions options) {
        requireUsable();
        return RelayMqClient.expectFor(
                send(RelayMqClient.toPutCommand(queue, body, options, id)),
                Response.PutAccepted.class).messageId();
    }

    /**
     * Publishes to a topic as part of this transaction.
     *
     * <p>The publication is logged by the broker now and reaches no subscriber until
     * {@link #commit}. Every copy appears at once, on every matching subscription, because the
     * fan-out is one record.
     *
     * @return how many subscriptions it will reach, which may be zero
     */
    public int publish(String topic, byte[] body, PutOptions options) {
        requireUsable();
        com.relaymq.api.topic.TopicAddress.parse(topic);
        return RelayMqClient.expectFor(
                send(RelayMqClient.toPublishCommand(topic, body, options, id)),
                Response.Published.class).delivered();
    }

    /**
     * Acknowledges a message as part of this transaction.
     *
     * <p>The message stays leased to this client until the transaction resolves: a commit drops it,
     * and a rollback returns it for redelivery with its backout count advanced.
     */
    public void acknowledge(RelayMqMessage message) {
        requireUsable();
        if (message.sessionEpoch() != sessionEpoch) {
            throw new SessionLostException("message " + message.id() + " arrived on session "
                    + message.sessionEpoch() + " but this transaction belongs to session "
                    + sessionEpoch);
        }
        RelayMqClient.expectFor(
                send(new Command.Ack(message.queue(), message.id(), id)),
                Response.Ok.class);
    }

    /**
     * Applies everything in this transaction, atomically.
     *
     * <p>Returns once the broker has made the commit durable. If it throws, the transaction was not
     * committed — except for {@link RequestTimeoutException} and {@link ConnectionException}, where
     * the outcome is genuinely unknown and the broker's state has to be inspected to find out.
     */
    public void commit() {
        requireUsable();
        resolved = true;
        RelayMqClient.expectFor(send(new Command.CommitTransaction(id)),
                Response.Ok.class);
    }

    /**
     * Promises that this transaction can be committed, under a transaction manager's branch name.
     *
     * <p>Returns once the broker has made the promise durable. From then on the broker will not
     * decide this transaction's outcome on its own: a dropped connection, a restart or an idle week
     * all leave it exactly where it is, and only a commit or rollback naming {@code xid} ends it.
     * Which also means that forgetting to resolve it strands its messages until somebody does --
     * preparing is the one thing here that {@link #close} cannot clean up after.
     *
     * <p>If this throws, the transaction was not prepared -- except for
     * {@link RequestTimeoutException} and {@link ConnectionException}, where the outcome is
     * genuinely unknown, and for a refusal that says the prepare did not reach its replicas in time,
     * where the branch stays in doubt. Those cases are what
     * {@link RelayMqClient#preparedTransactions} is for: ask the broker that leads whether the branch
     * is in doubt, and the answer is whether the prepare happened. It is not given until it would be
     * the same after a failover, so it may take asking more than once.
     *
     * @param xid the branch name, which must not already name a prepared transaction on this broker
     */
    public void prepare(Xid xid) {
        requireUsable();
        // Set before the answer, not after. A prepare whose answer is lost may well have happened,
        // and a handle that then let close() roll it back would undo a promise the broker has
        // already made durable.
        prepared = true;
        resolved = true;
        RelayMqClient.expectFor(
                send(new Command.PrepareTransaction(id, xid)),
                Response.Ok.class);
    }

    /** Abandons everything in this transaction. */
    public void rollback() {
        requireUsable();
        resolved = true;
        RelayMqClient.expectFor(send(new Command.RollbackTransaction(id)),
                Response.Ok.class);
    }

    private Response send(Command command) {
        return client.sendInSession(sessionEpoch, command, current -> {
            sessionLost = true;
            return sessionLostFailure(current);
        });
    }

    private void requireUsable() {
        // Checked before "already resolved", because a transaction killed by a reconnection was
        // never resolved by its caller. Reporting it as resolved would send someone looking for a
        // commit in their own code that is not there.
        if (sessionLost) {
            throw sessionLostFailure(client.sessionEpoch());
        }
        if (prepared) {
            throw new IllegalStateException("transaction " + id
                    + " has been prepared and can only be resolved by its branch");
        }
        if (resolved) {
            throw new IllegalStateException("transaction " + id + " has already been resolved");
        }
        long current = client.sessionEpoch();
        if (current != sessionEpoch) {
            sessionLost = true;
            resolved = true;
            throw sessionLostFailure(current);
        }
    }

    private SessionLostException sessionLostFailure(long currentEpoch) {
        return new SessionLostException("transaction " + id + " belonged to session " + sessionEpoch
                + " but this client is now on session " + currentEpoch
                + "; the broker rolled it back when that connection dropped");
    }

    /**
     * Rolls back if the transaction has not been resolved.
     *
     * <p>Failures here are logged rather than thrown: close is often running while another exception
     * is already on its way up, and replacing that exception with this one would hide the reason the
     * work failed in the first place. A rollback that could not be sent happens anyway, because the
     * broker rolls back a session's open transactions when its connection drops.
     */
    @Override
    public void close() {
        if (resolved || sessionLost) {
            return;
        }
        try {
            rollback();
        } catch (RuntimeException e) {
            LOG.log(Level.FINE, "could not roll back transaction " + id
                    + " on close; the broker will roll it back when this connection ends", e);
        }
    }

    @Override
    public String toString() {
        return "ClientTransaction[id=" + id + ", session=" + sessionEpoch
                + ", resolved=" + resolved + (prepared ? ", prepared" : "") + "]";
    }
}
