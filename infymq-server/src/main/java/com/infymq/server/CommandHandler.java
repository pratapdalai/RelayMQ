package com.infymq.server;

import com.infymq.core.QueueManager;
import com.infymq.core.queue.Message;
import com.infymq.core.queue.QueueConfig;
import com.infymq.protocol.Command;
import com.infymq.protocol.ErrorCode;
import com.infymq.protocol.Protocol;
import com.infymq.protocol.Response;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Turns one command into one response against the queue manager.
 *
 * <p>Deliberately knows nothing about Netty, sockets or buffers. Everything about what a command
 * <em>means</em> lives here and is tested directly, leaving the network layer with nothing to get
 * wrong but framing and threading.
 *
 * <h2>Blocking</h2>
 *
 * <p>These methods block. A persistent put waits for {@code fsync}, which is the point. They must
 * therefore never run on a Netty event loop thread; {@link InfyMqServer} puts the channel handler
 * on a separate executor for exactly this reason.
 */
public final class CommandHandler {

    private static final Logger LOG = Logger.getLogger(CommandHandler.class.getName());

    private final QueueManager manager;

    public CommandHandler(QueueManager manager) {
        this.manager = manager;
    }

    /**
     * Handles one command.
     *
     * <p>Never throws: every failure becomes an {@link Response.Error} so the client is told what
     * went wrong on the connection it asked on. A dropped connection is a far worse answer than an
     * error code, because the client cannot tell it apart from a network fault.
     */
    public Response handle(Session session, Command command) {
        try {
            if (command instanceof Command.Connect connect) {
                return connect(session, connect);
            }
            if (!session.isConnected()) {
                return new Response.Error(ErrorCode.NOT_CONNECTED,
                        "send Connect before any other command");
            }
            return switch (command) {
                case Command.Connect ignored -> throw new IllegalStateException("handled above");
                case Command.DefineQueue c -> defineQueue(c);
                case Command.Put c -> put(session, c);
                case Command.Get c -> get(session, c);
                case Command.Ack c -> acknowledge(session, c);
                case Command.Nack c -> negativeAcknowledge(session, c);
                case Command.BeginTransaction ignored -> beginTransaction(session);
                case Command.CommitTransaction c -> commit(session, c);
                case Command.RollbackTransaction c -> rollback(session, c);
                case Command.QueueStats c -> queueStats(c);
                case Command.Ping ignored -> new Response.Pong();
            };
        } catch (IllegalArgumentException e) {
            // The queue manager uses this for an unknown queue and for an unknown transaction.
            return new Response.Error(classify(e), String.valueOf(e.getMessage()));
        } catch (IllegalStateException e) {
            return new Response.Error(ErrorCode.QUEUE_EXISTS, String.valueOf(e.getMessage()));
        } catch (IOException e) {
            // The change was not made durable, so it did not happen. Said plainly, because a client
            // that retries a storage failure is doing the right thing.
            LOG.log(Level.SEVERE, "storage failure handling " + command.getClass().getSimpleName(), e);
            return new Response.Error(ErrorCode.STORAGE_FAILURE,
                    "the broker could not make this durable: " + e.getMessage());
        } catch (RuntimeException e) {
            LOG.log(Level.SEVERE, "unexpected failure handling " + command, e);
            return new Response.Error(ErrorCode.INTERNAL_ERROR, String.valueOf(e.getMessage()));
        }
    }

    private static ErrorCode classify(IllegalArgumentException e) {
        String message = String.valueOf(e.getMessage());
        if (message.contains("no such queue")) {
            return ErrorCode.UNKNOWN_QUEUE;
        }
        if (message.contains("transaction")) {
            return ErrorCode.UNKNOWN_TRANSACTION;
        }
        return ErrorCode.INVALID_ARGUMENT;
    }

    private Response connect(Session session, Command.Connect connect) {
        if (connect.protocolVersion() != Protocol.VERSION) {
            return new Response.Error(ErrorCode.UNSUPPORTED_VERSION,
                    "this server speaks protocol version " + Protocol.VERSION
                            + ", the client asked for " + connect.protocolVersion());
        }
        if (session.isConnected()) {
            return new Response.Error(ErrorCode.PROTOCOL_ERROR, "this session is already connected");
        }
        session.markConnected(connect.clientId());
        LOG.info(() -> "session " + session.sessionId() + " connected as " + session.clientId());
        return new Response.Connected(Protocol.VERSION, session.sessionId());
    }

    private Response defineQueue(Command.DefineQueue c) throws IOException {
        manager.defineQueue(new QueueConfig(
                c.queue(),
                c.persistent(),
                c.maxRedelivery(),
                c.deadLetterQueue(),
                Duration.ofMillis(c.visibilityTimeoutMillis())));
        return new Response.Ok();
    }

    private Response put(Session session, Command.Put c) throws IOException {
        if (c.txnId() != Command.NO_TRANSACTION && !session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        if (c.body().length > Protocol.MAX_BODY_BYTES) {
            return new Response.Error(ErrorCode.INVALID_ARGUMENT,
                    "body of " + c.body().length + " bytes exceeds the limit of "
                            + Protocol.MAX_BODY_BYTES);
        }
        QueueManager.PutOptions options = QueueManager.PutOptions.defaults()
                .withPriority(c.priority())
                .withProperties(c.properties())
                .withTimeToLive(Duration.ofMillis(Math.max(0, c.timeToLiveMillis())))
                .inTransaction(c.txnId());
        return new Response.PutAccepted(manager.put(c.queue(), c.body(), options));
    }

    private Response get(Session session, Command.Get c) throws IOException {
        Optional<Message> message = manager.get(c.queue());
        if (message.isEmpty()) {
            return new Response.NoMessage();
        }
        Message delivered = message.get();
        session.addLease(c.queue(), delivered.id());
        return new Response.Delivered(
                delivered.id(),
                delivered.queue(),
                delivered.priority(),
                delivered.enqueueTime(),
                delivered.expiryTime(),
                delivered.redeliveryCount(),
                delivered.properties(),
                delivered.body());
    }

    private Response acknowledge(Session session, Command.Ack c) throws IOException {
        if (c.txnId() != Command.NO_TRANSACTION && !session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        boolean applied = manager.acknowledge(c.queue(), c.messageId(), c.txnId());
        if (!applied) {
            session.removeLease(c.queue(), c.messageId());
            return new Response.Error(ErrorCode.LEASE_LAPSED,
                    "message " + c.messageId() + " on " + c.queue()
                            + " is no longer leased to this session; it has gone for redelivery");
        }
        if (c.txnId() == Command.NO_TRANSACTION) {
            session.removeLease(c.queue(), c.messageId());
        } else {
            // Still held until the transaction resolves, so the lease is remembered against it.
            session.addTransactionalAck(c.txnId(), c.queue(), c.messageId());
        }
        return new Response.Ok();
    }

    private Response negativeAcknowledge(Session session, Command.Nack c) throws IOException {
        boolean applied = manager.negativeAcknowledge(c.queue(), c.messageId());
        session.removeLease(c.queue(), c.messageId());
        if (!applied) {
            return new Response.Error(ErrorCode.LEASE_LAPSED,
                    "message " + c.messageId() + " on " + c.queue()
                            + " was no longer leased to this session");
        }
        return new Response.Ok();
    }

    private Response beginTransaction(Session session) {
        long txnId = manager.beginTransaction();
        session.addTransaction(txnId);
        return new Response.TransactionBegun(txnId);
    }

    private Response commit(Session session, Command.CommitTransaction c) throws IOException {
        if (!session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        manager.commit(c.txnId());
        session.removeTransaction(c.txnId());
        return new Response.Ok();
    }

    private Response rollback(Session session, Command.RollbackTransaction c) throws IOException {
        if (!session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        manager.rollback(c.txnId());
        session.removeTransaction(c.txnId());
        return new Response.Ok();
    }

    private Response queueStats(Command.QueueStats c) {
        List<QueueManager.QueueStats> stats = c.isForAllQueues()
                ? manager.allQueueStats()
                : manager.queueStats(c.queue()).map(List::of).orElse(List.of());

        if (!c.isForAllQueues() && stats.isEmpty()) {
            return new Response.Error(ErrorCode.UNKNOWN_QUEUE, "no such queue: " + c.queue());
        }
        List<Response.QueueDepth> depths = new ArrayList<>(stats.size());
        for (QueueManager.QueueStats stat : stats) {
            depths.add(new Response.QueueDepth(stat.name(), stat.persistent(), stat.depth(),
                    stat.inFlight(), stat.totalEnqueued(), stat.totalAcknowledged()));
        }
        return new Response.Stats(depths);
    }

    /**
     * A transaction id that is not this session's.
     *
     * <p>Answered identically whether the transaction belongs to another session or does not exist,
     * so that one client cannot probe for another's transaction ids.
     */
    private static Response notYourTransaction(long txnId) {
        return new Response.Error(ErrorCode.UNKNOWN_TRANSACTION,
                "no open transaction " + txnId + " in this session");
    }

    /**
     * Releases everything a departing session was holding.
     *
     * <p>Open transactions are rolled back and leased messages are returned, so the work becomes
     * available again at once instead of after every lease has lapsed. A client that disappears
     * mid-transaction is the ordinary case, not an exceptional one, and it must not leave messages
     * invisible for the length of a visibility timeout.
     */
    public void onDisconnect(Session session) {
        for (long txnId : session.openTransactions()) {
            try {
                manager.rollback(txnId);
                session.removeTransaction(txnId);
            } catch (IOException | RuntimeException e) {
                LOG.log(Level.WARNING, "could not roll back transaction " + txnId
                        + " for departing session " + session.sessionId(), e);
            }
        }
        for (Session.Lease lease : session.leases()) {
            try {
                manager.negativeAcknowledge(lease.queue(), lease.messageId());
            } catch (IOException | RuntimeException e) {
                LOG.log(Level.WARNING, "could not return message " + lease.messageId()
                        + " on " + lease.queue() + " from departing session "
                        + session.sessionId() + "; its lease will lapse instead", e);
            }
        }
        LOG.info(() -> "session " + session.sessionId() + " (" + session.clientId() + ") disconnected");
    }
}
