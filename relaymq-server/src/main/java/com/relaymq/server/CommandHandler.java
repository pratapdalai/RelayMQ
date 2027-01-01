package com.relaymq.server;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.selector.SelectorException;
import com.relaymq.api.topic.TopicException;
import com.relaymq.api.topic.TopicFilter;

import com.relaymq.core.BranchTakenException;
import com.relaymq.core.LeaseLostException;
import com.relaymq.core.MessageTooLargeException;
import com.relaymq.core.NotLeaderException;
import com.relaymq.core.Membership;
import com.relaymq.core.QueueManager;
import com.relaymq.core.QueueManager.Leased;
import com.relaymq.core.ResourceLimitException;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.ServedTls;
import com.relaymq.server.security.TooManyAttemptsException;
import com.relaymq.server.replication.ReplicationService;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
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
 * therefore never run on a Netty event loop thread; {@link RelayMqServer} puts the channel handler
 * on a separate executor for exactly this reason.
 */
public final class CommandHandler {

    private static final Logger LOG = Logger.getLogger(CommandHandler.class.getName());

    private final QueueManager manager;

    /** Compiled selectors, so a polling consumer parses its selector once; see {@link SelectorCache}. */
    private final SelectorCache selectors = new SelectorCache();
    private final SecurityConfig security;
    private final BrokerMetrics metrics;
    private final ReplicationService replication;
    private final ConnectionLimit connections;
    private final VersionRange versions;
    private volatile Runnable usersReloaded = () -> { };

    /** Null where there is no certificate to read again. */
    private volatile ServedTls tls;

    public CommandHandler(QueueManager manager, SecurityConfig security, BrokerMetrics metrics,
                          ReplicationService replication, ConnectionLimit connections) {
        this(manager, security, metrics, replication, connections, VersionRange.SPOKEN);
    }

    /**
     * @param versions the protocol versions this broker speaks. The same range the connection's
     *                 {@link CommandFrameDecoder} is given: both work out the agreed version from it
     */
    CommandHandler(QueueManager manager, SecurityConfig security, BrokerMetrics metrics,
                   ReplicationService replication, ConnectionLimit connections,
                   VersionRange versions) {
        this.versions = java.util.Objects.requireNonNull(versions, "versions");
        this.manager = manager;
        this.security = java.util.Objects.requireNonNull(security, "security");
        this.metrics = java.util.Objects.requireNonNull(metrics, "metrics");
        this.replication = java.util.Objects.requireNonNull(replication, "replication");
        this.connections = java.util.Objects.requireNonNull(connections, "connections");
    }

    public CommandHandler(QueueManager manager, SecurityConfig security, BrokerMetrics metrics,
                          ReplicationService replication) {
        this(manager, security, metrics, replication, ConnectionLimit.unlimited());
    }

    public CommandHandler(QueueManager manager, SecurityConfig security, BrokerMetrics metrics) {
        this(manager, security, metrics, ReplicationService.standalone(manager));
    }

    /** For tests and for a handler used without a listener in front of it. */
    public CommandHandler(QueueManager manager, SecurityConfig security) {
        this(manager, security, BrokerMetrics.standalone());
    }

    /**
     * Thrown by {@link #requirePermission} and turned into {@link ErrorCode#NOT_AUTHORIZED}.
     *
     * <p>An exception rather than a returned flag, so that a check cannot be made and then its
     * result ignored. Forgetting to check at all is still possible; forgetting to act on a check is
     * not.
     */
    private static final class NotAuthorizedException extends RuntimeException {
        NotAuthorizedException(Permission permission, String queue) {
            // "target" for a reserved name, because calling '$broker' a queue would send an
            // operator looking for a queue to grant permission on, and there is not one.
            this(permission, isReserved(queue) ? "target" : "queue", queue, "");
        }

        NotAuthorizedException(Permission permission, String kind, String name, String why) {
            super("not authorized to " + permission.wireName() + " on " + kind + " '" + name + "'"
                    + why, null, false, false);
        }
    }

    /**
     * Thrown by {@link #requirePermission} for a subscription's queue that the caller's rules cover by
     * name and not by topic. {@link #refusalFor} answers it as it would if there were no such queue.
     */
    private static final class HiddenQueueException extends RuntimeException {
        HiddenQueueException(String queue) {
            super("no such queue: " + queue, null, false, false);
        }
    }

    /**
     * Refuses unless the policy permits this operation on this queue.
     *
     * <p>Always called <em>before</em> the queue is looked up. A caller who is refused must be
     * refused identically whether the queue exists or not, or the difference between
     * {@code NOT_AUTHORIZED} and {@code UNKNOWN_QUEUE} becomes a way to find out which queues are
     * there.
     *
     * <p>The caller is told about the name it sent, and the audit log about the one that was refused.
     * For a subscription's queue those differ, and the second says that there is such a subscription
     * and what it is to. A caller that would have been let through to find no queue of that name, had
     * there been no subscription, is told that there is none.
     */
    private void requirePermission(Session session, Permission permission, String queue) {
        String lacking = lacksOnQueue(security, manager, session.principal(), permission, queue);
        if (lacking != null) {
            Audit.denied(session.sessionId(), session.principal(), permission, lacking);
            if (security.policy().isAllowed(session.principal(), permission, queue)) {
                throw new HiddenQueueException(queue);
            }
            throw new NotAuthorizedException(permission, queue);
        }
    }

    /**
     * The right to say what became of a delivery.
     *
     * <p>A caller that holds none on that queue is told so whatever the queue is, which is what it
     * would hear if there were no such queue.
     */
    private void requireToSettle(Session session, String queue, Optional<Leased> held) {
        try {
            requirePermission(session, Permission.CONSUME, queue);
        } catch (HiddenQueueException e) {
            if (held.isPresent()) {
                throw new NotAuthorizedException(Permission.CONSUME, queue);
            }
        }
    }

    /**
     * What must hold before a queue is written to by name: a rule for the name, and that it is no
     * subscription's. Whether there is such a subscription is not looked at, so neither answer says.
     *
     * @return why not, or null
     */
    private Response refuseToWriteTo(Session session, String queue) {
        if (!Subscription.isSubscriptionQueue(queue)) {
            requirePermission(session, Permission.PUT, queue);
            return null;
        }
        requirePermissionByName(session, Permission.PUT, queue);
        return new Response.Error(ErrorCode.INVALID_ARGUMENT, notForPuts(queue));
    }

    /** For what is refused whatever is behind the name, so that nothing about that is given away. */
    private void requirePermissionByName(Session session, Permission permission, String queue) {
        if (!security.policy().isAllowed(session.principal(), permission, queue)) {
            Audit.denied(session.sessionId(), session.principal(), permission, queue);
            throw new NotAuthorizedException(permission, queue);
        }
    }

    /** The same for every topic a filter takes in, of which the filter may be one. */
    private void requireTopicPermission(Session session, Permission permission, String filter) {
        String lacking = security.policy()
                .lacksOnTopics(session.principal(), permission, filter);
        if (lacking != null) {
            Audit.denied(session.sessionId(), session.principal(), permission, lacking);
            throw new NotAuthorizedException(permission, "topic", lacking, includedIn(filter, lacking));
        }
    }

    /** Why a topic that nobody asked for by name is the one that was refused. */
    public static String includedIn(String filter, String lacking) {
        return lacking.equals(filter) ? "" : ", which '" + filter + "' takes in";
    }

    /**
     * What a permission is actually checked against: the queue, or the topic behind it.
     *
     * <p>A subscription is a queue named {@code RelayMQ.SUB.<name>}, and authorizing a get against
     * that name would be the wrong question twice over. An operator would have to write a rule
     * covering {@code RelayMQ.SUB.*}, which grants every subscription at once; and the thing being
     * protected is not the queue, which the broker made, but the topic whose messages are on it. So
     * a subscription's queue is authorized against its <em>topic filter</em>: what lets a caller
     * subscribe to {@code orders/#} is what lets it read what arrives. See
     * {@link com.relaymq.server.security.AccessPolicy#lacksOnTopics}.
     *
     * <p>A queue under the prefix with no subscription behind it falls through to its own name,
     * which no sensible policy grants. That is the safe direction: the alternative would let a stale
     * backing queue be read by anyone the topic rules happened to cover.
     *
     * <p>Shared with the AMQP listener, where an address can name such a queue as well.
     *
     * @return what was refused, or null if nothing was
     */
    public static String lacksOnQueue(SecurityConfig security, QueueManager manager,
                                      Principal principal, Permission permission, String queue) {
        String name = Subscription.subscriptionOfQueue(queue);
        Subscription subscription = name == null ? null : manager.subscription(name).orElse(null);
        if (subscription != null) {
            return security.policy()
                    .lacksOnTopics(principal, permission, subscription.filter().text());
        }
        return security.policy().isAllowed(principal, permission, queue) ? null : queue;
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
                case Command.DefineQueue c -> defineQueue(session, c);
                case Command.Put c -> put(session, c);
                case Command.Publish c -> publish(session, c);
                case Command.Subscribe c -> subscribe(session, c);
                case Command.Unsubscribe c -> unsubscribe(session, c);
                case Command.Get c -> get(session, c);
                case Command.Ack c -> acknowledge(session, c);
                case Command.Nack c -> negativeAcknowledge(session, c);
                case Command.Release c -> release(session, c);
                case Command.BeginTransaction ignored -> beginTransaction(session);
                case Command.CommitTransaction c -> commit(session, c);
                case Command.RollbackTransaction c -> rollback(session, c);
                case Command.PrepareTransaction c -> prepare(session, c);
                case Command.CommitPrepared c -> commitPrepared(session, c);
                case Command.RollbackPrepared c -> rollbackPrepared(session, c);
                case Command.PreparedTransactions ignored -> preparedTransactions(session);
                case Command.QueueStats c -> queueStats(session, c);
                case Command.SubscriptionStats ignored -> subscriptionStats(session);
                case Command.Ping ignored -> new Response.Pong();
                case Command.PurgeQueue c -> purgeQueue(session, c);
                case Command.DeleteQueue c -> deleteQueue(session, c);
                case Command.Requeue c -> requeue(session, c);
                case Command.BrokerInfo ignored -> brokerInfo(session);
                case Command.PruneLog ignored -> pruneLog(session);
                case Command.ReloadSecurity ignored -> reloadSecurity(session);
                case Command.FetchRecords c -> fetchRecords(session, c);
                case Command.Promote c -> promote(session, c);
                case Command.ReplicationStatus ignored -> replicationStatus(session);
                case Command.RequestVote c -> requestVote(session, c);
                // Answered by changeMembership, which the dispatcher calls instead of this: the
                // change waits for two commits and so cannot be an answer this method returns. The
                // case is here because the switch is exhaustive over a sealed interface, and that
                // exhaustiveness is the thing that makes adding a command to the protocol fail to
                // compile until somebody has decided what the broker does with it.
                case Command.ChangeMembership ignored -> new Response.Error(ErrorCode.INTERNAL_ERROR,
                        "a membership change must be dispatched, not handled inline");
            };
        } catch (IOException | RuntimeException e) {
            // Every checked and unchecked failure these commands raise, sorted into an answer by
            // refusalFor. An Error is deliberately not caught: this broker does not try to carry on
            // after one.
            return refusalFor(command, e);
        }
    }

    /**
     * Turns whatever a command threw into the answer its client gets.
     *
     * <p>Shared by {@link #handle} and by the three continuation paths, whose failures arrive later
     * and on another thread but mean exactly the same things. One copy rather than four, because a
     * second
     * copy would drift: the order of these checks is part of the answer, and a client told
     * {@code INTERNAL_ERROR} where it should have been told {@code NOT_LEADER} has been sent to retry
     * a broker that will refuse it for ever.
     */
    private Response refusalFor(Command command, Throwable failure) {
        // Before IllegalStateException, which it extends. Naming the leader turns a refusal into an
        // instruction: a client that is told where the leader is can reconnect on its own instead of
        // waiting for somebody to notice. The message already names the leader, or says it is
        // unknown.
        if (failure instanceof NotLeaderException e) {
            return new Response.Error(ErrorCode.NOT_LEADER, e.getMessage());
        }
        if (failure instanceof NotAuthorizedException e) {
            return new Response.Error(ErrorCode.NOT_AUTHORIZED, e.getMessage());
        }
        if (failure instanceof HiddenQueueException e) {
            return new Response.Error(ErrorCode.UNKNOWN_QUEUE, e.getMessage());
        }
        if (failure instanceof TopicException e) {
            // Before IllegalArgumentException only because it is not one: a topic that cannot be
            // read is its own answer, and the message says what is wrong with it -- including the
            // one people are surprised by, which is that a publication may not name a wildcard.
            return new Response.Error(ErrorCode.INVALID_TOPIC, String.valueOf(e.getMessage()));
        }
        if (failure instanceof SelectorException e) {
            return new Response.Error(ErrorCode.INVALID_SELECTOR, String.valueOf(e.getMessage()));
        }
        if (failure instanceof MessageTooLargeException e) {
            // Ahead of the general case, which goes by what the message says, and this one quotes
            // a queue name that could say anything.
            return new Response.Error(ErrorCode.INVALID_ARGUMENT, e.getMessage());
        }
        if (failure instanceof IllegalArgumentException e) {
            // The queue manager uses this for an unknown queue and for an unknown transaction.
            return new Response.Error(classify(e), String.valueOf(e.getMessage()));
        }
        if (failure instanceof ResourceLimitException e) {
            // Before IllegalStateException, which it extends, and for NotLeaderException's reason:
            // the general answer would be INVALID_ARGUMENT, which tells a producer its request was
            // wrong. Nothing was wrong with it. The right response to a full queue is to send the
            // same message again later, and a client can only do that if it is told which this is.
            ErrorCode code = switch (e.limit()) {
                case QUEUE_DEPTH -> ErrorCode.QUEUE_FULL;
                case FREE_SPACE -> ErrorCode.STORAGE_LOW;
            };
            return new Response.Error(code, e.getMessage());
        }
        if (failure instanceof IllegalStateException e) {
            String message = String.valueOf(e.getMessage());
            // The queue manager reports both "that name is taken" and "not while a transaction is
            // open" this way. They are different answers to the caller: the first means pick
            // another name, the second means try again shortly.
            ErrorCode code = message.contains("already exists")
                    ? ErrorCode.QUEUE_EXISTS
                    : ErrorCode.INVALID_ARGUMENT;
            return new Response.Error(code, message);
        }
        if (failure instanceof IOException e) {
            // The change was not made durable, so it did not happen. Said plainly, because a client
            // that retries a storage failure is doing the right thing.
            LOG.log(Level.SEVERE, "storage failure handling " + command.getClass().getSimpleName(), e);
            return new Response.Error(ErrorCode.STORAGE_FAILURE,
                    "the broker could not make this durable: " + e.getMessage());
        }
        LOG.log(Level.SEVERE, "unexpected failure handling " + command, failure);
        return new Response.Error(ErrorCode.INTERNAL_ERROR, String.valueOf(failure.getMessage()));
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

    /**
     * Opens a session, if the credentials are good.
     *
     * <p>Five refusals, in this order: no protocol version in common, a password on an unencrypted
     * connection, too many wrong ones before it, credentials that do not check out, and a broker that
     * is full. The second comes before any password is looked at on purpose — verifying one that has
     * already crossed the network in the clear would confirm to anyone listening that the one they
     * just read is the right one.
     *
     * <p>Each of them ends the connection; {@link BrokerChannelHandler} sees to that. A second
     * {@code Connect} on a session that is already open is a mistake and not a handshake: it is
     * answered, and the session goes on as it was.
     */
    private Response connect(Session session, Command.Connect connect) {
        if (session.isConnected()) {
            return new Response.Error(ErrorCode.PROTOCOL_ERROR, "this session is already connected");
        }
        OptionalInt agreed = versions.agreeWith(connect.versions());
        if (agreed.isEmpty()) {
            String refusal = "this broker speaks protocol " + versions + " and the client speaks "
                    + connect.versions() + "; "
                    + (connect.versions().oldest() > versions.newest()
                            ? "upgrade the broker, or use an older client"
                            : "upgrade the client");
            // Audited, because a client shut out by an upgrade may keep trying and say nothing
            // where anybody is looking.
            Audit.refused(session.sessionId(), session.remoteAddress(), refusal);
            return new Response.Error(ErrorCode.UNSUPPORTED_VERSION, refusal);
        }

        if (connect.credentials() instanceof Credentials.Password
                && !session.isEncrypted()
                && !security.allowPasswordsOverPlaintext()) {
            Audit.refused(session.sessionId(), session.remoteAddress(),
                    "password offered on an unencrypted connection");
            return new Response.Error(ErrorCode.TLS_REQUIRED,
                    "this broker will not accept a password on an unencrypted connection; "
                            + "connect with TLS");
        }

        Principal principal;
        try {
            principal = security.authenticate(connect.credentials(), session.remoteAddress());
        } catch (TooManyAttemptsException e) {
            // Not audited one by one: see LoginLimit, which says so once for each wait.
            return new Response.Error(ErrorCode.TOO_MANY_ATTEMPTS, e.clientMessage());
        } catch (AuthenticationException e) {
            // The specific reason goes to the audit log; the client gets the general one.
            Audit.authenticationFailed(session.sessionId(), session.remoteAddress(), e.getMessage());
            return new Response.Error(ErrorCode.AUTHENTICATION_FAILED, e.clientMessage());
        }

        // After authentication, because who is asking decides the answer: an administrator and a
        // replica are let in past the limit, and nobody is either until their credentials have
        // checked out. A client that fails authentication is therefore never told how full the
        // broker is, and never takes a place.
        if (!connections.admit(isNeverLockedOut(security, principal))) {
            Audit.refused(session.sessionId(), session.remoteAddress(),
                    "connection limit of " + connections.max() + " reached");
            return new Response.Error(ErrorCode.TOO_MANY_CONNECTIONS, connections.refusal());
        }
        session.holdConnectionSlot();

        session.markConnected(connect.clientId(), principal);
        Audit.authenticated(session.sessionId(), session.remoteAddress(), principal,
                session.isEncrypted());
        LOG.info(() -> "session " + session.sessionId() + " connected as "
                + LogText.value(session.clientId()) + " (principal "
                + LogText.value(principal.name()) + ", protocol " + agreed.getAsInt() + ")");
        return new Response.Connected(agreed.getAsInt(), session.sessionId());
    }

    /** What to do when the users have been read again. Configuration: call it before listening. */
    void whenUsersAreReloaded(Runnable action) {
        usersReloaded = Objects.requireNonNull(action, "action");
    }

    /**
     * The certificate this broker presents, or null. Configuration: call it before listening.
     */
    void presents(ServedTls certificate) {
        tls = certificate;
    }

    /**
     * Whether a caller is one the connection limit must not turn away.
     *
     * <p>An administrator, because a broker full of clients is exactly when somebody needs to
     * connect and look; and a replica, because refusing one stops the leader being able to
     * acknowledge writes at all, which is a much worse failure than one connection too many.
     *
     * <p>Only where the policy can tell them apart. Under an unrestricted policy every caller is
     * allowed everything, so every caller would qualify and the limit would limit nobody; there the
     * limit applies to all alike. Shared with the AMQP listener, so that the two ports agree on who
     * is let in.
     */
    public static boolean isNeverLockedOut(SecurityConfig security, Principal principal) {
        if (security.policy().isUnrestricted()) {
            return false;
        }
        return security.policy().isAllowed(principal, Permission.ADMIN, Protocol.BROKER_TARGET)
                || security.policy().isAllowed(principal, Permission.REPLICATE,
                        Protocol.BROKER_TARGET);
    }

    /**
     * Creates a queue.
     *
     * <p>Also needs {@link Permission#PUT} on the dead letter queue, when one is named. Without
     * that check, a caller allowed to administer {@code A.*} could point {@code A.ORDERS} at
     * {@code PAYROLL} as its dead letter queue and have the broker write messages there on their
     * behalf — an injection path that the caller never needed permission on the target for.
     */
    private Response defineQueue(Session session, Command.DefineQueue c) throws IOException {
        if (isReserved(c.queue())) {
            return reservedName(c.queue());
        }
        if (Subscription.isSubscriptionQueue(c.queue())) {
            requirePermissionByName(session, Permission.ADMIN, c.queue()); // Refused below, always.
        } else {
            requirePermission(session, Permission.ADMIN, c.queue());
        }
        if (c.deadLetterQueue() != null && !c.deadLetterQueue().isBlank()) {
            Response refusal = refuseToWriteTo(session, c.deadLetterQueue());
            if (refusal != null) {
                return refusal;
            }
        }
        manager.defineQueue(new QueueConfig(
                c.queue(),
                c.persistent(),
                c.maxRedelivery(),
                c.maxAbandoned(),
                c.deadLetterQueue(),
                Duration.ofMillis(c.visibilityTimeoutMillis())));
        // Only ever for a queue that was not there: the manager refuses a name that is taken, whatever
        // settings come with it, and that refusal changed nothing and is not logged. The settings are
        // here because they are for good, and nothing else the broker shows says what they are.
        boolean deadLetters = c.deadLetterQueue() != null && !c.deadLetterQueue().isBlank();
        Audit.administered(session.sessionId(), session.principal(), "define", c.queue(),
                "created, " + (c.persistent() ? "persistent" : "in memory")
                        + ", maxRedelivery " + c.maxRedelivery()
                        + ", maxAbandoned " + c.maxAbandoned()
                        + ", lease " + c.visibilityTimeoutMillis() + " ms, "
                        + (deadLetters ? "dead letters to " + LogText.value(c.deadLetterQueue())
                                : "no dead letter queue"));
        return new Response.Ok();
    }

    private Response put(Session session, Command.Put c) throws IOException {
        Response refusal = refusePut(session, c);
        if (refusal != null) {
            return refusal;
        }
        return new Response.PutAccepted(manager.put(c.queue(), c.body(), putOptions(c)));
    }

    /**
     * Accepts a message without holding this thread while its record is forced.
     *
     * <p>The one command that does not go through {@link #handle}, because it is the one whose cost
     * is a disk force rather than a lookup. Every guard is the same and in the same order; what
     * changes is that the answer arrives when the record is durable rather than this thread waiting
     * for it. See {@link QueueManager#putAsync}.
     *
     * <p>The guards run on the calling thread on purpose. A refusal -- not permitted, not the
     * leader, body too large -- is the client's answer immediately and has nothing to do with the
     * disk, and deferring it would make a rejected put cost more than an accepted one.
     *
     * @param applyOn where the in-memory half of the put runs once the record is on the disk
     */
    CompletableFuture<Response> putAsync(Session session, Command.Put c, Executor applyOn) {
        if (!session.isConnected()) {
            // The same check handle makes, and it has to be made here too: this is the one command
            // that does not go through handle, so without this a client could have a put evaluated
            // -- and be told which queues it may not write to -- before it had authenticated at all.
            return CompletableFuture.completedFuture(new Response.Error(ErrorCode.NOT_CONNECTED,
                    "send Connect before any other command"));
        }
        try {
            Response refusal = refusePut(session, c);
            if (refusal != null) {
                return CompletableFuture.completedFuture(refusal);
            }
            return manager.putAsync(c.queue(), c.body(), putOptions(c), applyOn)
                    .handle((id, failure) -> failure == null
                            ? new Response.PutAccepted(id)
                            : refusalFor(c, unwrap(failure)));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.completedFuture(refusalFor(c, e));
        }
    }

    /**
     * Strips the {@link CompletionException} a future wraps a failure in.
     *
     * <p>Without this every asynchronous storage failure would be reported as an
     * {@code INTERNAL_ERROR} carrying a wrapper's message, instead of the {@code STORAGE_FAILURE}
     * that tells a client to retry.
     */
    private static Throwable unwrap(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause()
                : failure;
    }

    /**
     * Checks everything a put must satisfy before anything is written, or returns null if it may go
     * ahead. Shared by the blocking and the continuation path so the two cannot drift apart.
     */
    private Response refusePut(Session session, Command.Put c) throws IOException {
        Response unwritable = refuseToWriteTo(session, c.queue());
        if (unwritable != null) {
            return unwritable;
        }
        if (c.txnId() != Command.NO_TRANSACTION && !session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        if (c.body().length > Protocol.MAX_BODY_BYTES) {
            return new Response.Error(ErrorCode.INVALID_ARGUMENT,
                    "body of " + c.body().length + " bytes exceeds the limit of "
                            + Protocol.MAX_BODY_BYTES);
        }
        // Leadership before write concern, and the order matters to the caller. A follower asked to
        // write must answer NOT_LEADER, which tells a client to go somewhere else; answering
        // NOT_REPLICATED instead would tell it to retry here, where it will be refused forever.
        requireLeadership("accept a message");
        return refuseIfUnreplicated();
    }

    /**
     * Why nothing may be put straight on a subscription's queue, whoever asks.
     *
     * <p>A message there was published to the topic, and reached every subscriber that wanted it. One
     * put there by itself would have passed the selector and the other subscribers by, and could say
     * of itself that it was published to any topic at all. Refused by the name alone, so that the
     * answer is no way to find out which subscriptions there are.
     */
    public static String notForPuts(String queue) {
        return "queues beginning with '" + Subscription.QUEUE_PREFIX + "' hold what topic"
                + " subscriptions are sent, so nothing can be put on " + queue
                + "; publish to the topic instead";
    }

    private static QueueManager.PutOptions putOptions(Command.Put c) {
        // The wait for replicas, when there is one, happens in the dispatcher: it must not block the
        // thread this is running on. A transactional put is not acknowledged as durable here anyway;
        // its commit is.
        return QueueManager.PutOptions.defaults()
                .withPriority(c.priority())
                .withProperties(c.properties())
                .withTimeToLive(Duration.ofMillis(Math.max(0, c.timeToLiveMillis())))
                .inTransaction(c.txnId());
    }

    /**
     * Publishes to a topic.
     *
     * <p>{@code PUT} on the topic, which is the same permission a producer needs for a queue and
     * names the same thing: the right to make messages appear somewhere. The topic is parsed before
     * the permission is checked only in the sense that a malformed topic cannot be authorized --
     * {@link QueueManager#publish} parses it, and a wildcard comes back as
     * {@link ErrorCode#INVALID_TOPIC}.
     */
    private Response publish(Session session, Command.Publish c) throws IOException {
        Response refusal = refusePublish(session, c);
        if (refusal != null) {
            return refusal;
        }
        return new Response.Published(
                manager.publish(c.topic(), c.body(), publishOptions(c)).delivered());
    }

    /**
     * Publishes without holding this thread while the record is forced.
     *
     * <p>The counterpart of {@link #putAsync}, for the same reason and with the same guards; see its
     * javadoc for why the refusals run on the calling thread.
     */
    CompletableFuture<Response> publishAsync(Session session, Command.Publish c, Executor applyOn) {
        if (!session.isConnected()) {
            return CompletableFuture.completedFuture(new Response.Error(ErrorCode.NOT_CONNECTED,
                    "send Connect before any other command"));
        }
        try {
            Response refusal = refusePublish(session, c);
            if (refusal != null) {
                return CompletableFuture.completedFuture(refusal);
            }
            return manager.publishAsync(c.topic(), c.body(), publishOptions(c), applyOn)
                    .handle((result, failure) -> failure == null
                            ? new Response.Published(result.delivered())
                            : refusalFor(c, unwrap(failure)));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.completedFuture(refusalFor(c, e));
        }
    }

    /**
     * Everything a publication must satisfy before anything is written, or null to go ahead.
     *
     * <p>The same checks a put makes, in the same order and for the same reasons; see
     * {@link #refusePut}. A publication is a write, so leadership and write concern apply to it
     * exactly as they do to a message addressed to one queue.
     */
    private Response refusePublish(Session session, Command.Publish c) throws IOException {
        requireTopicPermission(session, Permission.PUT, c.topic());
        if (c.txnId() != Command.NO_TRANSACTION && !session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        if (c.body().length > Protocol.MAX_BODY_BYTES) {
            return new Response.Error(ErrorCode.INVALID_ARGUMENT,
                    "body of " + c.body().length + " bytes exceeds the limit of "
                            + Protocol.MAX_BODY_BYTES);
        }
        requireLeadership("accept a publication");
        return refuseIfUnreplicated();
    }

    private static QueueManager.PutOptions publishOptions(Command.Publish c) {
        return new QueueManager.PutOptions(c.priority(), c.properties(),
                Duration.ofMillis(c.timeToLiveMillis()), c.txnId(), null);
    }

    /**
     * Creates a subscription and tells the client which queue to get from.
     *
     * <p>{@code CONSUME} on every topic the filter takes in, not on the queue the broker is about to
     * make: see {@link #lacksOnQueue}. The subscription it gets is readable with the ordinary get.
     *
     * <p>Creating the same subscription twice is not an error when the second request asks for the
     * same thing. A client that reconnects and re-subscribes is the normal case -- JMS's durable
     * subscriber does exactly that on every connect -- and refusing it would make every reconnection
     * a two-step dance. Asking for a <em>different</em> filter or selector under a name that is
     * already taken is refused, because that is either a mistake or two subscribers colliding. What
     * the name is taken by is for those to know who could have subscribed to that themselves.
     */
    private Response subscribe(Session session, Command.Subscribe c) throws IOException {
        requireTopicPermission(session, Permission.CONSUME, c.topicFilter());
        TopicFilter filter;
        try {
            filter = TopicFilter.parse(c.topicFilter());
        } catch (TopicException e) {
            return new Response.Error(ErrorCode.INVALID_TOPIC, e.getMessage());
        }
        try {
            Selector.parse(c.selector());
        } catch (SelectorException e) {
            return new Response.Error(ErrorCode.INVALID_SELECTOR, e.getMessage());
        }
        Subscription wanted = new Subscription(c.name(), filter, c.selector(), c.durable());
        Optional<Subscription> existing = manager.subscription(c.name());
        if (existing.isPresent()) {
            Subscription already = existing.get();
            String lacking = already.equals(wanted) ? null : security.policy().lacksOnTopics(
                    session.principal(), Permission.CONSUME, already.filter().text());
            if (lacking != null) {
                Audit.denied(session.sessionId(), session.principal(), Permission.CONSUME, lacking);
                return new Response.Error(ErrorCode.SUBSCRIPTION_ERROR, "the subscription name "
                        + c.name() + " is taken; use another name");
            }
            if (!already.equals(wanted)) {
                return new Response.Error(ErrorCode.SUBSCRIPTION_ERROR,
                        "subscription " + c.name() + " already exists on " + already.filter().text()
                                + (already.hasSelector()
                                        ? " with selector " + already.selector() : "")
                                + (already.durable() ? " and is durable" : " and is not durable")
                                + ", which is not what was asked for; unsubscribe first, or use"
                                + " another name");
            }
            return new Response.Subscribed(c.name(), already.queueName());
        }
        manager.createSubscription(wanted);
        return new Response.Subscribed(c.name(), wanted.queueName());
    }

    /**
     * Removes a subscription, which is JMS's unsubscribe.
     *
     * <p>The one command that has to look before it can check, because there is no topic to authorize
     * against for a subscription that is not there. So a caller that may not remove the one it names
     * is told what it would be told if there were none. The name is often a client id, and the
     * difference between the two answers would be a way to find out whose there are.
     */
    private Response unsubscribe(Session session, Command.Unsubscribe c) throws IOException {
        Optional<Subscription> existing = manager.subscription(c.name());
        String lacking = existing.isEmpty() ? null : security.policy().lacksOnTopics(
                session.principal(), Permission.CONSUME, existing.get().filter().text());
        if (lacking != null) {
            Audit.denied(session.sessionId(), session.principal(), Permission.CONSUME, lacking);
        }
        if (existing.isEmpty() || lacking != null) {
            return new Response.Error(ErrorCode.SUBSCRIPTION_ERROR,
                    "no such subscription: " + c.name());
        }
        manager.deleteSubscription(c.name());
        return new Response.Ok();
    }

    /**
     * Why a get that is prepared to wait may not be made at all, or null if it may.
     *
     * <p>Asked before it is parked, because a parked one is only looked at when its turn comes. One
     * behind a consumer that is waiting already would hear nothing until its time was up, which told
     * somebody with no right to the queue that there is one and that it is being read.
     */
    Response refuseGet(Session session, Command.Get c) {
        return lacksOnQueue(security, manager, session.principal(), Permission.CONSUME, c.queue())
                == null ? null : handle(session, c);
    }

    private Response get(Session session, Command.Get c) throws IOException {
        HiddenQueueException hidden = null;
        try {
            requirePermission(session, Permission.CONSUME, c.queue());
        } catch (HiddenQueueException e) {
            hidden = e; // Thrown where take would find that there is no such queue.
        }
        Selector selector;
        try {
            selector = selector(c.selector());
        } catch (SelectorException e) {
            // Answered to this client rather than thrown. The text says where in the selector the
            // trouble is, which is the only thing anybody can act on, and the code is the one JMS
            // turns into InvalidSelectorException.
            return new Response.Error(ErrorCode.INVALID_SELECTOR, e.getMessage());
        }
        if (hidden != null) {
            requireLeadership("deliver a message");
            throw hidden;
        }
        Optional<QueueManager.Delivery> taken = manager.take(c.queue(), selector);
        if (taken.isEmpty()) {
            return new Response.NoMessage();
        }
        Message delivered = taken.get().message();
        session.addLease(new Leased(c.queue(), delivered.id(), taken.get().lease()));
        return new Response.Delivered(
                delivered.id(),
                delivered.queue(),
                delivered.priority(),
                delivered.enqueueTime(),
                delivered.expiryTime(),
                delivered.redeliveryCount(),
                delivered.abandonedCount(),
                delivered.properties(),
                delivered.body());
    }

    /**
     * Compiles a selector, reusing the last few.
     *
     * <p>Synchronized on the cache itself: gets arrive on several connection threads at once, and
     * the cache is a plain LinkedHashMap whose access order is mutated by a read. The critical
     * section is a map lookup, or a parse on a miss -- both far shorter than the delivery that
     * follows, which takes the queue manager's lock.
     */
    private Selector selector(String text) {
        synchronized (selectors) {
            return selectors.get(text);
        }
    }

    private Response acknowledge(Session session, Command.Ack c) throws IOException {
        // Read once, here and everywhere a delivery is settled, and used for the check, the write and
        // the record of it. A get that waited can add a later one from another thread meanwhile.
        Optional<Leased> held = session.leaseOn(c.queue(), c.messageId());
        Response refusal = refuseAck(session, c, held);
        if (refusal != null) {
            return refusal;
        }
        boolean applied = manager.acknowledge(held.orElseThrow(), c.txnId());
        return recordAck(session, c, held.orElseThrow(), applied);
    }

    /**
     * Returns a message that was taken for a get which had just stopped waiting.
     *
     * <p>Released, not refused or abandoned: it was never sent, so nobody has failed at it. On behalf
     * of the session it was taken for, which is who holds it, and without asking what that session may
     * do. The broker is finishing work it started.
     */
    void takeBackUnsent(Session session, String queue, long messageId) throws IOException {
        Optional<Leased> held = session.leaseOn(queue, messageId);
        if (held.isPresent()) {
            session.removeLease(held.get());
            manager.release(held.get());
        }
    }

    /**
     * Acknowledges a message without holding this thread while the record is forced.
     *
     * <p>Consuming pays a force per message exactly as producing does, so an acknowledgement held a
     * broker thread at the disk in the same way a put did. See {@link QueueManager#acknowledgeAsync}.
     *
     * <p>The session's own records are updated here, on the calling thread, before the wait --
     * never in the continuation. Two things depend on that. A connection's commands take effect in
     * the order the client sent them, which is what lets a client acknowledge and then commit
     * without waiting in between; and the lease bookkeeping stays on the one thread the connection
     * is pinned to, which is what makes it safe without a lock. Both would be lost if this ran
     * later, on whichever thread the disk released.
     *
     * <p>So the records move before the record is down. If the force then fails the client is told
     * so and this broker's log is finished, which is the only case where the two disagree; what the
     * acknowledgement actually did is settled on recovery by the log, not by anything held here.
     *
     * @param applyOn where the in-memory half runs once the record is on the disk
     */
    CompletableFuture<Response> acknowledgeAsync(Session session, Command.Ack c, Executor applyOn) {
        if (!session.isConnected()) {
            // The check handle makes, repeated for the same reason it is repeated in putAsync: this
            // command no longer goes through handle.
            return CompletableFuture.completedFuture(new Response.Error(ErrorCode.NOT_CONNECTED,
                    "send Connect before any other command"));
        }
        try {
            Optional<Leased> held = session.leaseOn(c.queue(), c.messageId());
            Response refusal = refuseAck(session, c, held);
            if (refusal != null) {
                return CompletableFuture.completedFuture(refusal);
            }
            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(held.orElseThrow(), c.txnId(), applyOn);
            // A refused acknowledgement wrote nothing, so its wait is already over and this returns
            // the refusal immediately; there is no second case to write here.
            Response recorded = recordAck(session, c, held.orElseThrow(), ack.accepted());
            return ack.durable().handle((ignored, failure) -> failure == null
                    ? recorded
                    : refusalFor(c, unwrap(failure)));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.completedFuture(refusalFor(c, e));
        }
    }

    /**
     * Checks everything an acknowledgement must satisfy before anything is written, or returns null
     * if it may go ahead. Shared by the blocking and the continuation path so the two cannot drift.
     */
    private Response refuseAck(Session session, Command.Ack c, Optional<Leased> held) {
        requireToSettle(session, c.queue(), held);
        if (c.txnId() != Command.NO_TRANSACTION && !session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        if (held.isEmpty()) {
            return notYourLease(c.queue(), c.messageId());
        }
        return null;
    }

    /**
     * Moves the session's lease records to match what the acknowledgement decided, and gives the
     * answer that goes with it. Shared by both paths for the same reason {@link #refuseAck} is.
     */
    private Response recordAck(Session session, Command.Ack c, Leased held, boolean applied) {
        if (!applied) {
            session.removeLease(held);
            return notYourLease(c.queue(), c.messageId());
        }
        if (c.txnId() == Command.NO_TRANSACTION) {
            session.removeLease(held);
        } else {
            // Still held until the transaction resolves, so the lease is remembered against it.
            session.addTransactionalAck(c.txnId(), held);
        }
        return new Response.Ok();
    }

    private Response negativeAcknowledge(Session session, Command.Nack c) throws IOException {
        Optional<Leased> held = session.leaseOn(c.queue(), c.messageId());
        Response refusal = refuseNack(session, c, held);
        if (refusal != null) {
            return refusal;
        }
        boolean applied = manager.negativeAcknowledge(held.orElseThrow());
        return recordNack(session, c, held.orElseThrow(), applied);
    }

    /**
     * Returns a message without holding this thread while its redelivery record is forced.
     *
     * <p>The same shape as {@link #acknowledgeAsync}, and the same reason: a nack costs a force per
     * message, so a consumer reporting failures one at a time held a broker thread at the disk for
     * each one. What is written is the backout count, and the message goes back on the queue only
     * once that is down -- a redelivery that lost its count would be retried past its limit.
     *
     * <p>The session's lease records move here, on the calling thread, before the wait. A
     * {@code Release} pipelined behind a nack must not be allowed to hand back a message whose
     * return is already on the disk, and that is only true if the lease is gone before anything
     * waits. See {@link #acknowledgeAsync} for the rest of that argument; it is the same one.
     *
     * @param applyOn where the in-memory half runs once the record is on the disk
     */
    CompletableFuture<Response> negativeAcknowledgeAsync(Session session, Command.Nack c,
                                                        Executor applyOn) {
        if (!session.isConnected()) {
            // The check handle makes, repeated because this command no longer goes through handle.
            return CompletableFuture.completedFuture(new Response.Error(ErrorCode.NOT_CONNECTED,
                    "send Connect before any other command"));
        }
        try {
            Optional<Leased> held = session.leaseOn(c.queue(), c.messageId());
            Response refusal = refuseNack(session, c, held);
            if (refusal != null) {
                return CompletableFuture.completedFuture(refusal);
            }
            QueueManager.Returned returned =
                    manager.negativeAcknowledgeAsync(held.orElseThrow(), applyOn);
            Response recorded = recordNack(session, c, held.orElseThrow(), returned.returned());
            return returned.durable().handle((ignored, failure) -> failure == null
                    ? recorded
                    : refusalFor(c, unwrap(failure)));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.completedFuture(refusalFor(c, e));
        }
    }

    /** What a nack must satisfy before anything is written, or null if it may go ahead. */
    private Response refuseNack(Session session, Command.Nack c, Optional<Leased> held) {
        requireToSettle(session, c.queue(), held);
        return held.isEmpty() ? notYourLease(c.queue(), c.messageId()) : null;
    }

    /** Gives up the session's lease and says what the return decided. Shared by both paths. */
    private Response recordNack(Session session, Command.Nack c, Leased held, boolean applied) {
        session.removeLease(held);
        return applied ? new Response.Ok() : notYourLease(c.queue(), c.messageId());
    }

    private Response release(Session session, Command.Release c) throws IOException {
        Optional<Leased> held = session.leaseOn(c.queue(), c.messageId());
        requireToSettle(session, c.queue(), held);
        if (held.isEmpty()) {
            return notYourLease(c.queue(), c.messageId());
        }
        boolean applied = manager.release(held.get());
        session.removeLease(held.get());
        return applied ? new Response.Ok() : notYourLease(c.queue(), c.messageId());
    }

    private Response beginTransaction(Session session) {
        long txnId = manager.beginTransaction();
        session.addTransaction(txnId);
        return new Response.TransactionBegun(txnId);
    }

    private Response commit(Session session, Command.CommitTransaction c) throws IOException {
        Response refusal = refuseCommit(session, c);
        if (refusal != null) {
            return refusal;
        }
        manager.commit(c.txnId());
        session.removeTransaction(c.txnId());
        return new Response.Ok();
    }

    /**
     * Commits without holding this thread while the commit record is forced.
     *
     * <p>The most expensive force a client can ask for, because a transaction's whole outcome turns
     * on it: every put in it becomes visible and every acknowledgement in it takes effect at the
     * instant that one record is down. A transactional producer therefore spent a broker thread at
     * the disk once per batch. See {@link QueueManager#commitAsync}.
     *
     * <p>The transaction leaves the session here rather than in the continuation, for the reasons
     * set out on {@link #acknowledgeAsync}. It also closes the window the other way round: between
     * the commit record being logged and being applied the queue manager still holds the
     * transaction, and a client that sent another command against it in that gap is told it is gone
     * -- which it is, as far as that client is concerned -- instead of being allowed to add to a
     * transaction whose fate is already written.
     */
    CompletableFuture<Response> commitAsync(Session session, Command.CommitTransaction c,
                                            Executor applyOn) {
        if (!session.isConnected()) {
            return CompletableFuture.completedFuture(new Response.Error(ErrorCode.NOT_CONNECTED,
                    "send Connect before any other command"));
        }
        try {
            Response refusal = refuseCommit(session, c);
            if (refusal != null) {
                return CompletableFuture.completedFuture(refusal);
            }
            CompletableFuture<Void> durable = manager.commitAsync(c.txnId(), applyOn);
            session.removeTransaction(c.txnId());
            return durable.handle((ignored, failure) -> failure == null
                    ? new Response.Ok()
                    : refusalFor(c, unwrap(failure)));
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.completedFuture(refusalFor(c, e));
        }
    }

    /**
     * Checks everything a commit must satisfy before the commit record is written, or returns null
     * if it may go ahead. Shared by the blocking and the continuation path so the two cannot drift.
     */
    private Response refuseCommit(Session session, Command.CommitTransaction c) {
        if (!session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        // Leadership before write concern, in that order and for the reason given in refusePut.
        requireLeadership("commit a transaction");
        return refuseIfUnreplicated();
    }

    private Response rollback(Session session, Command.RollbackTransaction c) throws IOException {
        if (!session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        manager.rollback(c.txnId());
        session.removeTransaction(c.txnId());
        return new Response.Ok();
    }

    /**
     * Prepares this session's transaction under a transaction manager's branch name.
     *
     * <p>Authorized exactly as a commit is -- the session must own the transaction -- because
     * preparing is something a client does to its own work. The rights needed to resolve somebody
     * else's branch are a separate question, answered in {@link #resolvePrepared}.
     *
     * <p>The transaction leaves the session on success, which is the point easiest to get wrong. A
     * departing session has every transaction it owns rolled back, and a prepared one must survive
     * its client going away -- that is the whole promise. Its acknowledged messages leave the
     * session's lease set with it: the broker is holding them now, reserved, and the session has no
     * further claim on them.
     *
     * <p>If one of them has gone to another consumer the broker cannot promise anything, and rolls the
     * transaction back as it says so. A client that asked to prepare has given the transaction up, and
     * one left open here would last as long as its connection.
     */
    private Response prepare(Session session, Command.PrepareTransaction c) throws IOException {
        if (!session.ownsTransaction(c.txnId())) {
            return notYourTransaction(c.txnId());
        }
        // Leadership before write concern, in that order and for the reason given in refusePut.
        requireLeadership("prepare a transaction");
        Response unreplicated = refuseIfUnreplicated();
        if (unreplicated != null) {
            return unreplicated;
        }
        try {
            manager.prepare(c.txnId(), c.xid());
        } catch (LeaseLostException e) {
            manager.rollback(c.txnId());
            session.removeTransaction(c.txnId());
            return new Response.Error(ErrorCode.LEASE_LAPSED,
                    e.getMessage() + "; it has been rolled back");
        } catch (BranchTakenException e) {
            // The client is told that the branch is taken and not by which transaction.
            Audit.refused(session.sessionId(), session.remoteAddress(), "transaction " + c.txnId()
                    + " cannot be prepared as branch " + c.xid().canonical()
                    + ": transaction " + e.holder() + " is");
            throw e;
        }
        session.removeTransaction(c.txnId());
        session.addPreparedBranch(c.xid(), c.txnId());
        Audit.administered(session.sessionId(), session.principal(), "prepare",
                Protocol.BROKER_TARGET, "branch " + c.xid().canonical());
        return new Response.Ok();
    }

    private Response commitPrepared(Session session, Command.CommitPrepared c) throws IOException {
        return resolvePrepared(session, c.xid(), true);
    }

    private Response rollbackPrepared(Session session, Command.RollbackPrepared c)
            throws IOException {
        return resolvePrepared(session, c.xid(), false);
    }

    /**
     * Commits or rolls back a branch, whoever prepared it.
     *
     * <h2>Who may do this</h2>
     *
     * <p>The session that prepared the branch, with no further rights: that is the ordinary case,
     * the second half of a distributed transaction a client is in the middle of, and requiring
     * privileges for it would make two-phase commit an administrator's feature rather than an
     * application's.
     *
     * <p>Anybody else needs {@code admin} on the broker, because resolving a branch this connection
     * did not prepare is recovery -- a transaction manager coming back after its own crash, or an
     * operator unblocking a queue by hand. Both decide the fate of work that belongs to somebody
     * else, and both are done by a principal that was given the broker to look after.
     *
     * <p>A branch identifier is used again once the branch is resolved, and that may have been done by
     * somebody else without this session hearing of it. What it prepared is therefore known by the
     * transaction and not by the identifier alone, or it could decide the next one of that name.
     *
     * <p>Audited either way, with the branch named, because the one question asked after a
     * distributed transaction goes wrong is who decided what and when.
     */
    private Response resolvePrepared(Session session, Xid xid, boolean commit) throws IOException {
        long here = manager.preparedAs(xid);
        if (here == 0 ? !session.preparedBranch(xid) : !session.preparedBranch(xid, here)) {
            requirePermission(session, Permission.ADMIN, Protocol.BROKER_TARGET);
        }
        requireLeadership(commit ? "commit a prepared transaction"
                : "roll back a prepared transaction");
        // A rollback as well, unlike that of an ordinary transaction. One of those is rolled back by
        // whoever leads next whether or not it hears of it, and a prepared one is in doubt again, with
        // its messages out of reach and a transaction manager that has forgotten it.
        Response unreplicated = refuseIfUnreplicated();
        if (unreplicated != null) {
            return unreplicated;
        }
        if (commit) {
            manager.commitPrepared(xid, here);
        } else {
            manager.rollbackPrepared(xid, here);
        }
        // The session keeps its claim on the branch. This is not yet the answer: the replicas may be too
        // slow, and the client is then told to ask again, which it can only do with the claim. The
        // dispatcher takes it away with the answer that ends the matter.
        Audit.administered(session.sessionId(), session.principal(),
                commit ? "commit-prepared" : "rollback-prepared",
                Protocol.BROKER_TARGET, "branch " + xid.canonical());
        return new Response.Ok();
    }

    /**
     * Lists the branches in doubt: XA's {@code recover}.
     *
     * <p>Requires {@code admin} on the broker even though it only reads. A branch identifier names a
     * distributed transaction somebody else is in the middle of, and the list of them is a list of
     * what is currently stuck -- neither of which is any client's business. A transaction manager
     * recovering from its own crash is an operational principal and has the rights.
     *
     * <p>What it says is acted on, so the dispatcher holds it until the replicas have the same.
     */
    private Response preparedTransactions(Session session) {
        requirePermission(session, Permission.ADMIN, Protocol.BROKER_TARGET);
        return new Response.PreparedTransactions(manager.preparedTransactions());
    }

    /**
     * Reports one queue's statistics, or every queue the caller may see.
     *
     * <p>Asking about one queue without permission is refused. Asking about all of them is
     * <em>filtered</em>, not refused: "show me what I can see" is a reasonable request from a caller
     * with narrow permissions, and answering it with an error would make a restricted client
     * unusable. What it must never do is name a queue the caller has no business knowing exists,
     * which is why the filter is on the same permission as the single-queue form.
     */
    /**
     * Lists the subscriptions the caller is allowed to see.
     *
     * <p>Filtered rather than refused, which is the same choice the queue listing makes: a principal
     * that may browse two topics out of ten gets two rows, not a 403. A listing that refuses outright
     * tells a caller only that somebody else has subscriptions, and an operator with partial rights
     * still has a job to do.
     *
     * <p>The check is {@link Permission#BROWSE} on the <em>topic filter</em>, not on the backing
     * queue. Authorizing against {@code RelayMQ.SUB.<name>} would mean every policy naming an
     * internal queue, and would let a principal that happens to hold a rule matching that prefix
     * enumerate subscriptions on topics it cannot read.
     */
    private Response subscriptionStats(Session session) {
        List<Response.SubscriptionInfo> visible = new ArrayList<>();
        for (Subscription subscription : manager.subscriptions()) {
            if (security.policy().lacksOnTopics(session.principal(), Permission.BROWSE,
                    subscription.filter().text()) != null) {
                continue;
            }
            QueueManager.QueueStats stats =
                    manager.queueStats(subscription.queueName()).orElse(null);
            visible.add(new Response.SubscriptionInfo(
                    subscription.name(),
                    subscription.filter().text(),
                    subscription.selector(),
                    subscription.durable(),
                    subscription.queueName(),
                    stats == null ? 0 : stats.depth(),
                    stats == null ? 0 : stats.inFlight()));
        }
        return new Response.Subscriptions(visible);
    }

    private Response queueStats(Session session, Command.QueueStats c) {
        if (!c.isForAllQueues()) {
            requirePermission(session, Permission.BROWSE, c.queue());
        }
        List<QueueManager.QueueStats> stats = c.isForAllQueues()
                ? manager.allQueueStats().stream()
                        .filter(stat -> lacksOnQueue(security, manager, session.principal(),
                                Permission.BROWSE, stat.name()) == null)
                        .toList()
                : manager.queueStats(c.queue()).map(List::of).orElse(List.of());

        if (!c.isForAllQueues() && stats.isEmpty()) {
            return new Response.Error(ErrorCode.UNKNOWN_QUEUE, "no such queue: " + c.queue());
        }
        List<Response.QueueDepth> depths = new ArrayList<>(stats.size());
        for (QueueManager.QueueStats stat : stats) {
            depths.add(new Response.QueueDepth(stat.name(), stat.persistent(), stat.depth(),
                    stat.inFlight(), stat.held(), stat.inDoubt(),
                    stat.totalEnqueued(), stat.totalAcknowledged()));
        }
        return new Response.Stats(depths);
    }

    /**
     * Discards a queue's contents.
     *
     * <p>Needs {@link Permission#ADMIN}, not {@code CONSUME}. A consumer is trusted to take messages
     * and deal with them; throwing the queue away is a different act, and an application granted
     * consume rights so it can do its job should not be one bug away from emptying the queue.
     */
    private Response purgeQueue(Session session, Command.PurgeQueue c) throws IOException {
        requireRightTo(session, Permission.ADMIN, c.queue(), "purge a queue");
        int removed = manager.purgeQueue(c.queue());
        Audit.administered(session.sessionId(), session.principal(), "purge", c.queue(),
                removed + " message(s)");
        // The leases this session was holding on that queue are gone with the messages.
        session.forgetLeases(c.queue());
        return new Response.Purged(removed);
    }

    /** A broker that is not leading says so before it says whether there is such a queue. */
    private void requireRightTo(Session session, Permission permission, String queue,
                                String operation) {
        try {
            requirePermission(session, permission, queue);
        } catch (HiddenQueueException e) {
            requireLeadership(operation);
            throw e;
        }
    }

    private Response deleteQueue(Session session, Command.DeleteQueue c) throws IOException {
        requireRightTo(session, Permission.ADMIN, c.queue(), "delete a queue");
        int removed = manager.deleteQueue(c.queue());
        Audit.administered(session.sessionId(), session.principal(), "delete", c.queue(),
                removed + " message(s)");
        session.forgetLeases(c.queue());
        return new Response.Purged(removed);
    }

    /**
     * Moves messages off a dead letter queue.
     *
     * <p>Needs {@link Permission#ADMIN} on that queue, as a purge does, and {@link Permission#PUT} on
     * every queue a message goes to. Messages from a queue the caller may not write to are left where
     * they are and counted, and the rest are moved: one dead letter queue serves many queues, and the
     * administrator of some of those has no business with the others.
     *
     * <p>To a queue the caller names it needs {@link Permission#CONSUME} on the dead letter queue as
     * well. Back where it came from, a message can be read by whoever could read it before. On a queue
     * of the caller's choosing it can be read by the caller.
     */
    private Response requeue(Session session, Command.Requeue c) throws IOException {
        String operation = "requeue messages";
        requireRightTo(session, Permission.ADMIN, c.queue(), operation);
        String target = c.target().isBlank() ? null : c.target();
        if (target != null) {
            requireRightTo(session, Permission.CONSUME, c.queue(), operation);
            Response refusal = refuseToWriteTo(session, target);
            if (refusal != null) {
                return refusal;
            }
        }
        if (c.max() < 1) {
            return new Response.Error(ErrorCode.INVALID_ARGUMENT,
                    "the most messages to requeue has to be at least 1, not " + c.max());
        }
        QueueManager.Requeued done = manager.requeue(c.queue(), target, c.max(), c.after(),
                origin -> mayWriteBack(session, origin));
        Audit.administered(session.sessionId(), session.principal(), "requeue", c.queue(),
                done.moved() + " message(s) to " + (target == null ? "where they came from" : target));
        return new Response.Requeued(done.moved(), done.waiting(), done.inFlight(),
                done.noSource(), done.noQueue(), done.refused(), done.full(), done.faulty(),
                done.next());
    }

    /** Whether a caller may have messages put back on the queue they came from, which nobody named. */
    private boolean mayWriteBack(Session session, String origin) {
        if (security.policy().isAllowed(session.principal(), Permission.PUT, origin)) {
            return true;
        }
        Audit.denied(session.sessionId(), session.principal(), Permission.PUT, origin);
        return false;
    }

    /**
     * Reports what the broker as a whole is doing.
     *
     * <p>Guarded by {@link Permission#BROWSE} on {@link Protocol#BROKER_TARGET} rather than being
     * open to anyone connected. The totals say how much traffic the broker is carrying and how much
     * of its log is live, which is more than a client with rights to one queue has any business
     * knowing.
     */
    private Response brokerInfo(Session session) throws IOException {
        requirePermission(session, Permission.BROWSE, Protocol.BROKER_TARGET);
        List<QueueManager.QueueStats> stats = manager.allQueueStats();
        long depth = 0;
        long inFlight = 0;
        for (QueueManager.QueueStats stat : stats) {
            depth += stat.depth();
            inFlight += stat.inFlight();
        }
        QueueManager.LogStats log = manager.logStats();
        QueueManager.BodyCacheStats cache = manager.bodyCacheStats();
        return new Response.BrokerInfo(
                BrokerVersion.VERSION,
                versions.newest(),
                metrics.uptimeMillis(),
                stats.size(),
                depth,
                inFlight,
                log.openTransactions(),
                metrics.parkedRequests(),
                log.segments(),
                log.bytes(),
                log.nextSequence(),
                log.liveMessages(),
                log.unsettledDeliveries(),
                cache.bytes(),
                cache.maxBytes(),
                cache.hits(),
                cache.misses(),
                security.isEncrypted(),
                security.authenticator().requiresCredentials(),
                versions.oldest(),
                manager.logFormat());
    }

    private Response pruneLog(Session session) throws IOException {
        requirePermission(session, Permission.ADMIN, Protocol.BROKER_TARGET);
        QueueManager.PruneReport report = manager.pruneLog();
        Audit.administered(session.sessionId(), session.principal(), "prune",
                Protocol.BROKER_TARGET, report.segmentsRemoved() + " segment(s), "
                        + report.bytesReclaimed() + " byte(s)");
        return new Response.Pruned(report.horizonSequence(), report.segmentsRemoved(),
                report.bytesReclaimed(), report.segmentsRemaining(), report.bytesRemaining());
    }

    /**
     * Re-reads the user and policy files, and then the certificate.
     *
     * <p>The new policy applies to every request from now on, those of sessions already open included.
     * An AMQP client makes no requests, only messages down a link that was attached once, so that
     * listener asks again at each of those.
     *
     * <p>A connection whose user's line has gone from the user file, or says something else now, is
     * closed: it was let in on the strength of what that line said. Every other one stays up, or
     * changing one user would disconnect the clients of all of them. See
     * {@link com.relaymq.server.security.Authenticator#isCurrent}.
     *
     * <p>A new certificate is for connections made from now on. It is read whatever became of the two
     * files, and they are in force whatever becomes of it.
     */
    private Response reloadSecurity(Session session) {
        requirePermission(session, Permission.ADMIN, Protocol.BROKER_TARGET);
        SecurityConfig.ReloadReport report = null;
        List<String> done = new ArrayList<>();
        List<String> refused = new ArrayList<>();
        try {
            report = security.reload();
            done.add(report.users() < 0 ? "no user file" : report.users() + " user(s)");
            done.add(report.rules() < 0 ? "no policy file" : report.rules() + " rule(s)");
        } catch (IOException e) {
            // Not a storage failure: almost always a file the operator has just edited and got
            // wrong, and the message names the file and the line. Reported as a bad argument so the
            // answer reads as "fix this line", and logged as a warning rather than as a fault,
            // because nothing broke — the policy that was in force still is.
            LOG.log(Level.WARNING, "security reload refused: " + e.getMessage());
            Audit.refused(session.sessionId(), session.remoteAddress(),
                    "security reload failed: " + e.getMessage());
            refused.add("a security file could not be reloaded, and what was in force from it still is: "
                    + e.getMessage());
        } finally {
            // Whatever came of it. The user file is read first, so a mistake in the policy leaves the
            // new users in force.
            usersReloaded.run();
        }
        ServedTls certificate = tls;
        if (certificate != null) {
            try {
                done.add(certificate.reload());
            } catch (IllegalArgumentException e) {
                LOG.log(Level.WARNING, "certificate reload refused: " + e.getMessage());
                Audit.refused(session.sessionId(), session.remoteAddress(),
                        "certificate reload failed: " + e.getMessage());
                refused.add("the certificate could not be reloaded, and the one that was in use still"
                        + " is: " + e.getMessage());
            }
        } else if (report != null && !report.reloadedAnything()) {
            return new Response.Error(ErrorCode.INVALID_ARGUMENT,
                    "this broker has no user or policy file to reload; its security is configured "
                            + "in code and can only be changed by restarting it");
        }
        if (!done.isEmpty()) {
            Audit.administered(session.sessionId(), session.principal(), "reload-security",
                    Protocol.BROKER_TARGET, String.join(", ", done));
        }
        if (!refused.isEmpty()) {
            return new Response.Error(ErrorCode.INVALID_ARGUMENT, String.join("; and ", refused)
                    + (done.isEmpty() ? "" : "; reloaded: " + String.join(", ", done)));
        }
        return new Response.Ok();
    }

    /**
     * Ships log records to a replica.
     *
     * <p>Needs {@link Permission#REPLICATE} on {@link Protocol#BROKER_TARGET}, which is the broadest
     * read this broker grants: the log holds every message body that has passed through it, so a
     * caller who can fetch records can read every queue regardless of the queue permissions they
     * hold. That is why {@code replicate} is a permission of its own and is not implied by
     * {@code admin}.
     *
     * <p>The caller's {@code fromSequence} is taken as an acknowledgement of everything below it, so
     * answering the fetch and recording the position are the same act and cannot disagree.
     */
    private Response fetchRecords(Session session, Command.FetchRecords c) throws IOException {
        requirePermission(session, Permission.REPLICATE, Protocol.BROKER_TARGET);
        replication.standDownIfSuperseded(c.replicaId(), c.epoch());
        requireLeadership("serve a replica");

        // Before anything below, because everything below is something a replica acts on: a reseed or
        // a mismatch has it throw its own records away, a batch has it store ours, and a recorded
        // position counts it towards a write. A replica that cannot read this log must do none of
        // them. It would not notice for itself: a record with a field it does not know is read short,
        // stored and acknowledged.
        if (c.logFormat() < manager.logFormat()) {
            String refusal = "this leader writes log format " + manager.logFormat() + " and replica '"
                    + c.replicaId() + "' reads up to " + c.logFormat() + "; it has been sent nothing "
                    + "and has discarded nothing. Upgrade it and it will catch up";
            if (replication.registry().refuse(c.replicaId(), refusal)) {
                LOG.warning(refusal);
            }
            return new Response.Error(ErrorCode.LOG_FORMAT_UNSUPPORTED, refusal);
        }

        long leading = manager.epoch();
        long oldest = manager.oldestSequence();
        if (c.fromSequence() < oldest) {
            // The records this replica wants have been pruned. Serving it what is left would file
            // those records under the wrong sequences, so it is sent back to the start of this log
            // instead: everything that survived a prune describes the whole world, because pruning
            // re-states the epoch, the membership and the queue definitions before it deletes
            // anything. The replica empties itself, renumbers to this base, and fetches from here.
            //
            // Its position is not counted towards any write in the meantime. A replica that has to
            // be reseeded holds none of what this log holds, whatever its sequence number says.
            replication.registry().resetPosition(c.replicaId(), oldest);
            return reseed(c.replicaId(), oldest);
        }

        // The agreement check, before a single record is shipped. Two logs of the same length written
        // under different leaderships are different logs, so the replica states the epoch it holds
        // below the position it wants and nothing moves until that matches.
        //
        // A replica that says which epoch it is in is one that also understands being told to discard
        // the whole of one; 0.1.x does neither.
        QueueManager.Agreement agreement = manager.reconcile(c.fromSequence(), c.lastEpoch(),
                c.lastLeader(), c.epoch() > 0);
        long resumeFrom = agreement.resumeFrom();
        if (resumeFrom < 0) {
            // This leader cannot say what epoch that position holds, so it cannot tell agreement
            // from divergence there -- the records that said were pruned, and the floor it wrote
            // instead covers only the position its own log begins at. Guessing would be the one
            // mistake replication cannot make, so the replica starts again from this log's base,
            // which is the lowest position this leader can still vouch for.
            replication.registry().resetPosition(c.replicaId(), oldest);
            return reseed(c.replicaId(), oldest);
        }
        if (resumeFrom != c.fromSequence()) {
            // Its position is not counted towards any write: a replica that disagrees with this log
            // does not hold what this log holds, whatever its sequence number says. Nor is it known
            // to hold everything below the position it is sent back to: that is only where to ask
            // about next, and for a replica that held more than this log it is the very end of it,
            // where every write now waiting would have counted as replicated. What it holds it says
            // with the first fetch the two agree on.
            replication.registry().resetPosition(c.replicaId(), oldest);
            return new Response.LogMismatch(manager.epoch(), resumeFrom, manager.nextSequence(),
                    agreement.discardEpoch());
        }

        replication.recordFetch(c.replicaId(), c.fromSequence());

        // Capped in number too, because each record costs the answer four bytes beyond its own and
        // the room left for that is not endless.
        List<byte[]> records = manager.readReplicationRecords(c.fromSequence(),
                Math.min(c.maxRecords(), Protocol.MAX_FETCH_RECORDS), Protocol.MAX_BODY_BYTES);
        // Read holding nothing, so this broker may have been voted out since the two logs were found
        // to agree, and have cut its own back and gone on with somebody else's records. Those would
        // follow on from what this replica holds only by accident. A log is cut back by followers
        // alone, and a broker that leads again does so in a later epoch, so if it still leads in the
        // same one then nothing moved. If not it is sent nothing, and asks again from the top.
        if (!manager.leadsEpoch(leading)) {
            requireLeadership("serve a replica");
            records = List.of();
        }
        // Answers with what there is, which may be nothing. Holding a caught-up replica's request
        // open until the log grows is the dispatcher's job, for the same reason a waiting Get is: it
        // must not be done by blocking the thread this is running on. Under the epoch they were read
        // in: a later one, learned of since, would have a replica take them as its new leader's.
        return new Response.Records(leading, c.fromSequence(), manager.nextSequence(),
                records);
    }

    /** Tells a replica to empty itself and start again at this log's oldest surviving record. */
    private Response reseed(String replicaId, long base) {
        long baseEpoch = manager.epochAt(base);
        if (baseEpoch == 0) {
            // Nothing says what epoch this log begins in, so there is no floor to hand over, and a
            // replica told to adopt epoch zero would hold a log it could never be checked against.
            // Only reachable on a log pruned by a build that did not write the floor down.
            return new Response.Error(ErrorCode.INTERNAL_ERROR,
                    "replica '" + replicaId + "' has to be reseeded, but this broker cannot say what "
                            + "epoch its own oldest record (" + base + ") belongs to, so it cannot "
                            + "hand over an epoch floor. Reseed this replica from a copy of this "
                            + "broker's data directory by hand.");
        }
        LOG.warning(() -> "replica '" + replicaId + "' cannot be served from where it is; telling it "
                + "to reseed from sequence " + base + " of epoch " + baseEpoch);
        return new Response.Reseed(manager.epoch(), base, baseEpoch, manager.nextSequence());
    }

    /**
     * Makes this broker the leader.
     *
     * <p>{@link Permission#ADMIN} on {@link Protocol#BROKER_TARGET}, because promoting a broker is
     * the most consequential thing an operator can do to a replicated pair: done to the wrong one, or
     * to a second one while the first is still running, it produces two brokers that both believe
     * they are the leader. Nothing in this broker prevents that, and the README says so plainly;
     * what this command does is make sure it takes a deliberate act by somebody with admin rights.
     */
    /**
     * Adds a broker to the cluster, or removes one, answering when the change is finished.
     *
     * <p>{@link Permission#ADMIN} on the broker itself, the same gate as promotion and for a sharper
     * version of the same reason: this command decides what a majority is. Somebody who can add
     * brokers can add enough of them to outvote the ones holding the data.
     *
     * <p>Answers a future because the change takes two commits. Every refusal that is about the
     * cluster rather than about the caller -- not the leader, already a member, already changing --
     * comes back as a {@link Response.Membership} with {@code succeeded} false and the membership as
     * it stands, because an operator who asked needs to see where things are either way. An
     * {@code Error} is reserved for the caller being wrong: no permission, or an address that cannot
     * be a broker.
     */
    CompletableFuture<Response> changeMembership(Session session, Command.ChangeMembership c) {
        try {
            requirePermission(session, Permission.ADMIN, Protocol.BROKER_TARGET);
        } catch (RuntimeException e) {
            return CompletableFuture.completedFuture(refusalFor(c, e));
        }
        Audit.administered(session.sessionId(), session.principal(),
                c.add() ? "add-broker" : "remove-broker", Protocol.BROKER_TARGET,
                c.add() ? c.brokerId() + " at " + c.host() + ":" + c.port() : c.brokerId());

        CompletableFuture<ReplicationService.MembershipResult> change;
        if (c.add()) {
            Membership.Member joining;
            try {
                joining = new Membership.Member(c.brokerId(), c.host(), c.port());
            } catch (IllegalArgumentException e) {
                return CompletableFuture.completedFuture(
                        new Response.Error(ErrorCode.INVALID_ARGUMENT, e.getMessage()));
            }
            change = replication.addBroker(joining);
        } else {
            change = replication.removeBroker(c.brokerId());
        }
        return change.thenApply(result -> {
            Membership now = manager.membership();
            if (!result.succeeded()) {
                Audit.refused(session.sessionId(), session.remoteAddress(),
                        "membership change refused: " + result.detail());
            }
            return new Response.Membership(result.succeeded(), result.detail(),
                    describe(now.current()), describe(now.previous()));
        });
    }

    private static List<String> describe(List<Membership.Member> members) {
        return members.stream().map(Membership.Member::toString).toList();
    }

    private Response promote(Session session, Command.Promote c) throws IOException {
        requirePermission(session, Permission.ADMIN, Protocol.BROKER_TARGET);
        ReplicationService.PromotionResult result = replication.promote(c.force());
        if (!result.succeeded()) {
            Audit.refused(session.sessionId(), session.remoteAddress(),
                    "promotion refused: " + result.refusal());
            return new Response.Error(ErrorCode.INVALID_ARGUMENT, result.refusal());
        }
        Audit.administered(session.sessionId(), session.principal(), "promote",
                Protocol.BROKER_TARGET, "epoch " + result.epoch()
                        + (result.recordsLost() > 0
                                ? ", discarding " + result.recordsLost() + " acknowledged record(s)"
                                : ""));
        LOG.warning(() -> "promoted to leader of epoch " + result.epoch() + " by "
                + session.principal().name());
        return new Response.Promoted(result.epoch(), result.nextSequence());
    }

    /**
     * Answers a request for this broker's vote.
     *
     * <p>Needs {@link Permission#REPLICATE} on {@link Protocol#BROKER_TARGET}, the same permission as
     * fetching records, because a vote and a fetch are the two halves of the same job and are held by
     * the same account. It is not {@code admin}: a broker voting is routine, and an account that can
     * take part in elections should not thereby be able to purge a queue.
     */
    private Response requestVote(Session session, Command.RequestVote c) throws IOException {
        requirePermission(session, Permission.REPLICATE, Protocol.BROKER_TARGET);
        Response.Vote vote = replication.vote(c);
        if (!vote.granted()) {
            LOG.fine(() -> "refused '" + c.candidateId() + "' a vote in epoch " + c.epoch()
                    + ": " + vote.reason());
        }
        return vote;
    }

    /**
     * Reports this broker's role and how its replicas are keeping up.
     *
     * <p>{@link Permission#BROWSE}, not {@code ADMIN}: an operator deciding whether to promote has to
     * be able to see the positions first, and a monitoring account that can read the state but change
     * nothing is exactly the account that should be scraping it.
     */
    private Response replicationStatus(Session session) {
        requirePermission(session, Permission.BROWSE, Protocol.BROKER_TARGET);
        return replication.status();
    }

    /**
     * Refuses unless this broker leads, naming whoever does.
     *
     * <p>The queue manager makes the same check, and would throw the same exception; this exists so
     * that it happens <em>before</em> the write-concern check, which otherwise answers a follower's
     * client with the wrong one of the two refusals.
     */
    private void requireLeadership(String operation) {
        QueueManager.ReplicationState state = manager.replicationState();
        if (!state.role().isLeader()) {
            throw new NotLeaderException(operation, state.leaderId());
        }
    }

    /**
     * Refuses a write before it is attempted, if this leader has lost the replicas it needs.
     *
     * <p>Checked here rather than only after the write so that a leader which has lost its replicas
     * refuses in a millisecond, instead of accepting the work, forcing it to disk, and then refusing
     * it ten seconds later having already written it.
     *
     * @return the refusal, or null if the write may go ahead
     */
    private Response refuseIfUnreplicated() {
        String why = replication.refusal();
        return why == null ? null : new Response.Error(ErrorCode.NOT_REPLICATED, why);
    }

    /** The replication layer this handler was built with, for the dispatcher's write concern. */
    ReplicationService replication() {
        return replication;
    }

    /** Whether this name belongs to the broker rather than to a queue. */
    private static boolean isReserved(String queue) {
        return queue != null && queue.startsWith(Protocol.RESERVED_PREFIX);
    }

    private static Response reservedName(String queue) {
        return new Response.Error(ErrorCode.INVALID_ARGUMENT,
                "'" + queue + "' starts with '" + Protocol.RESERVED_PREFIX + "', which is reserved "
                        + "for the broker's own targets and cannot be a queue name");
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
     * Refuses a settlement of a message this session is not holding.
     *
     * <p>One answer for two situations -- a lease that lapsed, and a message that was never this
     * session's -- told apart nowhere in the reply, for the reason {@link #notYourTransaction}
     * gives one answer for an unknown transaction and another session's. A client that could tell
     * them apart could ask about a message id it has only guessed and learn whether some other
     * consumer is working on it.
     *
     * <p>{@code LEASE_LAPSED} rather than {@code NOT_AUTHORIZED}, because it is not an authorization
     * failure: the caller may consume this queue perfectly legitimately. It simply does not have
     * this message, and the thing it needs to know is that its work will be redone by whoever does.
     */
    private static Response notYourLease(String queue, long messageId) {
        return new Response.Error(ErrorCode.LEASE_LAPSED,
                "message " + messageId + " on " + queue + " is not leased to this session;"
                        + " it has gone for redelivery");
    }

    /**
     * Whether the user of a session is still the one it was opened for, and an audit line if not; see
     * {@link UsersReloaded}.
     */
    boolean isCurrent(Session session) {
        if (security.authenticator().isCurrent(session.principal())) {
            return true;
        }
        Audit.refused(session.sessionId(), session.remoteAddress(),
                UsersReloaded.auditReason(session.principal()));
        return false;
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
        if (session.giveUpConnectionSlot()) {
            connections.release();
        }
        for (long txnId : session.openTransactions()) {
            try {
                manager.rollback(txnId);
                session.removeTransaction(txnId);
            } catch (IOException | RuntimeException e) {
                LOG.log(Level.WARNING, "could not roll back transaction " + txnId
                        + " for departing session " + session.sessionId(), e);
            }
        }
        // Abandoned, not rejected. This client said nothing about these messages -- its socket
        // went -- and the broker does not know whether it had even looked at them. All of them in
        // one call, because a session's prefetch decides how many there are: a consumer holding a
        // thousand used to make its own disconnect into a thousand serial forces.
        List<Leased> held = session.leases();
        try {
            manager.abandonAll(held);
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.WARNING, "could not return " + held.size()
                    + " message(s) from departing session " + session.sessionId()
                    + "; their leases will lapse instead", e);
        }
        LOG.info(() -> "session " + session.sessionId() + " ("
                + LogText.value(session.clientId()) + ") disconnected");
    }
}
