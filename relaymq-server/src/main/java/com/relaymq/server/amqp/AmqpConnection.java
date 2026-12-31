package com.relaymq.server.amqp;

import com.relaymq.api.selector.SelectorException;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicAddress;
import com.relaymq.api.topic.TopicException;
import com.relaymq.api.topic.TopicFilter;

import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.SaslPerformative;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.MessageTooLargeException;
import com.relaymq.core.NotLeaderException;
import com.relaymq.core.QueueInTheWayException;
import com.relaymq.core.QueueManager;
import com.relaymq.core.QueueManager.Delivery;
import com.relaymq.core.QueueManager.Leased;
import com.relaymq.core.ResourceLimitException;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.protocol.Credentials;
import com.relaymq.server.CommandHandler;
import com.relaymq.server.LogText;
import com.relaymq.server.UsersReloaded;
import com.relaymq.server.replication.WriteConcern;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TooManyAttemptsException;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One AMQP 1.0 connection, and everything it may ask of the broker.
 *
 * <h2>The three scopes</h2>
 *
 * <p>AMQP nests three things where the RelayMQ protocol has one. A <b>connection</b> is the socket
 * and the security context. A <b>session</b> is a window of delivery ids, numbered independently of
 * every other session. A <b>link</b> is one direction of flow between a client and a queue, with its
 * own credit. A client may open several sessions on a connection and several links on a session, and
 * none of them may interfere with another: that is most of what this class is.
 *
 * <h2>Who blocks where</h2>
 *
 * <p>Every method here runs on a broker thread, pinned to this channel for its life, because they
 * call into {@link QueueManager} and a put blocks on {@code fsync}. Nothing here may be called from
 * an I/O thread. The one exception is {@link #onQueueActivity}, which is called from whichever
 * thread put a message and does nothing but hand the news across — see its comment.
 *
 * <h2>Credit</h2>
 *
 * <p>AMQP does not let a sender send until the receiver has said how much it will take. For a
 * consumer that means the broker holds messages back until a {@code flow} grants credit, and sends
 * at most that many before stopping, which is the thing this protocol has that the RelayMQ one does
 * not: a slow consumer exerts backpressure by simply not granting more. For a producer it means
 * this broker grants a fixed window and tops it up as messages arrive, for as long as not too many of
 * them are waiting to be answered. Past that it is topped up as they are, so a producer can have many
 * writes in flight but not an unbounded number, however long the disk and the replicas take.
 *
 * <h2>What "accepted" waits for</h2>
 *
 * <p>The disk, and then the replicas, where this broker has any to wait for: the same wait, from the
 * same {@link WriteConcern}, that holds the answer to a native put. It is a continuation like the one
 * for the disk, and is run on this connection's thread like it. It is waited for once per promise: a
 * transfer inside a transaction is accepted into the transaction and promises nothing, so the discharge
 * waits for it; one that was sent as settled has nobody to tell.
 *
 * <p>When the wait does not end well the message is on one disk and may or may not last. The sender is
 * told {@code modified} with {@code delivery-failed}, which is AMQP's "this did not go through, and it
 * may be tried again". Not {@code rejected}, which says that the message is no good and is what makes a
 * client drop it, and not {@code released}, which promises that nothing was done with it. A discharge
 * has no such answer. See {@link SessionState#leaveInDoubt}.
 *
 * <h2>Transactions</h2>
 *
 * <p>A client attaches a link whose target is a {@code coordinator} and sends {@code declare} and
 * {@code discharge} to it as messages; work joins a transaction through the {@code state} field of
 * a {@code transfer} or a {@code disposition}. See {@link Transactions}. A transaction maps onto one
 * of the queue manager's own, so a commit over AMQP and a commit over the native protocol are the
 * same operation on the same log, and nothing downstream can tell which protocol wrote what.
 *
 * <p>Every transaction still open when its coordinator detaches, its session ends, or its connection
 * goes is <em>rolled back</em>. One left open would hold messages nobody can see for as long as the
 * broker ran.
 *
 * <h2>What this deliberately does not do</h2>
 *
 * <p>No distributed transactions: a {@code declare} carrying a {@code global-id} is refused rather
 * than treated as a local one, because a client that enlisted this broker in a two-phase commit and
 * was told nothing would believe its commit was coordinated. No dynamic nodes, no link resumption.
 *
 * <p>Of AMQP's filters, exactly one is honoured: the JMS selector filter, which is applied on
 * delivery. Any other filter is dropped from the echoed source rather than returned unchanged, so a
 * receiver is told which of what it asked for is in force. See the README.
 */
public final class AmqpConnection {

    private static final Logger LOG = Logger.getLogger(AmqpConnection.class.getName());

    /**
     * The filter a receiver attaches to ask for a message selector.
     *
     * <p>Registered as {@code apache.org:selector-filter:string} and as the numeric descriptor
     * beside it. Both spellings are accepted because a peer may send either, and qpid-jms sends the
     * number.
     */
    /**
     * The capability a terminus carries when its address is a topic rather than a queue.
     *
     * <p>How the AMQP JMS mapping distinguishes the two, and how Qpid JMS says which it means. The
     * alternative -- an address prefix such as {@code topic://} -- is a convention this broker would
     * be inventing, and a client that did not share it would publish to a queue named
     * {@code topic://orders} without either side noticing.
     */
    private static final Symbol TOPIC_CAPABILITY = Symbol.of("topic");

    private static final Symbol SELECTOR_FILTER = Symbol.of("apache.org:selector-filter:string");
    private static final long SELECTOR_FILTER_CODE = 0x0000468C00000004L;

    /** What this broker calls itself in an {@code open}. */
    public static final String CONTAINER_ID = "relaymq-broker";

    /** Largest frame this broker will accept or send. */
    public static final int MAX_FRAME_SIZE = 65_536;

    /** How many transfer frames a session will accept before refreshing its window. */
    private static final int SESSION_WINDOW = 2_048;

    /** How much credit a producer link is granted, and topped back up to. */
    private static final int PRODUCER_CREDIT = 100;

    /**
     * How many messages may be waiting for an answer on one link when it is given more credit.
     *
     * <p>Each keeps a wait of its own, and every fetch by a replica looks through all of them. While the
     * disk was all there was to wait for they could not become many; a replica that is slow may take
     * ten seconds. Enough that a sender does not notice while the replicas keep up, since a thousand is
     * more than one force and one fetch ordinarily carry. The credit already given comes on top.
     */
    private static final int MAX_UNANSWERED = 1_000;

    /**
     * The most deliveries of closed links that a session remembers.
     *
     * <p>Several consumers' prefetch, since a client that closes them and then settles what it had
     * been sent does the one straight after the other.
     */
    private static final int MAX_LEFT_BEHIND = 4_096;

    /**
     * The most claimed deliveries reported in one attach.
     *
     * <p>An attach is one frame, and a map of a thousand 32-byte tags with their outcomes is
     * already a third of it. Past this the {@code incomplete-unsettled} flag says there are more.
     */
    private static final int MAX_UNSETTLED_IN_ATTACH = 500;

    /**
     * Begins the name a claim is filed under. A release up to 0.3.2 wrote one that begins like this only
     * for a container that called itself that, since it checked nothing about a container's name.
     */
    private static final String CLAIMANT = "\u0001";

    /** How long a resumable link's deliveries are kept when its source names no timeout. */
    private static final Duration DEFAULT_HOLD = Duration.ofSeconds(60);

    /**
     * The longest a link's deliveries are kept, whatever it asks for.
     *
     * <p>A held delivery is a message no other consumer can have, so an unbounded hold is a queue
     * that can be stopped by one client walking away. AMQP's {@code never} expiry policy means the
     * terminus outlives everything, which no broker can honour literally; what it is honoured as is
     * 'for as long as this broker is willing', and this is that. The granted timeout is echoed back
     * in the attach, so a client is told what it actually got.
     */
    private static final Duration MAX_HOLD = Duration.ofMinutes(10);

    /** How long this broker waits for a frame before declaring the peer gone. */
    private static final long IDLE_TIMEOUT_MILLIS = 60_000;

    /** Where this broker writes its frames. Separated from Netty so this can be driven by a test. */
    public interface Output {

        ByteBufAllocator alloc();

        void write(ByteBuf frame);

        void flush();

        /** Closes once everything already written has gone out. */
        void closeWhenFlushed();

        /**
         * Closes once the peer has had the chance to read what was written: when it closes its own
         * side, or after a wait that bounds how long a peer that never does can hold the socket.
         *
         * <p>For a close this broker starts. Closing a socket that still has the peer's frames
         * unread in it is not a close but a reset, and a reset can overtake the frames written
         * just before it: the peer is told its connection was aborted and never sees why. An
         * output with no socket behind it has nothing to reset, hence the default.
         */
        default void closeOncePeerHasClosed() {
            closeWhenFlushed();
        }

        /**
         * Tells the frame decoder that the next bytes inbound are a protocol header, not a frame.
         *
         * <p>Part of this interface rather than something the channel handler works out afterwards,
         * because it has to happen before the SASL outcome is written: a client answers the outcome
         * with the header, and a decoder still in frame mode reads {@code "AMQP"} as a length.
         */
        void expectProtocolHeader();
    }

    private final QueueManager manager;
    private final SecurityConfig security;
    private final Output out;
    private final boolean encrypted;
    private final String remoteAddress;
    private final String connectionId = UUID.randomUUID().toString();
    /** How many subscriptions that are not durable this connection has asked for. */
    private long transients;

    private final Executor self;

    /**
     * Where a call that waits for the disk is run; never {@code self}.
     *
     * <p>See the constructor. The broker gives this the pool whose threads are allowed to block.
     */
    private final Executor blocking;

    /** What an accepted waits for once the disk has what was sent; see the class comment. */
    private final WriteConcern writeConcern;

    private Principal principal;

    /** The broker-wide ceiling on connected clients, shared with the native listener. */
    private com.relaymq.server.ConnectionLimit connections =
            com.relaymq.server.ConnectionLimit.unlimited();
    private boolean holdsConnectionSlot;
    private String containerId = "(unidentified)";

    /** Writes registered with the log and not yet answered; see {@link #writesInFlight()}. */
    private int writesInFlight;

    /** Links suspended across this whole broker, not just this connection; see the constructor. */
    private final AmqpLinkRegistry suspendedLinks;

    private boolean saslOffered;
    private boolean saslComplete;
    private boolean headerExchanged;
    private boolean opened;
    private boolean closing;
    private boolean closed;

    /** This broker sent a {@code close} with an error and the peer's has not arrived yet. */
    private boolean awaitingPeerClose;

    private int remoteMaxFrameSize = AmqpFraming.MIN_MAX_FRAME_SIZE;
    private long remoteIdleTimeoutMillis;

    private final Map<Integer, SessionState> sessions = new LinkedHashMap<>();

    /** Channels whose session this broker ended, until the client has ended it as well. */
    private final Set<Integer> endedHere = new HashSet<>();

    /**
     * For a test that drives frames on its own thread.
     *
     * <p>Both executors run inline, which is safe here only because a caller that runs applies
     * inline has none left pending by the time it makes the next call -- so the wait these two
     * executors exist to keep apart never actually happens. A broker must pass two different ones;
     * see the full constructor.
     */
    public AmqpConnection(QueueManager manager, SecurityConfig security, Output out,
                          boolean encrypted, String remoteAddress) {
        this(manager, security, out, encrypted, remoteAddress, new AmqpLinkRegistry(),
                Runnable::run, Runnable::run);
    }

    public AmqpConnection(QueueManager manager, SecurityConfig security, Output out,
                          boolean encrypted, String remoteAddress, AmqpLinkRegistry links) {
        this(manager, security, out, encrypted, remoteAddress, links, Runnable::run,
                Runnable::run);
    }

    /**
     * @param links links suspended by connections that have gone, shared across every connection on
     *              this broker. It has to outlive the connection, because resuming a link is by
     *              definition something a <em>different</em> connection does.
     * @param self  this connection's own thread -- the one its frames are handled on. Every
     *              continuation is run here and nowhere else, which is what lets all the state in
     *              this class stay unsynchronised; see the class comment.
     * @param blocking somewhere a queue-manager call that waits for the disk may be run, which
     *              {@code self} is <em>not</em>. This connection hands its own applies to
     *              {@code self}, so a method that blocks until every apply has landed can never be
     *              called on {@code self}: it would be waiting for work only it can run. That is not
     *              hypothetical -- a detach that removes a durable subscription did exactly this and
     *              hung the broker's shutdown; see {@link SessionState#onDetach}. Must not be the
     *              apply executor of any connection.
     */
    public AmqpConnection(QueueManager manager, SecurityConfig security, Output out,
                          boolean encrypted, String remoteAddress, AmqpLinkRegistry links,
                          Executor self, Executor blocking) {
        this(manager, security, out, encrypted, remoteAddress, links, self, blocking,
                WriteConcern.none());
    }

    /**
     * @param writeConcern the broker's one wait for replicas. The rest is as above, which is for a
     *                     connection to a broker that has none
     */
    public AmqpConnection(QueueManager manager, SecurityConfig security, Output out,
                          boolean encrypted, String remoteAddress, AmqpLinkRegistry links,
                          Executor self, Executor blocking, WriteConcern writeConcern) {
        this.manager = manager;
        this.security = security;
        this.out = out;
        this.encrypted = encrypted;
        this.remoteAddress = remoteAddress == null ? "(unknown)" : remoteAddress;
        this.suspendedLinks = links;
        this.self = Objects.requireNonNull(self, "self");
        this.blocking = Objects.requireNonNull(blocking, "blocking");
        this.writeConcern = Objects.requireNonNull(writeConcern, "writeConcern");
    }

    /**
     * How many writes this connection has at the disk, or with the replicas, and has not finished
     * answering.
     *
     * <p>Counted on this connection's own thread, incremented when a write is registered and
     * decremented when its continuation has run, so it is exact rather than a sample. Exists so a
     * test can tell "nothing is outstanding" from "the answer has not arrived yet", which from
     * outside look identical and are the difference between a passing test and a flaky one.
     */
    public int writesInFlight() {
        return writesInFlight;
    }

    /**
     * Runs the in-memory half of a write, and whatever this connection owes its client for it.
     *
     * <p>{@code applyOn} for every asynchronous write this connection makes, which means the apply
     * and the frames that answer it happen in one task on this connection's own thread. Two things
     * fall out of that and both are the point. The state in this class -- links, credit, delivery
     * maps, open transactions -- is never touched by a second thread, so it needs no locking, which
     * for a state machine this size is the difference between a change that is reviewable and one
     * that is not. And the frames a continuation writes cannot interleave with the frames another
     * one writes, because there is only ever one of these running.
     *
     * <p>It is safe to run an apply on this thread only because nothing an AMQP connection does
     * waits for an apply. A purge, a delete and a close do wait, by blocking the thread they are on,
     * which is why the native side runs its applies on a pool of their own -- see
     * {@link com.relaymq.server.RelayMqServer}. Those are administrative commands and arrive on the
     * native listener, never here, and AMQP channels are given an executor group of their own so
     * that no native connection shares a thread with one. Put an apply-waiting operation on this
     * path and that reasoning fails with it.
     */
    private void continueOnOwnThread(Runnable work) {
        // The hand-off is belt and braces, and mutation testing says so: replacing it with
        // Runnable::run breaks no test. The queue manager completes every one of these futures from
        // inside the task it posted to this same executor, so the continuation would already be on
        // the right thread. Kept anyway, for two reasons. Nothing in that class's contract promises
        // it -- it is an implementation detail of how a write is scheduled, and this class's
        // thread-confinement is not something to rest on an implementation detail of another. And
        // there are two cases where it does not hold. An answer that waited for replicas comes from
        // the thread that serves one of them, or the one that counts the time. And when this
        // executor refuses the apply because the broker is shutting down, the failure is completed
        // on the log's forcing thread. Then this
        // execute throws there, the answer is dropped, and the link state is left alone -- which is
        // the right outcome, because a shutting-down broker touching link state from the forcing
        // thread is worse than a client not hearing about a write it will have to ask about anyway.
        self.execute(() -> {
            writesInFlight--;
            if (closed) {
                // The connection went while this was at the disk. The write itself stands -- it is
                // on the log either way -- but there is nobody left to send a disposition to, and
                // the link state it would touch has already been handed back.
                return;
            }
            try {
                work.run();
                out.flush();
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "an AMQP write could not be answered", e);
            }
        });
    }

    /** What {@link WriteConcern} gives for a write that has no replicas to wait for, or has them. */
    private static final CompletableFuture<WriteConcern.Outcome> ON_REPLICAS =
            WriteConcern.none().beforeWriting().kept();

    /** A wait that is already over, for the branches that write nothing or force nothing. */
    private static final CompletableFuture<Void> COMPLETED = CompletableFuture.completedFuture(null);

    /** Whether every one of these waits was over before it was looked at. */
    private static boolean settledAlready(List<CompletableFuture<Void>> waits) {
        for (CompletableFuture<Void> wait : waits) {
            if (!wait.isDone()) {
                return false;
            }
        }
        return true;
    }

    /** Registers a write as outstanding. Must be followed by exactly one continuation. */
    private void noteWriteInFlight() {
        writesInFlight++;
    }

    /**
     * The message of the real failure behind a future's wrapper.
     *
     * <p>A {@link CompletableFuture} reports a failure wrapped in a {@code CompletionException}, and
     * reading that wrapper's own message would tell a client the name of a Java class instead of
     * what went wrong with its message.
     */
    private static String rootMessage(Throwable failure) {
        Throwable root = failure instanceof java.util.concurrent.CompletionException
                && failure.getCause() != null
                ? failure.getCause()
                : failure;
        return String.valueOf(root.getMessage());
    }

    public String connectionId() {
        return connectionId;
    }

    /** Milliseconds between heartbeats this broker should send, or 0 if the peer asked for none. */
    public long heartbeatPeriodMillis() {
        // Half the peer's timeout. A heartbeat sent exactly at the timeout arrives after it on any
        // network with jitter, which is a connection dropped for being idle while it was not.
        return remoteIdleTimeoutMillis <= 0 ? 0 : Math.max(1_000, remoteIdleTimeoutMillis / 2);
    }

    /** How long this broker will wait for a frame before giving up on the peer. */
    public long idleTimeoutMillis() {
        return IDLE_TIMEOUT_MILLIS;
    }

    public boolean isClosed() {
        return closed;
    }

    /** Whether the peer has got as far as its {@code open}, which it cannot without logging in. */
    boolean isOpened() {
        return opened;
    }

    /**
     * Whether the peer has said who it is.
     *
     * <p>Not the same as having opened. Qpid's JMS client logs in when a connection is created and
     * sends its {@code open} when it is first used, which may be any time later.
     */
    boolean isLoggedIn() {
        return saslComplete || opened;
    }

    // ----------------------------------------------------------------------------------------
    // Protocol header
    // ----------------------------------------------------------------------------------------

    /**
     * Handles the eight-byte protocol header that opens every AMQP connection.
     *
     * <p>Three headers are legal here and they mean different things: {@code AMQP 3.1.0.0} asks to
     * negotiate SASL first, {@code AMQP 0.1.0.0} asks to go straight to {@code open}, and
     * {@code AMQP 2.1.0.0} asks for TLS inside the protocol. The reply to a header this broker will
     * not accept is the header it <em>will</em>, followed by a close: that is how a client learns it
     * must authenticate, and it is why a client that skips SASL on a broker with a user store gets
     * a usable error instead of silence.
     */
    public void onProtocolHeader(byte[] header) {
        if (header[0] != 'A' || header[1] != 'M' || header[2] != 'Q' || header[3] != 'P') {
            refuseHeader(AmqpFraming.AMQP_PROTOCOL_HEADER, "not an AMQP protocol header");
            return;
        }
        int protocol = header[4] & 0xFF;
        if (header[5] != 1 || header[6] != 0 || header[7] != 0) {
            refuseHeader(AmqpFraming.AMQP_PROTOCOL_HEADER,
                    "unsupported AMQP version " + (header[5] & 0xFF) + "." + (header[6] & 0xFF)
                            + "." + (header[7] & 0xFF));
            return;
        }

        switch (protocol) {
            case 3 -> {
                if (saslComplete) {
                    refuseHeader(AmqpFraming.AMQP_PROTOCOL_HEADER,
                            "SASL has already been negotiated on this connection");
                    return;
                }
                writeBytes(AmqpFraming.SASL_PROTOCOL_HEADER);
                saslOffered = true;
                // Only SASL frames follow this, until the outcome; the decoder is in frame mode
                // already, so there is nothing to flip here -- said explicitly because the
                // symmetry with the outcome is the part that is easy to get wrong.
                sendSasl(new SaslPerformative.Mechanisms(mechanisms()));
                out.flush();
            }
            case 0 -> {
                if (!saslComplete && security.authenticator().requiresCredentials()) {
                    // The client wants to skip authentication on a broker that has a user store.
                    // Answering with the SASL header tells it what it must do instead; answering
                    // with the AMQP header and then refusing every attach would not.
                    Audit.refused(connectionId, remoteAddress,
                            "AMQP connection tried to skip SASL on a broker that requires credentials");
                    refuseHeader(AmqpFraming.SASL_PROTOCOL_HEADER,
                            "this broker requires SASL authentication");
                    return;
                }
                if (!saslComplete) {
                    acceptPrincipal(Principal.anonymous(), "ANONYMOUS (no SASL layer)");
                }
                writeBytes(AmqpFraming.AMQP_PROTOCOL_HEADER);
                headerExchanged = true;
                out.flush();
            }
            case 2 -> refuseHeader(AmqpFraming.AMQP_PROTOCOL_HEADER,
                    "this broker does not negotiate TLS inside AMQP; connect to a TLS listener "
                            + "instead, which encrypts from the first byte");
            default -> refuseHeader(AmqpFraming.AMQP_PROTOCOL_HEADER,
                    "unknown protocol id " + protocol);
        }
    }

    private void refuseHeader(byte[] reply, String why) {
        LOG.fine(() -> "refusing AMQP connection from " + remoteAddress + ": " + why);
        writeBytes(reply);
        out.flush();
        closed = true;
        out.closeWhenFlushed();
    }

    // ----------------------------------------------------------------------------------------
    // SASL
    // ----------------------------------------------------------------------------------------

    private List<Symbol> mechanisms() {
        // PLAIN only when the connection is encrypted, or when an operator has explicitly accepted
        // plaintext passwords: offering it otherwise invites a client to put a password on the wire
        // in the clear, and a mechanism list is the only place a client looks before doing so.
        if (!security.authenticator().requiresCredentials()) {
            return List.of(Symbol.of("ANONYMOUS"));
        }
        if (encrypted || security.allowPasswordsOverPlaintext()) {
            return List.of(Symbol.of("PLAIN"), Symbol.of("ANONYMOUS"));
        }
        return List.of(Symbol.of("ANONYMOUS"));
    }

    /** Handles one SASL frame. */
    public void onSaslPerformative(SaslPerformative performative) {
        if (closed) {
            // Already on its way when this broker hung up. Hanging up does not reach it: a peer
            // that writes two hundred logins at once has them all read before the first is
            // answered, and each one acted on here is another password checked for a peer that has
            // been turned away.
            return;
        }
        if (saslComplete) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "SASL has already been negotiated on this connection"));
            return;
        }
        if (!saslOffered) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "a SASL frame arrived before the SASL protocol header"));
            return;
        }
        if (!(performative instanceof SaslPerformative.Init init)) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "this broker is the SASL server and does not accept "
                            + performative.getClass().getSimpleName()));
            return;
        }

        String mechanism = init.mechanism() == null ? "" : init.mechanism().value();
        Credentials credentials;
        try {
            credentials = switch (mechanism) {
                case "PLAIN" -> plainCredentials(init.initialResponse());
                case "ANONYMOUS" -> Credentials.anonymous();
                default -> throw new AuthenticationException(
                        "unsupported SASL mechanism '" + mechanism + "'");
            };
        } catch (AuthenticationException e) {
            failSasl(e);
            return;
        }

        if (credentials instanceof Credentials.Password && !encrypted
                && !security.allowPasswordsOverPlaintext()) {
            failSasl(new AuthenticationException(
                    "PLAIN offered over an unencrypted connection from " + remoteAddress));
            return;
        }

        try {
            Principal authenticated = security.authenticate(credentials, remoteAddress);
            acceptPrincipal(authenticated, mechanism.isEmpty() ? "ANONYMOUS" : mechanism);
            saslComplete = true;
            // Before the outcome, not after: the client replies to it with the second protocol
            // header, and that reply can be read while this thread is still here. See
            // AmqpFrameDecoder.
            out.expectProtocolHeader();
            sendSasl(SaslPerformative.Outcome.of(SaslPerformative.Outcome.OK));
            out.flush();
        } catch (TooManyAttemptsException e) {
            // SASL has an outcome for "not now", and clients that reconnect go by it: one told that
            // it failed to authenticate may take that as final.
            refuseSasl(SaslPerformative.Outcome.SYS_TEMP);
        } catch (AuthenticationException e) {
            failSasl(e);
        } finally {
            if (credentials instanceof Credentials.Password password) {
                password.clear();
            }
        }
    }

    /**
     * Pulls a user name and password out of a PLAIN initial response.
     *
     * <p>The format is {@code authzid NUL authcid NUL password}. The authorization identity is
     * ignored rather than honoured: honouring it would be letting one account act as another, which
     * this broker has no notion of, and ignoring it silently is better than accepting it as the
     * user name, which would let a client choose which account it was checked against.
     */
    private Credentials plainCredentials(Binary response) throws AuthenticationException {
        if (response == null || response.length() == 0) {
            throw new AuthenticationException("PLAIN with no initial response");
        }
        byte[] bytes = response.bytes();
        int first = indexOfNul(bytes, 0);
        int second = first < 0 ? -1 : indexOfNul(bytes, first + 1);
        if (first < 0 || second < 0) {
            throw new AuthenticationException("malformed PLAIN initial response");
        }
        String username = new String(bytes, first + 1, second - first - 1, StandardCharsets.UTF_8);
        char[] password = new String(bytes, second + 1, bytes.length - second - 1,
                StandardCharsets.UTF_8).toCharArray();
        if (username.isBlank()) {
            throw new AuthenticationException("PLAIN with a blank user name");
        }
        return Credentials.password(username, password);
    }

    private static int indexOfNul(byte[] bytes, int from) {
        for (int i = from; i < bytes.length; i++) {
            if (bytes[i] == 0) {
                return i;
            }
        }
        return -1;
    }

    private void failSasl(AuthenticationException why) {
        // The reason goes to the audit log; the client is told only that it failed. A client that
        // learns which half of a credential was wrong learns which user names exist.
        Audit.authenticationFailed(connectionId, remoteAddress, why.getMessage());
        refuseSasl(SaslPerformative.Outcome.AUTH_FAILED);
    }

    private void refuseSasl(int outcome) {
        sendSasl(SaslPerformative.Outcome.of(outcome));
        out.flush();
        closed = true;
        out.closeWhenFlushed();
    }

    private void acceptPrincipal(Principal authenticated, String mechanism) {
        this.principal = authenticated;
        LOG.fine(() -> "AMQP connection from " + remoteAddress + " authenticated as "
                + authenticated.name() + " over " + mechanism);
        Audit.authenticated(connectionId, remoteAddress, authenticated, encrypted);
    }

    // ----------------------------------------------------------------------------------------
    // Performatives
    // ----------------------------------------------------------------------------------------

    /** Handles one AMQP frame body on one channel. */
    public void onPerformative(int channel, Performative performative, ByteBuf payload) {
        if (closed) {
            // Whatever the peer had already sent when this broker closed is read and dropped,
            // which is the point of still reading. Its close is the one frame that matters: it
            // has seen ours, there is nothing more coming, and the socket can go.
            if (awaitingPeerClose && performative instanceof Performative.Close) {
                awaitingPeerClose = false;
                out.closeWhenFlushed();
            }
            return;
        }
        if (!headerExchanged) {
            // The AMQP header is accepted only once the peer is known to be somebody, so a frame
            // that comes before it comes from nobody. Without this, a peer that skipped the login
            // was given a session and a place in the connection count, and could tell from the
            // answers which queues exist.
            Audit.refused(connectionId, remoteAddress, "AMQP frame before the login was complete");
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "an AMQP frame arrived before the AMQP protocol header"));
            return;
        }
        try {
            dispatch(channel, performative, payload);
        } catch (AmqpDecodeException e) {
            closeWithError(AmqpError.of(AmqpError.DECODE_ERROR, e.getMessage()));
        } catch (IOException e) {
            LOG.log(Level.WARNING, "AMQP connection " + connectionId + " failed on storage", e);
            closeWithError(AmqpError.of(AmqpError.INTERNAL_ERROR,
                    "the broker could not complete the operation: " + e.getMessage()));
        } catch (NotLeaderException e) {
            // This broker led when the client connected and does not now. Nothing on this connection
            // can be answered here, and the reason says who to ask instead.
            closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED, e.getMessage()));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "AMQP connection " + connectionId + " failed unexpectedly", e);
            closeWithError(AmqpError.of(AmqpError.INTERNAL_ERROR, String.valueOf(e.getMessage())));
        }
    }

    private void dispatch(int channel, Performative performative, ByteBuf payload)
            throws IOException {
        if (!opened && !(performative instanceof Performative.Open)) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "the first performative on a connection must be open, not "
                            + performative.getClass().getSimpleName()));
            return;
        }
        boolean ofASession = !(performative instanceof Performative.Open
                || performative instanceof Performative.Begin
                || performative instanceof Performative.Close);
        if (ofASession && endedHere.contains(channel)) {
            // Sent before the client heard that this session was over. Its end is the answer to ours.
            if (performative instanceof Performative.End) {
                endedHere.remove(channel);
            }
            return;
        }
        switch (performative) {
            case Performative.Open open -> onOpen(open);
            case Performative.Begin begin -> onBegin(channel, begin);
            case Performative.Close close -> onClose(close);
            case Performative.Attach attach -> session(channel).onAttach(attach);
            case Performative.Flow flow -> session(channel).onFlow(flow);
            case Performative.Transfer transfer -> session(channel).onTransfer(transfer, payload);
            case Performative.Disposition disposition -> session(channel).onDisposition(disposition);
            case Performative.Detach detach -> session(channel).onDetach(detach);
            case Performative.End end -> onEnd(channel, end);
        }
    }

    private void onOpen(Performative.Open open) {
        if (opened) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED, "this connection is already open"));
            return;
        }
        opened = true;
        containerId = open.containerId() == null ? "(unnamed)" : open.containerId();
        remoteMaxFrameSize = open.maxFrameSize() == null
                ? AmqpFraming.MIN_MAX_FRAME_SIZE
                : (int) Math.min(Integer.MAX_VALUE, open.maxFrameSize().longValue());
        if (remoteMaxFrameSize < AmqpFraming.MIN_MAX_FRAME_SIZE) {
            closeWithError(AmqpError.of(AmqpError.FRAME_SIZE_TOO_SMALL,
                    "a max-frame-size of " + remoteMaxFrameSize + " is below the minimum of "
                            + AmqpFraming.MIN_MAX_FRAME_SIZE));
            return;
        }
        remoteIdleTimeoutMillis = open.idleTimeOutMillis() == null
                ? 0 : open.idleTimeOutMillis().longValue();

        LOG.fine(() -> "AMQP container '" + containerId + "' opened from " + remoteAddress
                + " as " + (principal == null ? "(nobody)" : principal.name()));

        // Decided before this broker's own open is sent and acted on after it. Before, so that a
        // client which has seen the open is already counted: counting afterwards left a moment in
        // which a connection was up and the count did not yet include it, so the figure read just
        // after connecting could be one short. Nothing was over-admitted, but a count that lags is
        // a count nobody can assert on. After, because AMQP has no way to refuse a
        // connection except to open it and close it -- a close means nothing to a peer that has
        // not seen an open. And all of it after SASL, so that who is asking is known: the same
        // order, for the same reason, as the native handshake.
        boolean neverLockedOut = principal != null
                && CommandHandler.isNeverLockedOut(security, principal);
        holdsConnectionSlot = connections.admit(neverLockedOut);

        send(0, new Performative.Open(CONTAINER_ID, null, UInt.of(MAX_FRAME_SIZE),
                UShort.of(255), UInt.of(IDLE_TIMEOUT_MILLIS), null, null,
                null, null, Map.of(
                        Symbol.of("product"), "RelayMQ",
                        Symbol.of("version"), com.relaymq.server.BrokerVersion.VERSION)));
        out.flush();

        if (!holdsConnectionSlot) {
            Audit.refused(connectionId, remoteAddress,
                    "connection limit of " + connections.max() + " reached");
            closeWithError(AmqpError.of(AmqpError.RESOURCE_LIMIT_EXCEEDED, connections.refusal()));
        }
    }

    /**
     * Counts this connection against {@code limit} from its {@code open} until it ends.
     * Configuration: call it before the first frame is handled.
     */
    public void limitConnections(com.relaymq.server.ConnectionLimit limit) {
        this.connections = Objects.requireNonNull(limit, "limit");
    }

    /** Gives up this connection's place in the count, once, however the connection ended. */
    private void releaseConnectionSlot() {
        if (holdsConnectionSlot) {
            holdsConnectionSlot = false;
            connections.release();
        }
    }

    private void onBegin(int channel, Performative.Begin begin) {
        if (sessions.containsKey(channel)) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "channel " + channel + " already carries a session"));
            return;
        }
        endedHere.remove(channel);
        SessionState session = new SessionState(channel, begin);
        sessions.put(channel, session);
        send(channel, new Performative.Begin(UShort.of(channel), UInt.ZERO,
                UInt.of(SESSION_WINDOW), UInt.of(SESSION_WINDOW), UInt.of(255),
                null, null, null));
        out.flush();
    }

    private void onEnd(int channel, Performative.End end) {
        SessionState session = sessions.remove(channel);
        if (session == null) {
            closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                    "channel " + channel + " carries no session to end"));
            return;
        }
        session.releaseEverything();
        send(channel, new Performative.End(null));
        out.flush();
    }

    private void onClose(Performative.Close close) {
        if (close.error() != null) {
            LOG.fine(() -> "AMQP container '" + containerId + "' closed with "
                    + close.error().condition() + ": " + close.error().description());
        }
        releaseEverything();
        send(0, new Performative.Close(null));
        out.flush();
        closed = true;
        out.closeWhenFlushed();
    }

    private SessionState session(int channel) {
        SessionState session = sessions.get(channel);
        if (session == null) {
            throw new IllegalStateException("channel " + channel + " carries no session");
        }
        return session;
    }

    /**
     * Ends the connection with an error.
     *
     * <p>Everything this connection held goes back on its queues first. A connection closed on a
     * protocol error is exactly the case where messages would otherwise sit leased until their
     * visibility timeouts lapsed, for no reason anyone could see.
     */
    public void closeWithError(AmqpError error) {
        if (closed) {
            return;
        }
        LOG.fine(() -> "closing AMQP connection from " + remoteAddress + ": "
                + error.condition() + " " + error.description());
        for (SessionState session : sessions.values()) {
            session.leaveCommitsInDoubt();
        }
        releaseEverything();
        closed = true;
        closing = true;
        if (!opened) {
            // No close was sent, because a close means nothing to a peer that has seen no open.
            // There is nothing for it to read, so nothing to wait for.
            out.closeWhenFlushed();
            return;
        }
        send(0, new Performative.Close(error));
        out.flush();
        // "After writing this frame the peer SHOULD continue to read from the connection until
        // it receives the partner's close frame" (AMQP 1.0, 2.4.3), with a timeout. Not doing so
        // cost a client its reason, once, in a build on Windows: a Qpid connection
        // refused for the connection limit reported "an established connection was aborted"
        // instead of the limit. What fits is that the client had sent its next frame on seeing
        // the broker's open, the frame met a socket already closed, and the reset that came back
        // discarded the close the client had not yet read -- which Windows does and Linux does
        // not. That sequence is reasoned from the symptom; AmqpCloseTest holds the behaviour.
        awaitingPeerClose = true;
        out.closeOncePeerHasClosed();
    }

    /**
     * Called when the socket has gone.
     *
     * <p>Hands back everything this connection had in flight, rather than waiting for leases to
     * lapse. A client that vanishes mid-delivery must not leave its messages invisible for a
     * visibility timeout; the timeout is the backstop, not the mechanism.
     */
    public void onDisconnect() {
        closed = true;
        releaseEverything();
    }

    private void releaseEverything() {
        // Here because every way a connection ends comes through here: a close from the peer, a
        // close with an error from this side, and a socket that simply went.
        releaseConnectionSlot();
        for (SessionState session : sessions.values()) {
            session.releaseEverything();
        }
        sessions.clear();
    }

    /**
     * Tells this connection a queue has messages.
     *
     * <p>Called from whichever thread put the message, with the queue manager's lock held, so it
     * does no work: the caller of this method is responsible for having arrived on this channel's
     * own executor. See {@link AmqpChannelHandler}.
     */
    public void onQueueActivity(String queue) {
        if (closed) {
            return;
        }
        for (SessionState session : List.copyOf(sessions.values())) {
            session.pump(queue);
        }
        out.flush();
    }

    /**
     * Tells this connection that the broker has stopped leading and has none of what it had before.
     *
     * <p>Closed, because nothing on it is true any longer: what it was sent may have the ids of other
     * messages, and what it subscribed to may be gone. A consumer that only waits would never ask, and
     * so never hear.
     */
    public void onForgotten() {
        if (!opened) {
            return; // It has nothing here yet, and hears who leads when it asks for something.
        }
        closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED,
                new NotLeaderException("go on with this connection",
                        manager.replicationState().leaderId()).getMessage()));
    }

    /**
     * Closes this connection because the leadership that its answers were waiting on has ended.
     *
     * <p>What was sent may be in the log of whoever leads next and may have been discarded. Nobody here
     * will ever know, and AMQP has a way to say exactly that: the connection goes and the deliveries
     * were never settled. A client that reconnects by itself then sends them again, to the broker named
     * here, which no outcome on a delivery would have made it do. The connection was not going to be of
     * any more use; see {@link #onForgotten}.
     */
    private void leadershipEnded(long epoch) {
        String leader = manager.replicationState().leaderId();
        closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED, "this broker stopped leading epoch "
                + epoch + " before enough replicas had what was sent on this connection, so it has not "
                + "been accepted and may have been discarded; send it again to "
                + (leader == null || leader.isBlank()
                        ? "whichever broker leads now" : "the leader, " + leader)));
    }

    /** Closes the connection if its user is no longer who it was when the connection was made. */
    public void onUsersReloaded() {
        if (closed || principal == null || security.authenticator().isCurrent(principal)) {
            return;
        }
        Audit.refused(connectionId, remoteAddress, UsersReloaded.auditReason(principal));
        // Not amqp:unauthorized-access, which a client that reconnects by itself takes for the end of
        // the matter. Its user may only have been given another role. One that has gone, or has another
        // password, is told so when it signs in again.
        closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED, UsersReloaded.REASON));
    }

    /** Pushes whatever credit allows on every link, for instance after a reconnect or a flow. */
    public void pumpAll() {
        if (closed) {
            return;
        }
        for (SessionState session : List.copyOf(sessions.values())) {
            session.pump(null);
        }
        out.flush();
    }

    // ----------------------------------------------------------------------------------------
    // Frame writing
    // ----------------------------------------------------------------------------------------

    private void send(int channel, Performative performative) {
        ByteBuf frame = out.alloc().buffer(64);
        try {
            int size = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_AMQP, channel);
            PerformativeCodec.write(frame, performative);
            AmqpFraming.endFrame(frame, size);
        } catch (RuntimeException e) {
            frame.release();
            throw e;
        }
        out.write(frame);
    }

    private void sendSasl(SaslPerformative performative) {
        ByteBuf frame = out.alloc().buffer(64);
        try {
            int size = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_SASL, 0);
            SaslPerformative.write(frame, performative);
            AmqpFraming.endFrame(frame, size);
        } catch (RuntimeException e) {
            frame.release();
            throw e;
        }
        out.write(frame);
    }

    private void writeBytes(byte[] bytes) {
        ByteBuf buffer = out.alloc().buffer(bytes.length);
        buffer.writeBytes(bytes);
        out.write(buffer);
    }

    /** What a receiving link of this connection is known by while it is away. */
    private AmqpLinkRegistry.LinkId linkId(LinkState link) {
        return new AmqpLinkRegistry.LinkId(principal.name(), containerId, link.name, link.source);
    }

    /** Writes an empty frame, which is AMQP's heartbeat. */
    public void sendHeartbeat() {
        if (closed || !opened) {
            return;
        }
        ByteBuf frame = out.alloc().buffer(AmqpFraming.FRAME_HEADER_BYTES);
        AmqpFraming.writeHeartbeat(frame);
        out.write(frame);
        out.flush();
    }

    // ----------------------------------------------------------------------------------------
    // Sessions
    // ----------------------------------------------------------------------------------------

    /**
     * One session: a window of delivery ids and the links inside it.
     *
     * <p>Delivery ids are per session and are {@linkplain UInt serial numbers}, so they wrap. The
     * windows are what keep a session from being flooded: this broker advertises one and refreshes
     * it as transfers arrive, and respects the peer's before sending.
     */
    private final class SessionState {

        private final int channel;
        private final Map<Long, LinkState> links = new LinkedHashMap<>();

        /**
         * Handles of links this broker closed: ones it refused, and ones it detached later.
         *
         * <p>A refusal is an attach followed by a detach, and a well-behaved client answers with a
         * detach of its own -- for a handle this broker never attached. Treating that as a protocol
         * error would mean every refused link took the whole connection down with it, so the client
         * would see "not-allowed: handle 0 is not attached" instead of the reason its queue was
         * actually refused. Remembered rather than simply tolerating any unknown handle, because a
         * detach for a handle that was never mentioned is still a client that has lost its place.
         * What the client sent on the link before it heard is dropped for the same reason.
         *
         * <p>With the link itself, or null if there never was one. Its sender may be settling what it
         * sent before, and that still counts.
         */
        private final Map<Long, LinkState> refused = new LinkedHashMap<>();

        private long nextOutgoingId;
        private long incomingWindow = SESSION_WINDOW;
        private long nextIncomingId;
        private long remoteIncomingWindow;

        /** Deliveries this broker has sent and the peer has not yet settled. */
        private final NavigableMap<Long, Outgoing> unsettled = new TreeMap<>();

        /** The ones of those whose link has been closed, oldest first; see {@link #leaveBehind}. */
        private final Deque<Long> leftBehind = new ArrayDeque<>();

        /** The ones past that, of which there is only the number left. */
        private final IdRanges forgotten = new IdRanges();

        /**
         * Transactions open on this session: the client's id against the queue manager's own.
         *
         * <p>Per session rather than per connection, which is the narrower of the two readings the
         * specification allows and the one this broker tells clients about: it offers
         * {@code amqp:local-transactions} and not {@code amqp:multi-ssns-per-txn}, so a transaction
         * declared here cannot be used from another session. Keyed by {@link Binary}, which has
         * value equality — an array would make every lookup miss.
         */
        private final Map<Binary, Declared> transactions = new LinkedHashMap<>();

        SessionState(int channel, Performative.Begin begin) {
            this.channel = channel;
            this.nextIncomingId = begin.nextOutgoingId() == null
                    ? 0 : begin.nextOutgoingId().longValue();
            this.remoteIncomingWindow = begin.incomingWindow() == null
                    ? 0 : begin.incomingWindow().longValue();
        }

        /**
         * Sends a frame, if this session is still there to send it on.
         *
         * <p>An answer that waits for the disk can outlive its session, and by then the channel may
         * carry another one, with deliveries of the same numbers.
         */
        private void say(Performative performative) {
            if (sessions.get(channel) == this) {
                send(channel, performative);
            }
        }

        // -- links -------------------------------------------------------------------------

        void onAttach(Performative.Attach attach) throws IOException {
            long handle = attach.handle() == null ? 0 : attach.handle().longValue();
            if (links.containsKey(handle)) {
                closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                        "handle " + handle + " is already attached on this session"));
                return;
            }
            refused.remove(handle);
            boolean clientIsReceiver = attach.isReceiver();
            Terminus terminus = clientIsReceiver ? attach.source() : attach.target();
            Terminus other = clientIsReceiver ? attach.target() : attach.source();

            if (attach.target() != null && attach.target().isCoordinator()) {
                attachCoordinator(attach, handle);
                return;
            }
            if (terminus != null && terminus.isDynamic()) {
                refuseAttach(attach, AmqpError.of(AmqpError.NOT_IMPLEMENTED,
                        "this broker does not create nodes on demand; a dynamic "
                                + (clientIsReceiver ? "source" : "target")
                                + " cannot be honoured, and attaching it would give you a link to "
                                + "a queue that does not exist"));
                return;
            }

            String address = terminus == null ? null : terminus.address();
            boolean isTopic = isTopicTerminus(terminus);
            String recovered = null;
            String deleteOnClose = null;
            Subscription heldSubscription = null;
            if ((address == null || address.isBlank()) && clientIsReceiver) {
                // An attach that names a link and no source at all. This is how the AMQP JMS
                // mapping says "the subscription this link names, whatever it is for" -- a client
                // that has forgotten everything but its own link name, which is exactly what JMS's
                // unsubscribe has: a name and nothing else. Qpid JMS attaches such a link, detaches
                // it closed, and expects the subscription to be gone.
                Subscription held = manager.subscription(
                        subscriptionNameFor(attach, true)).orElse(null);
                if (held != null && mayConsume(held)) {
                    heldSubscription = held;
                    recovered = held.filter().text();
                    address = recovered;
                    isTopic = true;
                    if (terminus == null) {
                        // No source element at all, as against a source with no address. That is the
                        // delete: the link exists to be closed. Marked rather than deleted here,
                        // because a detach that does not close is a client changing its mind, and
                        // AMQP gives it that right.
                        deleteOnClose = held.name();
                    }
                }
            }
            if (address == null || address.isBlank()) {
                refuseAttach(attach, AmqpError.of(AmqpError.INVALID_FIELD,
                        "the " + (clientIsReceiver ? "source" : "target")
                                + " address is the "
                                + (isTopic ? "topic" : "queue")
                                + " to use, and this attach gave none"
                                + (clientIsReceiver
                                        ? "; an attach with no address asks for a durable"
                                                + " subscription this broker does not hold"
                                        : "")));
                return;
            }
            // Before the queue is looked up, as everywhere else: somebody who may not use a name is
            // refused the same whether or not there is anything behind it, or the difference is a
            // way to find out which queues there are.
            //
            // A subscription's own queue needs a rule for its name and one for the topic it holds,
            // and can only be read: see CommandHandler.notForPuts. With the first and not the second,
            // the answer is that there is no such queue, which is what it is when there is none. The
            // audit log has whichever was missing.
            //
            // Asked again each time the link is used: see refusalNow.
            Permission needed = clientIsReceiver ? Permission.CONSUME : Permission.PUT;
            boolean toBeRefused = !isTopic && !clientIsReceiver
                    && Subscription.isSubscriptionQueue(address);
            String lacking = toBeRefused ? lacksByName(needed, address)
                    : lacks(needed, address, isTopic);
            if (lacking != null && (isTopic
                    || !security.policy().isAllowed(principal, needed, address))) {
                String said = isTopic ? lacking : address;
                refuseAttach(attach, AmqpError.of(AmqpError.UNAUTHORIZED_ACCESS,
                        "not authorized to " + needed.name().toLowerCase(java.util.Locale.ROOT)
                                + " on '" + said + "'" + CommandHandler.includedIn(address, said)));
                return;
            }
            if (toBeRefused) {
                refuseAttach(attach, AmqpError.of(AmqpError.NOT_ALLOWED,
                        CommandHandler.notForPuts(address)));
                return;
            }
            if (!isTopic && (lacking != null || manager.queueStats(address).isEmpty())) {
                refuseAttach(attach, AmqpError.of(AmqpError.NOT_FOUND,
                        "there is no queue named '" + address + "' on this broker"));
                return;
            }

            Selector selector = Selector.ALL;
            Map<Symbol, Object> appliedFilter = null;
            if (clientIsReceiver && terminus != null && terminus.filter() != null) {
                try {
                    selector = selectorFrom(terminus.filter());
                } catch (SelectorException e) {
                    // Refused rather than attached-and-ignored. A receiver that asked to be filtered
                    // and was attached anyway would believe the messages it is not shown do not
                    // exist, which is a worse answer than being told the selector is wrong.
                    refuseAttach(attach, AmqpError.of(AmqpError.INVALID_FIELD,
                            "the selector in this attach cannot be read: " + e.getMessage()));
                    return;
                }
                appliedFilter = appliedFilter(terminus.filter());
            }

            // A topic receiver becomes a subscription, and the queue it reads is the subscription's.
            // The selector moves with it: a subscription's selector is applied when a publication is
            // routed, so it must be given to the subscription rather than repeated on every get --
            // and a copy that does not match never reaches the queue at all.
            String subscription = null;
            boolean durableSubscription = false;
            String queue = address;
            String publishTo = null;
            if (isTopic && clientIsReceiver && heldSubscription != null) {
                // Recalled by link name rather than described in the attach, so there is nothing to
                // create and nothing to compare: this *is* the subscription, and composing a name
                // from the attach again would invent a second one -- a transient one, since an
                // attach with no source asks for no durability -- and read from its empty queue.
                subscription = heldSubscription.name();
                durableSubscription = heldSubscription.durable();
                queue = heldSubscription.queueName();
                selector = Selector.ALL;
            } else if (isTopic && clientIsReceiver) {
                durableSubscription = wantsDurableUnsettledState(terminus);
                subscription = subscriptionNameFor(attach, durableSubscription);
                try {
                    manager.createSubscription(new Subscription(subscription,
                            TopicFilter.parse(address), selector.text(), durableSubscription));
                } catch (NotLeaderException e) {
                    closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED, e.getMessage()));
                    return;
                } catch (QueueInTheWayException e) {
                    // Nothing the client does will move it, so somebody has to be told who can.
                    LOG.log(Level.WARNING, "refusing a link: {0}", LogText.text(e.getMessage()));
                    refuseAttach(attach, AmqpError.of(AmqpError.NOT_ALLOWED, e.getMessage()));
                    return;
                } catch (IllegalStateException alreadyThere) {
                    // A durable subscriber reattaching, which is the normal case and not a fault:
                    // the subscription is what it came back for. What it asked for this time is not
                    // compared with what is there, because AMQP gives no way to report the
                    // difference other than refusing the link.
                    //
                    // Whether it may read what is there is another matter, and has not been asked
                    // yet: the check above was of the topic in this attach. The name is a container
                    // id and a link name, which anybody can send.
                    Subscription there = manager.subscription(subscription).orElse(null);
                    if (there == null) {
                        // Gone since: an unsubscribe on another connection was finishing.
                        refuseAttach(attach, AmqpError.of(AmqpError.LINK_DETACH_FORCED,
                                "the subscription of this name was being removed; attach again"));
                        return;
                    }
                    if (!mayConsume(there)) {
                        refuseAttach(attach, AmqpError.of(AmqpError.NOT_ALLOWED,
                                "another subscription is using this container id and link name;"
                                        + " choose another client id or subscription name"));
                        return;
                    }
                    LOG.fine(() -> "reattaching to the existing subscription " + subscriptionOf(attach));
                } catch (TopicException | SelectorException e) {
                    refuseAttach(attach, AmqpError.of(AmqpError.INVALID_FIELD, e.getMessage()));
                    return;
                } catch (IOException e) {
                    refuseAttach(attach, AmqpError.of(AmqpError.INTERNAL_ERROR,
                            "this broker could not record the subscription: " + e.getMessage()));
                    return;
                }
                queue = Subscription.queueNameOf(subscription);
                // Spent. The broker applied it when it routed, so repeating it on every get would
                // walk a queue holding nothing but matches.
                selector = Selector.ALL;
            } else if (isTopic) {
                // A publishing link. There is no queue behind it and nothing to look up: a topic
                // holds nothing, and whether anybody is subscribed is decided per transfer.
                publishTo = address;
                try {
                    TopicAddress.parse(address);
                } catch (TopicException e) {
                    refuseAttach(attach, AmqpError.of(AmqpError.INVALID_FIELD, e.getMessage()));
                    return;
                }
            }

            LinkState link = new LinkState(handle, attach.name(), queue, clientIsReceiver,
                    settleMode(attach.sendSettleMode()));
            link.publishTo = publishTo;
            link.subscription = subscription;
            if (subscription != null && !durableSubscription) {
                link.source = "topic " + address;
            }
            link.durableSubscription = durableSubscription;
            link.recoveredAddress = recovered;
            link.deleteOnClose = deleteOnClose;
            link.twoPhase = secondMode(attach.receiveSettleMode());
            if (clientIsReceiver) {
                link.resumable = keepsItsDeliveries(terminus);
                link.hold = grantedHold(terminus);
                link.selector = selector;
                link.appliedFilter = appliedFilter;
            }
            links.put(handle, link);

            Map<Object, Object> resumed = clientIsReceiver
                    ? resumeHeldDeliveries(link)
                    : keepsClaims(link) ? heldDeliveries(link) : null;
            say(new Performative.Attach(attach.name(), attach.handle(),
                    clientIsReceiver ? Boolean.FALSE : Boolean.TRUE,
                    UByte.of(link.senderSettled ? 1 : 0),
                    UByte.of(link.twoPhase ? 1 : 0),
                    clientIsReceiver ? grantedTerminus(link, terminus) : other,
                    clientIsReceiver ? other : grantedTerminus(link, terminus),
                    resumed == null || resumed.isEmpty() ? null : resumed,
                    link.incompleteUnsettled ? Boolean.TRUE : null,
                    clientIsReceiver ? UInt.ZERO : null,
                    ULong.of(MAX_FRAME_SIZE * 16L),
                    null, null, null));

            if (!clientIsReceiver) {
                // This broker is the receiver, so nothing arrives until it says how much it will
                // take. Granted here rather than lazily: a producer that attached and then waited
                // for a flow that never came would simply hang.
                link.credit = PRODUCER_CREDIT;
                sendFlow(link, false);
            }
            out.flush();
            if (clientIsReceiver) {
                pump(queue);
            }
        }

        /**
         * What this connection has no right to of what an address names, or null if it has a right to
         * all of it. A refusal is audited.
         */
        private String lacks(Permission needed, String address, boolean isTopic) {
            if (!isTopic && lacksByName(needed, address) != null) {
                return address;
            }
            String lacking = isTopic
                    ? security.policy().lacksOnTopics(principal, needed, address)
                    : CommandHandler.lacksOnQueue(security, manager, principal, needed, address);
            if (lacking != null) {
                Audit.denied(connectionId, principal, needed, lacking);
            }
            return lacking;
        }

        /** The same of a queue's name alone, whatever is behind it. */
        private String lacksByName(Permission needed, String queue) {
            if (security.policy().isAllowed(principal, needed, queue)) {
                return null;
            }
            Audit.denied(connectionId, principal, needed, queue);
            return queue;
        }

        /**
         * Why a link that is attached may not be used any longer, or null if it may.
         *
         * <p>Asked before every message in either direction and before every settlement, and not only
         * when the link was attached. A link can stay up for months, and an operator who takes a
         * right away and reloads the policy expects it to be gone. Asking here rather than looking
         * for the links a reload has touched leaves no moment in which one could be missed.
         *
         * <p>A subscription is looked up afresh, because one that has been removed and made again on
         * another topic has the same name and the same queue.
         */
        private AmqpError refusalNow(LinkState link) {
            if (link.isCoordinator) {
                return null;
            }
            boolean allowed;
            if (link.subscription != null) {
                Subscription there = manager.subscription(link.subscription).orElse(null);
                if (there == null) {
                    return AmqpError.of(AmqpError.NOT_FOUND,
                            "the subscription this link reads has been removed");
                }
                allowed = mayConsume(there);
            } else {
                allowed = lacks(link.clientIsReceiver ? Permission.CONSUME : Permission.PUT,
                        link.queue, link.publishTo != null) == null;
            }
            return allowed ? null : AmqpError.of(AmqpError.UNAUTHORIZED_ACCESS, "the right to "
                    + (link.clientIsReceiver ? "consume" : "put") + " on this link was withdrawn");
        }

        /**
         * Whether this connection may read a subscription that was already there.
         *
         * <p>Asked of the topic it is really a subscription to. A refusal goes to the audit log with
         * that topic in it, and to the client without: the caller words it, so as not to say whose
         * subscription it found or what is on it.
         */
        private boolean mayConsume(Subscription there) {
            String lacking = security.policy()
                    .lacksOnTopics(principal, Permission.CONSUME, there.filter().text());
            if (lacking != null) {
                Audit.denied(connectionId, principal, Permission.CONSUME, lacking);
            }
            return lacking == null;
        }

        /**
         * Attaches a transaction coordinator.
         *
         * <p>No permission is checked, and that is a decision rather than an omission. A transaction
         * by itself touches no queue: it is the puts and acknowledgements inside it that do, and
         * each of those is authorized on the link it arrives on. A permission on the coordinator would
         * grant nothing and could only be forgotten.
         */
        private void attachCoordinator(Performative.Attach attach, long handle) {
            if (attach.isReceiver()) {
                refuseAttach(attach, AmqpError.of(AmqpError.INVALID_FIELD,
                        "a coordinator belongs in the target of a sending link; this attach put one "
                                + "where a source belongs, and there is nothing to receive from it"));
                return;
            }
            LinkState link = new LinkState(handle, attach.name(), null, false, false);
            link.isCoordinator = true;
            links.put(handle, link);

            say(new Performative.Attach(attach.name(), attach.handle(),
                    Boolean.TRUE, UByte.of(0), UByte.of(0),
                    attach.source(),
                    Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS)),
                    null, null, null, null, null, null, null));

            // Credit, as for any other sending link: a declare is a message, and a client given
            // none would wait for a flow that never came.
            link.credit = PRODUCER_CREDIT;
            sendFlow(link, false);
            out.flush();
        }

        /**
         * Attaches a link and immediately detaches it with the reason.
         *
         * <p>This is how AMQP says no to a link. The echoed attach carries a null terminus, which
         * is the spec's way of saying the node was not what the client asked for, and the detach
         * carries the error a human will read.
         */
        private void refuseAttach(Performative.Attach attach, AmqpError error) {
            boolean clientIsReceiver = attach.isReceiver();
            refused.put(attach.handle() == null ? 0L : attach.handle().longValue(), null);
            say(new Performative.Attach(attach.name(), attach.handle(),
                    clientIsReceiver ? Boolean.FALSE : Boolean.TRUE,
                    attach.sendSettleMode(), attach.receiveSettleMode(),
                    null, null, null, null,
                    clientIsReceiver ? UInt.ZERO : null,
                    null, null, null, null));
            say(new Performative.Detach(attach.handle(), Boolean.TRUE, error));
            out.flush();
        }

        /**
         * Whether a terminus asked for its unsettled state to outlive a restart.
         *
         * <p>AMQP grades a terminus's durability: 0 nothing, 1 its configuration, 2 its unsettled
         * state as well. Only 2 is a claim about deliveries.
         */
        private boolean wantsDurableUnsettledState(Terminus terminus) {
            return terminus != null && terminus.durable() != null
                    && terminus.durable().longValue() == 2;
        }

        /**
         * Whether a source asked for its deliveries to be kept when its connection goes.
         *
         * <p>AMQP's expiry policies are {@code link-detach}, {@code session-end},
         * {@code connection-close} and {@code never}, and the default is {@code session-end}. A
         * dropped connection satisfies the first three, so under any of them the terminus expires
         * and its deliveries go back on the queue -- which is this broker's behaviour and has been
         * since the AMQP listener existed. Only {@code never} asks to be waited for.
         *
         * <p>So the default is unchanged and nothing is held unless a client said so. That matters
         * more than it looks: Qpid's client prefetches a thousand messages by default, and a broker
         * that kept every dropped link's prefetch would answer a flaky network by making its queues
         * stop moving.
         */
        private boolean keepsItsDeliveries(Terminus terminus) {
            return terminus != null && Terminus.EXPIRY_NEVER.equals(terminus.expiryPolicy());
        }

        /** How long this broker will actually keep them, which is not always what was asked. */
        private Duration grantedHold(Terminus terminus) {
            if (terminus == null || !keepsItsDeliveries(terminus)) {
                return Duration.ZERO;
            }
            if (terminus.timeoutSeconds() == null || terminus.timeoutSeconds().longValue() == 0) {
                return DEFAULT_HOLD;
            }
            Duration asked = Duration.ofSeconds(terminus.timeoutSeconds().longValue());
            return asked.compareTo(MAX_HOLD) > 0 ? MAX_HOLD : asked;
        }

        /**
         * The selector a receiver's filter asks for, or {@link Selector#ALL} if it asks for none.
         *
         * <p>A filter map may hold several entries under names the client chose; the one that matters
         * is whichever carries the selector descriptor. Entries this broker does not recognise are
         * ignored here and dropped from the echo by {@link #appliedFilter}, which is how AMQP has a
         * sender say which filters it actually applied.
         *
         * @throws SelectorException if the selector is there but cannot be parsed
         */
        private Selector selectorFrom(Map<Symbol, Object> filter) {
            for (Object value : filter.values()) {
                if (value instanceof Described described && isSelector(described)) {
                    Object text = described.value();
                    return Selector.parse(text == null ? null : String.valueOf(text));
                }
            }
            return Selector.ALL;
        }

        /** Whether this terminus says its address is a topic. */
        private boolean isTopicTerminus(Terminus terminus) {
            if (terminus == null || terminus.capabilities() == null) {
                return false;
            }
            for (Object capability : terminus.capabilities()) {
                if (TOPIC_CAPABILITY.equals(capability)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * The broker-wide name for the subscription this attach is asking for.
         *
         * <p>A durable one is named after the link, which is what the AMQP JMS mapping does and what
         * makes a durable subscriber able to come back to it: the link name is the only thing a
         * client controls that survives its connection. It is scoped by the container id, because
         * two clients may each call their link {@code durable-sub} and they are not the same
         * subscriber.
         *
         * <p>A non-durable one is named after the connection as well, and numbered, so that it cannot
         * collide with anything: it ends when the link does, and the next link of that name may be to
         * another topic while deliveries from the last one are still out.
         */
        private String subscriptionNameFor(Performative.Attach attach, boolean durable) {
            String name = subscriptionOf(attach);
            return durable ? "amqp|" + containerId + "|" + name
                    : "amqp-transient|" + connectionId + "|" + ++transients + "|" + name;
        }

        private String subscriptionOf(Performative.Attach attach) {
            return attach.name() == null || attach.name().isBlank()
                    ? "link-" + attach.handle()
                    : attach.name();
        }

        /**
         * The filter entries to echo back: the ones that were applied, and no others.
         *
         * <p>AMQP has the sender report the filter it actually applied, and this broker applies only
         * the selector. Echoing an unrecognised filter unchanged -- which is what happened before
         * there were selectors at all -- tells a receiver its filter is in force when it is not, and
         * a receiver that believes that reads the messages it is shown as though they were all there
         * are. Dropping the entry is how it finds out.
         *
         * @return the applied entries, or null when none were
         */
        private Map<Symbol, Object> appliedFilter(Map<Symbol, Object> filter) {
            Map<Symbol, Object> applied = new LinkedHashMap<>();
            filter.forEach((name, value) -> {
                if (value instanceof Described described && isSelector(described)) {
                    applied.put(name, value);
                }
            });
            return applied.isEmpty() ? null : applied;
        }

        private static boolean isSelector(Described described) {
            return SELECTOR_FILTER.equals(described.descriptor())
                    || described.code() == SELECTOR_FILTER_CODE;
        }

        /**
         * The terminus echoed back, carrying the hold and the filter this broker actually granted.
         *
         * <p>Echoing the client's own number back would be the easy thing and the wrong one: a
         * client that asked to be waited for an hour and is told 'yes' would plan around an hour.
         * AMQP has the sender state what it will do, and this is where that is done -- for the
         * hold, for durable unsettled state, and for the filter.
         */
        private Terminus grantedTerminus(LinkState link, Terminus terminus) {
            if (terminus == null) {
                // An attach that carried no source at all, answered from the subscription this
                // broker holds. The echo has to describe that node, because an attach reply whose
                // terminus is null is AMQP's way of saying the node does not exist -- and a peer
                // told that waits for the detach which must follow a refusal. Qpid's unsubscribe
                // sends exactly this attach and then blocks until the node is described back to it.
                if (link.recoveredAddress == null) {
                    return null;
                }
                return new Terminus(true, link.recoveredAddress,
                        UInt.of(link.durableSubscription ? 1 : 0),
                        link.durableSubscription ? Terminus.EXPIRY_NEVER : null,
                        null, null, null, null, null, null, null,
                        List.of(TOPIC_CAPABILITY));
            }
            UInt durable = terminus.durable();
            if (terminus.isSource() && wantsDurableUnsettledState(terminus)) {
                // The source asked that its unsettled state outlive a restart. It will not: a
                // delivery this broker sent and never heard about goes back on the queue when the
                // hold runs out, and after a restart there is no hold at all. Echoed back as 1 --
                // the node and its configuration are durable, its unsettled state is not -- which
                // is AMQP's own way of answering, and better than refusing the link: the client can
                // still consume, still resume within a connection's lifetime, and is told in the
                // field whose purpose is to say so what it did not get.
                durable = UInt.of(1);
            }
            UInt timeout = link.resumable ? UInt.of(link.hold.toSeconds()) : terminus.timeoutSeconds();
            Map<Symbol, Object> filter = link.clientIsReceiver
                    ? link.appliedFilter
                    : terminus.filter();
            String address = link.recoveredAddress != null && terminus.isSource()
                    ? link.recoveredAddress
                    : terminus.address();
            if (durable == terminus.durable() && timeout == terminus.timeoutSeconds()
                    && filter == terminus.filter() && address == terminus.address()) {
                return terminus;
            }
            return new Terminus(terminus.isSource(), address, durable,
                    terminus.expiryPolicy(), timeout, terminus.dynamic(),
                    terminus.dynamicNodeProperties(), terminus.distributionMode(),
                    filter, terminus.defaultOutcome(), terminus.outcomes(),
                    terminus.capabilities());
        }

        /**
         * Takes back the deliveries kept for a reattaching link, and reports them by tag.
         *
         * <p>This is link recovery in the consuming direction. Each delivery is handed back to the
         * link that had it -- same message, same tag -- rather than offered to another consumer, so
         * a consumer that lost its connection mid-work resumes instead of starting again, and the
         * queue behind it does not move on without it.
         *
         * <p>A delivery the core no longer holds is dropped rather than reported: its hold ran out
         * and the message is back on the queue, so saying otherwise would have the client wait for a
         * delivery that is already somebody else's.
         */
        private Map<Object, Object> resumeHeldDeliveries(LinkState link) throws IOException {
            List<AmqpLinkRegistry.HeldDelivery> kept = suspendedLinks.resume(
                    linkId(link), manager.clock().millis());
            if (kept.isEmpty()) {
                return null;
            }
            Map<Object, Object> report = new LinkedHashMap<>();
            for (AmqpLinkRegistry.HeldDelivery held : kept) {
                Optional<Delivery> delivery = manager.resumeDelivery(held.lease());
                if (delivery.isEmpty()) {
                    LOG.fine(() -> "link '" + link.name + "' asked for delivery " + held.tag()
                            + " but its hold had run out; the message has gone back on the queue");
                    continue;
                }
                link.toResume.add(new Resumed(held.tag(), delivery.get()));
                // Make room above it, so no delivery invented on this link from here on can be
                // given the tag of one the client is already holding.
                link.nextTag = Math.max(link.nextTag, tagNumber(held.tag()) + 1);
                // No outcome: this broker handed the message over and never heard how it went, which
                // is exactly what it is about to ask again.
                report.put(held.tag(), null);
            }
            if (report.isEmpty()) {
                return null;
            }
            LOG.fine(() -> "link '" + link.name + "' of container '" + containerId + "' resumed with "
                    + report.size() + " delivery/deliveries still open");
            return report;
        }

        /** 0 first -- settle on accepting; 1 second -- settle once the sender has. */
        private boolean secondMode(UByte receiveSettleMode) {
            return receiveSettleMode != null && receiveSettleMode.intValue() == 1;
        }

        /**
         * The deliveries this broker is already holding for a link, as an attach's unsettled map.
         *
         * <p>This is the whole of link recovery from the client's side: it reattaches a link it had
         * before, and this map is the answer to 'which of my sends arrived'. A tag listed here must
         * not be sent again; a tag missing from it never landed, and must be.
         *
         * <p>Every entry's state is {@code accepted}, because this broker only holds a claim for a
         * delivery it took -- unless its replicas have yet to catch up. Then there is no state, which is
         * how AMQP says that the outcome is not known. The sender resumes the delivery to find out, and
         * the answer to that waits as the first would have. Which claims the replicas are short of is not
         * known here, so it is all or none.
         */
        private Map<Object, Object> heldDeliveries(LinkState link) {
            WriteConcern.Promise promise = writeConcern.beforeWriting();
            List<DeliveryKey> held = new ArrayList<>(
                    manager.unsettledDeliveries(claimant(link), link.name, link.queue));
            if (claimantBefore() != null) {
                held.addAll(manager.unsettledDeliveries(claimantBefore(), link.name, link.queue));
            }
            if (held.isEmpty()) {
                return null;
            }
            Object state = promise.isKept() ? DeliveryState.ACCEPTED : null;
            Map<Object, Object> map = new LinkedHashMap<>();
            for (DeliveryKey key : held) {
                if (map.size() >= MAX_UNSETTLED_IN_ATTACH) {
                    // The map has to fit in a frame. Saying so is part of the protocol: the client
                    // reattaches and asks again rather than assuming this is all of them.
                    link.incompleteUnsettled = true;
                    break;
                }
                map.put(new Binary(key.tag()), state);
            }
            LOG.fine(() -> "link '" + link.name + "' of container '" + containerId + "' resumed with "
                    + map.size() + " delivery/deliveries already held");
            return map;
        }

        private boolean settleMode(UByte sendSettleMode) {
            // 0 unsettled, 1 settled, 2 mixed. Unsettled unless the peer insists on settled: a
            // settled transfer is at-most-once, and choosing that for a client that said 'mixed'
            // would be choosing to lose its messages on a dropped connection.
            return sendSettleMode != null && sendSettleMode.intValue() == 1;
        }

        void onDetach(Performative.Detach detach) {
            long handle = detach.handle() == null ? 0 : detach.handle().longValue();
            LinkState link = links.remove(handle);
            if (link == null) {
                if (refused.containsKey(handle)) {
                    // The client is answering a refusal of ours. Nothing to detach, and nothing
                    // wrong: this broker closed the link when it refused it.
                    LinkState closedHere = refused.remove(handle);
                    if (closedHere != null) {
                        // Or it is closing the link itself and has not been told, because something
                        // it sent is still at the disk. Now, then: the handle is its to use again.
                        sayItIsClosed(closedHere);
                    }
                    return;
                }
                closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                        "handle " + handle + " is not attached on this session"));
                return;
            }
            if (link.isCoordinator) {
                // The resource that was holding the transactions has gone. Rolled back rather than
                // left open: there is no longer any link on which a discharge could arrive.
                rollbackEverything("its coordinator was detached");
            }
            boolean closedForGood = Boolean.TRUE.equals(detach.closed());
            if (keepsClaims(link) && closedForGood) {
                // Closed, not suspended. The client has said it will never resume this link, so the
                // claims it left behind can never be asked about, and keeping them would pin log
                // records nothing can release. A detach that does *not* close says the opposite,
                // and so does a connection that simply drops -- those keep their claims, which is
                // the whole point of the mechanism.
                try {
                    int forgotten = manager.forgetDeliveries(claimant(link), link.name, link.queue)
                            + (claimantBefore() == null ? 0 : manager.forgetDeliveries(
                                    claimantBefore(), link.name, link.queue));
                    if (forgotten > 0) {
                        LOG.fine(() -> "link '" + link.name + "' of container '" + containerId
                                + "' was closed, forgetting " + forgotten + " claimed delivery/ies");
                    }
                } catch (NotLeaderException e) {
                    // Not swallowed like the rest. The claims are its leader's to give up, and a
                    // detach would tell the sender that they were gone. The link has left the session,
                    // so closing the connection does not release what it was in the middle of.
                    link.releaseEverything(false);
                    closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED, e.getMessage()));
                    return;
                } catch (IOException | RuntimeException e) {
                    LOG.log(Level.FINE, "could not forget the claims of link '" + link.name + "'", e);
                }
            }
            link.awaitingSettlement.clear();
            // The client attached a link to this subscription with no source and has now closed it,
            // which is how JMS's unsubscribe reaches a broker over AMQP. Everything waiting on the
            // subscription goes with it, which is what unsubscribe means.
            //
            // If it still may. The right was there when the link was attached, which can be long ago.
            String durableToRemove =
                    link.deleteOnClose != null && closedForGood ? link.deleteOnClose : null;
            AmqpError refusal = null;
            if (durableToRemove != null
                    && !manager.subscription(durableToRemove).map(this::mayConsume).orElse(true)) {
                durableToRemove = null;
                refusal = AmqpError.of(AmqpError.UNAUTHORIZED_ACCESS,
                        "the right to remove this subscription was withdrawn");
            }
            if (closedForGood && link.clientIsReceiver) {
                // Nothing of this link survives, so nothing may be kept for it. AMQP's own rule,
                // and the one that bounds the holding: a client that says it will never resume
                // cannot leave messages nobody else can have.
                releaseHeld(manager, suspendedLinks.forget(linkId(link)));
            }
            link.releaseEverything(!closedForGood);
            leaveBehind(link);
            detachOnceRemoved(durableToRemove,
                    new Performative.Detach(detach.handle(), detach.closed(), refusal));
        }

        /** Sends a detach, after removing the subscription it asked to be rid of if it did. */
        private void detachOnceRemoved(String durableToRemove, Performative.Detach detach) {
            if (durableToRemove == null) {
                say(detach);
                out.flush();
                return;
            }

            // Off this thread, and the answer held until it is done.
            //
            // Removing a subscription waits for every appended record to have been applied, and this
            // connection's own applies run on this very thread. Calling it here is therefore a thread
            // waiting for work that only it can run: the broker hung exactly so, with this thread
            // parked in awaitAppliedLog and the queue manager's close parked behind it for ever,
            // because that wait swallows interrupts to keep one away from the log's channel.
            //
            // The detach is answered only once the removal has finished, which costs a round trip's
            // worth of latency and is not optional: JMS says a subscription is gone when unsubscribe
            // returns, and unsubscribe returns when this detach arrives. Answering first would let an
            // application unsubscribe and immediately re-subscribe under the same name and be given
            // the subscription it had just removed.
            noteWriteInFlight();
            Runnable answer = () -> continueOnOwnThread(() -> say(detach));
            try {
                blocking.execute(() -> {
                    try {
                        manager.deleteSubscription(durableToRemove);
                    } catch (IOException | RuntimeException e) {
                        LOG.log(Level.WARNING, "a client closed a link asking to remove the durable"
                                + " subscription " + durableToRemove, e);
                    }
                    answer.run();
                });
            } catch (RejectedExecutionException e) {
                // The broker is stopping. The client still gets its detach -- the link is gone here
                // whatever happens to the subscription -- and the subscription stays, which recovery
                // will find and which an administrator can remove. The alternative, running the
                // removal here instead, is the deadlock this whole arrangement exists to avoid.
                LOG.log(Level.WARNING, "could not schedule the removal of a subscription for a "
                        + "closing link; it remains defined", e);
                answer.run();
            }
        }

        // -- flow --------------------------------------------------------------------------

        void onFlow(Performative.Flow flow) {
            if (flow.nextIncomingId() != null) {
                remoteIncomingWindow = flow.nextIncomingId().longValue()
                        + orZero(flow.incomingWindow()) - nextOutgoingId;
            } else {
                remoteIncomingWindow = orZero(flow.incomingWindow());
            }

            if (flow.handle() == null) {
                // A session-level flow: a window update and nothing more.
                if (Boolean.TRUE.equals(flow.echo())) {
                    sendSessionFlow();
                }
                pump(null);
                return;
            }
            LinkState link = links.get(flow.handle().longValue());
            if (link == null) {
                // A flow for a link that has gone. Not an error: the detach and the flow crossed.
                return;
            }
            if (link.clientIsReceiver) {
                // The peer is telling this broker how much it will take. delivery-count is the
                // peer's view of how many have gone; credit counts from there, so the two together
                // say where the window now ends regardless of what crossed on the wire.
                long peerDeliveryCount = flow.deliveryCount() == null
                        ? link.deliveryCount : flow.deliveryCount().longValue();
                link.credit = peerDeliveryCount + orZero(flow.linkCredit()) - link.deliveryCount;
                link.drain = Boolean.TRUE.equals(flow.drain());
                // pumpLink finishes a drain itself when the queue runs dry, which is where the
                // remaining credit is consumed and the peer told it has reached the end.
                pump(link.queue);
                out.flush();
            } else if (Boolean.TRUE.equals(flow.echo())) {
                sendFlow(link, true);
                out.flush();
            }
        }

        private void sendSessionFlow() {
            say(new Performative.Flow(UInt.of(nextIncomingId), UInt.of(incomingWindow),
                    UInt.of(nextOutgoingId), UInt.of(SESSION_WINDOW),
                    null, null, null, null, null, null, null));
            out.flush();
        }

        private void sendFlow(LinkState link, boolean includeDrain) {
            say(new Performative.Flow(UInt.of(nextIncomingId), UInt.of(incomingWindow),
                    UInt.of(nextOutgoingId), UInt.of(SESSION_WINDOW),
                    UInt.of(link.handle), UInt.of(link.deliveryCount),
                    UInt.of(Math.max(0, link.credit)),
                    link.clientIsReceiver ? UInt.of(available(link)) : null,
                    includeDrain && link.drain ? Boolean.TRUE : null, null, null));
        }

        private long available(LinkState link) {
            return manager.queueStats(link.queue)
                    .map(stats -> (long) stats.depth())
                    .orElse(0L);
        }

        private long orZero(UInt value) {
            return value == null ? 0 : value.longValue();
        }

        // -- delivery ----------------------------------------------------------------------

        /**
         * Sends what credit and the session window allow.
         *
         * @param queue the queue that just became busy, or null to pump every link
         */
        void pump(String queue) {
            for (LinkState link : List.copyOf(links.values())) {
                if (!link.clientIsReceiver) {
                    continue;
                }
                if (queue != null && !queue.equals(link.queue)) {
                    continue;
                }
                pumpLink(link);
            }
        }

        private void pumpLink(LinkState link) {
            while (link.credit > 0 && remoteIncomingWindow > 0 && !closed && !closing) {
                AmqpError refusal = refusalNow(link);
                if (refusal != null) {
                    detachWithError(link, refusal);
                    return;
                }
                if (!link.toResume.isEmpty()) {
                    // Before anything new. These are deliveries this consumer already has open, and
                    // handing it fresh work while its own unfinished deliveries wait would be a poor
                    // reading of what it asked for when it said the link could be resumed.
                    Resumed resumed = link.toResume.remove(0);
                    deliver(link, resumed.delivery(), resumed.tag());
                    continue;
                }
                Optional<Delivery> next;
                try {
                    next = manager.take(link.queue, link.selector);
                } catch (IOException e) {
                    LOG.log(Level.WARNING, "could not read " + link.queue + " for AMQP delivery", e);
                    return;
                } catch (IllegalArgumentException e) {
                    // The queue was deleted out from under the link.
                    detachWithError(link, AmqpError.of(AmqpError.NOT_FOUND, e.getMessage()));
                    return;
                } catch (IllegalStateException e) {
                    // Leadership was lost. Nothing more goes out on this connection.
                    closeWithError(AmqpError.of(AmqpError.CONNECTION_FORCED, e.getMessage()));
                    return;
                }
                if (next.isEmpty()) {
                    if (link.drain && link.credit > 0) {
                        link.deliveryCount += link.credit;
                        link.credit = 0;
                        sendFlow(link, true);
                    }
                    return;
                }
                deliver(link, next.get());
            }
        }

        private void deliver(LinkState link, Delivery delivery) {
            deliver(link, delivery, null);
        }

        /**
         * Writes one delivery.
         *
         * @param existingTag the tag this delivery already went out under, when it is being resumed
         *                    rather than sent for the first time. It has to be the same tag: that is
         *                    what tells the consumer this is the delivery it is already holding and
         *                    not a second copy of the message. The delivery <em>id</em> is new,
         *                    because ids are numbered within a session and the old session is gone.
         */
        private void deliver(LinkState link, Delivery delivery, Binary existingTag) {
            long deliveryId = nextOutgoingId;
            byte[] encoded = AmqpMessageMapping.toWire(delivery.message());
            boolean resume = existingTag != null;
            byte[] tag = resume ? existingTag.bytes() : deliveryTag(link.nextTag++);

            if (!link.senderSettled) {
                // The message's queue and not the link's, which differ for a resumed delivery of a
                // subscription that is not durable: that is still on the queue of the old connection.
                Outgoing sent = new Outgoing(link, deliveryId, delivery.leased(), new Binary(tag));
                unsettled.put(deliveryId, sent);
                link.inFlight.put(sent.lease().messageId(), sent);
            }
            sendTransfer(link, deliveryId, tag, encoded, link.senderSettled, resume);
            link.deliveryCount++;
            link.credit--;
            nextOutgoingId++;
            remoteIncomingWindow--;

            if (link.senderSettled) {
                // At-most-once, because the client asked for it: the message is gone from the queue
                // the moment it is written to the socket, and a connection that drops in between
                // loses it. Acknowledged here so the broker's view matches that.
                //
                // Nothing waits for this one. The transfer has already gone out and no frame is owed
                // in answer, so there is no client-visible event to hold back -- which is exactly
                // what at-most-once means. Giving the thread back still matters, because a consumer
                // draining a queue this way would otherwise pay a force per message on it.
                try {
                    CompletableFuture<Void> settled = manager.acknowledgeAsync(
                            delivery.leased(), LogRecord.AUTOCOMMIT, self).durable();
                    noteWriteInFlight();
                    settled.whenComplete((ignored, failure) -> continueOnOwnThread(() -> {
                        if (failure != null) {
                            LOG.log(Level.WARNING, "could not settle a pre-settled AMQP delivery",
                                    failure);
                        }
                    }));
                } catch (IOException | RuntimeException e) {
                    LOG.log(Level.WARNING, "could not settle a pre-settled AMQP delivery", e);
                }
            }
        }

        private byte[] deliveryTag(long number) {
            return new byte[]{
                    (byte) (number >>> 24), (byte) (number >>> 16),
                    (byte) (number >>> 8), (byte) number};
        }

        /**
         * The number a tag this broker minted was made from, or -1 for anything else.
         *
         * <p>Only this broker's own four-byte tags can collide with the ones it is about to invent,
         * so a tag of any other shape needs no room made for it.
         */
        private long tagNumber(Binary tag) {
            byte[] bytes = tag.bytes();
            if (bytes.length != 4) {
                return -1;
            }
            return ((long) (bytes[0] & 0xFF) << 24) | ((bytes[1] & 0xFF) << 16)
                    | ((bytes[2] & 0xFF) << 8) | (bytes[3] & 0xFF);
        }

        /**
         * Writes one delivery, splitting it across frames if it does not fit in one.
         *
         * <p>A peer's {@code max-frame-size} is a hard limit, not a hint: a frame over it is a
         * connection error at the far end. The split is on the encoded message's bytes, with
         * {@code more} set on every frame but the last, and the delivery id and tag on the first —
         * the continuation frames carry the handle and nothing else they need not.
         */
        private void sendTransfer(LinkState link, long deliveryId, byte[] tag, byte[] body,
                                  boolean settled, boolean resume) {
            int offset = 0;
            boolean first = true;
            while (true) {
                int room = remoteMaxFrameSize - AmqpFraming.FRAME_HEADER_BYTES
                        - transferHeaderBytes(first, tag);
                if (room <= 0) {
                    closeWithError(AmqpError.of(AmqpError.FRAME_SIZE_TOO_SMALL,
                            "a max-frame-size of " + remoteMaxFrameSize
                                    + " leaves no room for a transfer's own header"));
                    return;
                }
                int remaining = body.length - offset;
                boolean last = remaining <= room;
                int chunk = last ? remaining : room;

                ByteBuf frame = out.alloc().buffer(chunk + 64);
                try {
                    int size = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_AMQP, channel);
                    PerformativeCodec.write(frame, new Performative.Transfer(
                            UInt.of(link.handle),
                            first ? UInt.of(deliveryId) : null,
                            first ? new Binary(tag) : null,
                            first ? UInt.ZERO : null,
                            first && settled ? Boolean.TRUE : null,
                            last ? null : Boolean.TRUE,
                            null, null,
                            first && resume ? Boolean.TRUE : null,
                            null, null));
                    frame.writeBytes(body, offset, chunk);
                    AmqpFraming.endFrame(frame, size);
                } catch (RuntimeException e) {
                    frame.release();
                    throw e;
                }
                out.write(frame);

                offset += chunk;
                first = false;
                if (last) {
                    return;
                }
            }
        }

        /** A generous upper bound on a transfer performative's own encoded length. */
        private int transferHeaderBytes(boolean first, byte[] tag) {
            return first ? 48 + tag.length : 24;
        }

        // -- incoming ----------------------------------------------------------------------

        void onTransfer(Performative.Transfer transfer, ByteBuf payload) throws IOException {
            nextIncomingId++;
            incomingWindow--;
            if (incomingWindow <= SESSION_WINDOW / 2) {
                incomingWindow = SESSION_WINDOW;
                sendSessionFlow();
            }

            long handle = transfer.handle() == null ? 0 : transfer.handle().longValue();
            LinkState link = links.get(handle);
            if (link == null) {
                if (refused.containsKey(handle)) {
                    // Sent before the sender heard that this link was closed. Nothing is said about
                    // it, and the sender knows from the detach that nothing will be. It may commit
                    // before it has heard, so the transaction this was for has to know as well.
                    if (!transfer.isAborted()) {
                        spoil(transfer.state(), "its link had been closed");
                    }
                    return;
                }
                closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                        "a transfer arrived for handle " + handle + ", which is not attached"));
                return;
            }
            if (link.clientIsReceiver) {
                closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED,
                        "a transfer arrived on link '" + link.name
                                + "', on which this broker is the sender"));
                return;
            }

            if (transfer.isAborted()) {
                // The sender gave up partway. The partial message is dropped and the credit given
                // back; nothing is stored, and no disposition is owed for a delivery that was
                // withdrawn.
                if (link.partial != null) {
                    link.partial.release();
                    link.partial = null;
                }
                link.partialDeliveryId = -1;
                link.partialState = null;
                link.partialTag = null;
                link.partialResume = false;
                replenish(link);
                return;
            }

            if (link.partial == null) {
                if (transfer.deliveryId() != null) {
                    link.partialDeliveryId = transfer.deliveryId().longValue();
                }
                link.partialSettled = false;
                // Which transaction this delivery belongs to, if any, and what it is called. From the
                // first frame of a fragmented message and no other: the rest need not say any of it
                // again, and one that says a part of it again does not mean that the rest is gone.
                link.partialState = transfer.state();
                link.partialTag = transfer.deliveryTag();
                link.partialResume = Boolean.TRUE.equals(transfer.resume());
                link.partial = out.alloc().buffer(payload.readableBytes() + 64);
            }
            // Settled is the exception. A sender may say it on any frame, and need say it only once.
            link.partialSettled |= transfer.isSettled();
            link.partial.writeBytes(payload);

            if (transfer.hasMore()) {
                if (link.partial.readableBytes() > MAX_FRAME_SIZE * 256) {
                    closeWithError(AmqpError.of(AmqpError.RESOURCE_LIMIT_EXCEEDED,
                            "a fragmented message exceeded " + (MAX_FRAME_SIZE * 256) + " bytes"));
                    return;
                }
                return;
            }

            ByteBuf assembled = link.partial;
            link.partial = null;
            long deliveryId = link.partialDeliveryId;
            boolean presettled = link.partialSettled;
            Object state = link.partialState;
            Binary tag = link.partialTag;
            boolean resume = link.partialResume;
            link.partialState = null;
            link.partialTag = null;
            link.partialResume = false;
            try {
                AmqpError refusal = refusalNow(link);
                if (refusal != null) {
                    // The delivery and then the link. A sender that settled this one itself is told
                    // nothing about it, so the link is the only way it can find out.
                    reject(deliveryId, presettled, refusal);
                    spoil(state, refusal.description());
                    detachWithError(link, refusal);
                } else if (link.isCoordinator) {
                    coordinate(link, assembled, deliveryId, presettled);
                } else {
                    store(link, assembled, deliveryId, presettled, state, tag, resume);
                }
            } finally {
                assembled.release();
            }
            replenish(link);
        }

        private void store(LinkState link, ByteBuf assembled, long deliveryId, boolean presettled,
                           Object state, Binary tag, boolean resume) throws IOException {
            // Before looking whether it is here already, as well as before writing it.
            WriteConcern.Promise promise = writeConcern.beforeWriting();
            DeliveryKey claimed = claimOf(link, tag);
            if (claimed != null) {
                OptionalLong already = alreadyHere(link, claimed);
                if (already.isPresent()) {
                    // This exact delivery is already here. Answered without decoding the body,
                    // which is not only cheaper: a sender resuming a delivery purely to settle it
                    // is allowed to send no body at all, and decoding one would reject the very
                    // frame that was about to resolve it.
                    LOG.fine(() -> "link '" + link.name + "' re-sent delivery " + claimed
                            + ", already stored as message " + already.getAsLong());
                    if (presettled) {
                        // Sent as settled, so the sender will say nothing more about it.
                        giveUp(link, claimed);
                        return;
                    }
                    link.awaitingSettlement.put(deliveryId, claimed);
                    // Being here is not enough to be told so. The sender may be asking again because
                    // the replicas did not have it the first time, and they may not have it now.
                    CompletableFuture<WriteConcern.Outcome> kept = promise.kept();
                    if (kept.isDone()) {
                        answerStored(link, deliveryId, false, DeliveryState.ACCEPTED, false,
                                kept.join(), promise);
                        return;
                    }
                    noteWriteInFlight();
                    link.unanswered++;
                    kept.thenAccept(outcome -> continueOnOwnThread(() -> {
                        link.unanswered--;
                        answerStored(link, deliveryId, false, DeliveryState.ACCEPTED, false,
                                outcome, promise);
                    }));
                    return;
                }
                if (resume) {
                    // Resuming something this broker never had. Stored as new rather than refused:
                    // the alternative is to drop a message on the sender's word that it already sent
                    // it, and a message wrongly stored twice is recoverable where one dropped is not.
                    LOG.fine(() -> "link '" + link.name + "' resumed delivery " + claimed
                            + ", which this broker does not hold; treating it as new");
                }
            }
            // A delivery sent as settled is one its sender has given up already. A claim on it would
            // never be released, and would answer for the next message under the same tag.
            DeliveryKey claim = presettled ? null : claimed;

            // Asked before anything is written, so that a leader without its replicas says so at once
            // and has nothing to be unsure about. Of a sender that will hear it: one that sent this
            // settled is promised nothing, and is better served by one disk than by none.
            String unreplicated = presettled ? null : writeConcern.refusal();
            if (unreplicated != null) {
                // As for a full queue, below, and for the same reason: nothing is wrong with the
                // message or the link, and it can be sent again once there is a replica to take it.
                refuse(deliveryId, false, state,
                        AmqpError.of(AmqpError.RESOURCE_LIMIT_EXCEEDED, unreplicated));
                return;
            }

            byte[] encoded = new byte[assembled.readableBytes()];
            assembled.getBytes(assembled.readerIndex(), encoded);

            AmqpMessage decoded;
            try {
                decoded = AmqpMessage.decode(assembled);
            } catch (AmqpDecodeException e) {
                // The frame was well formed and the message inside it was not. That is the sender's
                // mistake, not a framing failure, so the delivery is rejected and the connection
                // stays up.
                refuse(deliveryId, presettled, state, AmqpError.of(AmqpError.DECODE_ERROR,
                        "the message could not be decoded: " + e.getMessage()));
                return;
            }

            Binary txnId = Transactions.txnIdOf(state);
            long txn = LogRecord.AUTOCOMMIT;
            if (txnId != null) {
                Declared declared = transactions.get(txnId);
                if (declared == null) {
                    reject(deliveryId, presettled, AmqpError.of(Transactions.UNKNOWN_ID,
                            "this transfer names transaction " + txnId
                                    + ", which is not open on this session"));
                    return;
                }
                txn = declared.txnId;
            }

            AmqpMessageMapping.Stored stored = AmqpMessageMapping.toStored(encoded, decoded);
            CompletableFuture<Long> accepted;
            try {
                if (link.publishTo != null) {
                    // A publication carries no claim. A claim identifies one stored message and a
                    // publication is none or several, so there is nothing for a sender to resend
                    // against -- see the README's known limits, which say what a topic sender gets
                    // instead. The count the publication reached is mapped away: the frame the
                    // sender is owed is an accepted, and AMQP has no field for "how many
                    // subscribers".
                    accepted = manager.publishAsync(link.publishTo, stored.body(),
                            stored.putOptions(txn, null), self)
                            .thenApply(result -> (long) result.delivered());
                } else {
                    accepted = manager.putAsync(link.queue, stored.body(),
                            stored.putOptions(txn, claim), self);
                }
            } catch (TopicException e) {
                refuse(deliveryId, presettled, state,
                        AmqpError.of(AmqpError.INVALID_FIELD, e.getMessage()));
                return;
            } catch (MessageTooLargeException e) {
                refuse(deliveryId, presettled, state,
                        AmqpError.of(AmqpError.MESSAGE_SIZE_EXCEEDED, e.getMessage()));
                return;
            } catch (IllegalArgumentException e) {
                refuse(deliveryId, presettled, state,
                        AmqpError.of(AmqpError.NOT_FOUND, e.getMessage()));
                return;
            } catch (ResourceLimitException e) {
                // A full queue, or a broker short of disk. Rejected on the delivery and not on the
                // link: the sender did nothing wrong and the link is fine, so it keeps its link and
                // its credit and can send the same message again once there is room. The condition
                // is the one AMQP has for exactly this.
                refuse(deliveryId, presettled, state,
                        AmqpError.of(AmqpError.RESOURCE_LIMIT_EXCEEDED, e.getMessage()));
                return;
            } catch (IllegalStateException e) {
                // Includes the ceiling on claimed deliveries, which is a resource limit and reads
                // as one: a sender that never settles is told, rather than quietly cut off.
                refuse(deliveryId, presettled, state, AmqpError.of(
                        claim != null && e.getMessage() != null && e.getMessage().contains("unsettled")
                                ? AmqpError.RESOURCE_LIMIT_EXCEEDED
                                : AmqpError.NOT_ALLOWED,
                        e.getMessage()));
                return;
            }
            if (claim != null) {
                // Recorded before the wait, not in the continuation. A sender does not have to wait
                // for the answer to settle a delivery it has stopped caring about, and the
                // disposition saying so arrives on this same thread: a claim noted later would be
                // noted after the frame that gives it up, and the broker would hold one that nobody
                // will ever release. The queue manager knows of it from now as well.
                link.awaitingSettlement.put(deliveryId, claim);
            }

            Object outcome = txnId == null
                    ? DeliveryState.ACCEPTED
                    : Transactions.transactionalState(txnId, DeliveryState.ACCEPTED);
            // The replicas are waited for where being told means that the message will last. Accepted
            // into a transaction it lasts if the transaction does, and the discharge waits for that.
            boolean promises = !presettled && txnId == null;
            noteWriteInFlight();
            link.unanswered++;
            accepted.thenCompose(id -> promises ? promise.kept() : ON_REPLICAS)
                    .whenComplete((replicated, failure) -> continueOnOwnThread(() -> {
                link.unanswered--;
                if (failure != null) {
                    // The record did not reach the disk, so the message did not happen. Said as a
                    // rejection rather than dropped: a sender told nothing waits for this delivery
                    // for as long as it is willing to.
                    if (claim != null) {
                        link.awaitingSettlement.remove(deliveryId);
                    }
                    reject(deliveryId, presettled, AmqpError.of(AmqpError.INTERNAL_ERROR,
                            "this broker could not store the message: " + rootMessage(failure)));
                    goOnWith(link);
                    return;
                }
                // Accepted only now, and now is once the record is on the disk and on the replicas
                // it was to reach -- the same line a native put is answered at. Inside a
                // transaction the outcome is wrapped in the transactional state, which is how the
                // client is told the broker took the message *into the transaction* rather than onto
                // the queue, provisional until the discharge.
                answerStored(link, deliveryId, presettled, outcome, !senderSettles(link, tag),
                        replicated, promise);
            }));
        }

        /**
         * Tells a sender what became of a message that is on this broker's disk.
         *
         * <p>If the replicas did not have it in time, a sender that settles its own deliveries is left
         * to: the claim stands, so what it sends again under the same tag is recognised, and not stored
         * twice. Any other sender may well store it twice, as when its connection drops.
         *
         * @param settled whether this ends the delivery, as in {@link #settle(long, boolean, Object,
         *                boolean)}
         */
        private void answerStored(LinkState link, long deliveryId, boolean presettled, Object state,
                                  boolean settled, WriteConcern.Outcome outcome,
                                  WriteConcern.Promise promise) {
            switch (outcome) {
                case REPLICATED -> settle(deliveryId, presettled, state, settled);
                case TIMED_OUT -> {
                    // The outcome has no room for a reason, so this is where to look for it.
                    LOG.fine(() -> "a message on link '" + link.name + "' of container '" + containerId
                            + "' is on this broker's disk but did not reach the replicas it needs in "
                            + "time; its sender is told to try again");
                    settle(deliveryId, presettled, DeliveryState.modified(true, false, null), settled);
                }
                case LEADERSHIP_ENDED -> {
                    leadershipEnded(promise.epoch());
                    return;
                }
            }
            goOnWith(link);
        }

        /** What a link is owed once something sent on it has had its answer: its detach, or credit. */
        private void goOnWith(LinkState link) {
            detachIfAnswered(link);
            topUp(link);
        }

        /** Refuses a message, and what it was part of if its sender will not hear that. */
        private void refuse(long deliveryId, boolean presettled, Object state, AmqpError error) {
            reject(deliveryId, presettled, error);
            if (presettled) {
                spoil(state, error.description());
            }
        }

        /**
         * Sees to it that the transaction a message was sent in, if any, is not committed without it.
         *
         * <p>For a sender that is not told about the message, or that may commit before it is. One that
         * is told of a refusal can decide for itself what the rest is worth.
         */
        private void spoil(Object state, String why) {
            Binary txnId = Transactions.txnIdOf(state);
            Declared declared = txnId == null ? null : transactions.get(txnId);
            if (declared != null) {
                declared.spoiled = "a message sent in this transaction was not taken: " + why;
            }
        }

        /**
         * The name this delivery is claimed under, or null if this link does not claim deliveries.
         *
         * <p>The link has to keep claims at all, and the sender has to settle this delivery itself,
         * because otherwise there is no interval in which a claim could be asked about.
         */
        private DeliveryKey claimOf(LinkState link, Binary tag) {
            return keepsClaims(link) && senderSettles(link, tag)
                    ? DeliveryKey.of(claimant(link), link.name, tag.bytes()) : null;
        }

        /**
         * Whether claims are kept for what is sent on this link.
         *
         * <p>Not for a publication, which is no message or several. Nor for a link the client
         * receives on: it may have the same name as one it sends on, and has nothing to say about
         * what was sent there.
         */
        private boolean keepsClaims(LinkState link) {
            return link.twoPhase && !link.clientIsReceiver && link.publishTo == null;
        }

        /**
         * Whether the sender settles this delivery, rather than the broker as it accepts it.
         *
         * <p>It must have given a tag, because that is how it will name the delivery, and one of a
         * legal length -- a check that belongs here rather than in the core, which is given keys and
         * does not negotiate them.
         */
        private boolean senderSettles(LinkState link, Binary tag) {
            return link.twoPhase && tag != null && tag.length() > 0
                    && tag.length() <= DeliveryKey.MAX_TAG_BYTES;
        }

        /**
         * Who claims what is sent on this link: this user, in this container, on this queue.
         *
         * <p>A container id is whatever the client says it is, and so is a link name. Claims filed
         * under those alone could be seen, given up or made in advance by anybody who gave the same
         * two, and a message sent under a tag somebody else had claimed was accepted and dropped.
         *
         * <p>Each part has its length in front, so that no choice of one can be read as another.
         */
        private String claimant(LinkState link) {
            String user = principal.name();
            return CLAIMANT + user.length() + ':' + user
                    + link.queue.length() + ':' + link.queue + containerId;
        }

        /**
         * Who claims were filed under up to 0.3.2: the container alone. None are any longer, and
         * those there are still have to be answered for and released.
         *
         * @return null for a container that calls itself what {@link #claimant} makes, which would
         *         otherwise be given the claims of whoever that is
         */
        private String claimantBefore() {
            return containerId.startsWith(CLAIMANT) ? null : containerId;
        }

        /** The same delivery as an older release would have filed it, or null. */
        private DeliveryKey claimedBefore(LinkState link, DeliveryKey claim) {
            return claimantBefore() == null ? null
                    : DeliveryKey.of(claimantBefore(), link.name, claim.tagNoCopy());
        }

        /** The message this delivery was stored as, if it was. */
        private OptionalLong alreadyHere(LinkState link, DeliveryKey claim) {
            OptionalLong already = manager.recordedDelivery(claim, link.queue);
            DeliveryKey before = claimedBefore(link, claim);
            return already.isPresent() || before == null
                    ? already : manager.recordedDelivery(before, link.queue);
        }

        /**
         * Gives up a claim, and one an older release filed for the same delivery.
         *
         * <p>Both can be there, if brokers of both releases have led in turn. One left behind would
         * answer for the next message under the tag.
         */
        private void giveUp(LinkState link, DeliveryKey claim) throws IOException {
            manager.settleDelivery(claim);
            DeliveryKey before = claimedBefore(link, claim);
            if (before != null && manager.recordedDelivery(before, link.queue).isPresent()) {
                manager.settleDelivery(before);
            }
        }

        // -- the coordinator ---------------------------------------------------------------

        /**
         * Handles a message sent to a coordinator: a declare or a discharge.
         *
         * <p>Both are answered by the {@code disposition} for the message that carried them, which
         * is why a pre-settled one cannot be honoured: the client has asked a question and then
         * declined to hear the answer, and a transaction declared into that silence would be one
         * nobody could ever discharge.
         */
        private void coordinate(LinkState link, ByteBuf assembled, long deliveryId,
                                boolean presettled) throws IOException {
            if (presettled) {
                detachWithError(link, AmqpError.of(AmqpError.INVALID_FIELD,
                        "a message to a coordinator was pre-settled, so its answer -- the "
                                + "transaction id, or the result of the discharge -- could not be "
                                + "delivered to anyone"));
                return;
            }
            Transactions.Request request;
            try {
                request = Transactions.readRequest(AmqpMessage.decode(assembled));
            } catch (AmqpDecodeException e) {
                reject(deliveryId, false,
                        AmqpError.of(AmqpError.DECODE_ERROR, e.getMessage()));
                return;
            }
            switch (request) {
                case Transactions.Declare declare -> declare(declare, deliveryId);
                case Transactions.Discharge discharge -> discharge(link, discharge, deliveryId);
            }
        }

        private void declare(Transactions.Declare declare, long deliveryId) {
            if (declare.globalId() != null) {
                reject(deliveryId, false, AmqpError.of(AmqpError.NOT_IMPLEMENTED,
                        "this broker does not take part in distributed transactions, so it cannot "
                                + "honour the global transaction id " + declare.globalId()
                                + "; declare a local transaction instead"));
                return;
            }
            long open;
            try {
                open = manager.beginTransaction();
            } catch (IllegalStateException e) {
                // Not the leader, or closing. Refused on the link rather than fatally: the client
                // can reconnect to whoever is the leader now.
                reject(deliveryId, false, AmqpError.of(AmqpError.NOT_ALLOWED, e.getMessage()));
                return;
            }
            Binary txnId = Transactions.txnId(open);
            transactions.put(txnId, new Declared(open));
            LOG.fine(() -> "AMQP container '" + containerId + "' declared transaction " + txnId);
            settle(deliveryId, false, Transactions.declared(txnId));
        }

        private void discharge(LinkState link, Transactions.Discharge discharge, long deliveryId)
                throws IOException {
            Declared declared = transactions.remove(discharge.txnId());
            if (declared == null) {
                // Removed before this, or never declared here. Named rather than ignored: a client
                // that discharged twice has lost track of its own state and should be told.
                reject(deliveryId, false, AmqpError.of(Transactions.UNKNOWN_ID,
                        "no transaction " + discharge.txnId() + " is open on this session"));
                return;
            }
            long open = declared.txnId;
            if (!discharge.isFail() && declared.spoiled == null) {
                // A leader without its replicas does not commit. The native port leaves such a
                // transaction open to be tried again; AMQP has no such answer, since a client told that
                // its commit was refused takes the transaction for rolled back. So it is.
                declared.spoiled = writeConcern.refusal();
            }
            if (discharge.isFail() || declared.spoiled != null) {
                // A client that asked for the commit is told it was rolled back. One of the messages
                // it accepted was not its to accept, or one that it sent was not taken, so committing
                // the rest would be half of what it asked for, and the half it was not told about.
                Runnable answer = discharge.isFail()
                        ? () -> settle(deliveryId, false, DeliveryState.ACCEPTED)
                        : () -> reject(deliveryId, false,
                                AmqpError.of(Transactions.ROLLBACK, declared.spoiled));
                CompletableFuture<Void> rolledBack;
                try {
                    rolledBack = manager.rollbackAsync(open, self);
                } catch (IllegalStateException | IllegalArgumentException e) {
                    reject(deliveryId, false, AmqpError.of(Transactions.ROLLBACK, e.getMessage()));
                    return;
                }
                if (rolledBack.isDone() && !rolledBack.isCompletedExceptionally()) {
                    // Nothing was written, so there is nothing to wait for: a transaction that only
                    // read, or only touched non-persistent queues. Answered on this thread, with the
                    // timing it always had.
                    answer.run();
                    return;
                }
                noteWriteInFlight();
                rolledBack.whenComplete((ignored, failure) -> continueOnOwnThread(() -> {
                    if (failure != null) {
                        // The abort record did not reach the disk. Said as a rollback rather than an
                        // internal error because it is still true: a transaction whose abort record
                        // was lost is discarded by replay anyway, so the client's transaction is as
                        // rolled back as it asked to be. What may be wrong is the backout count on
                        // the messages it handed back, and no client can do anything with that.
                        LOG.log(Level.WARNING, "an AMQP rollback did not reach the disk; the "
                                + "transaction is still discarded, but a returned message may be "
                                + "tried once more than its limit allows", failure);
                    }
                    answer.run();
                }));
                return;
            }

            WriteConcern.Promise promise = writeConcern.beforeWriting();
            CompletableFuture<Void> committed;
            try {
                committed = manager.commitAsync(open, self);
            } catch (IllegalStateException | IllegalArgumentException e) {
                // The transaction did not resolve the way the client asked. amqp:transaction:
                // rollback is the condition for exactly that, and is more use to a client than an
                // internal error, because it says what state the transaction is now in.
                reject(deliveryId, false, AmqpError.of(Transactions.ROLLBACK, e.getMessage()));
                return;
            }
            noteWriteInFlight();
            link.unanswered++;
            committed.thenCompose(ignored -> promise.kept())
                    .whenComplete((outcome, failure) -> continueOnOwnThread(() -> {
                if (outcome == WriteConcern.Outcome.LEADERSHIP_ENDED) {
                    leadershipEnded(promise.epoch()); // Which says so of this commit too.
                    return;
                }
                link.unanswered--;
                if (failure != null) {
                    reject(deliveryId, false, AmqpError.of(Transactions.ROLLBACK,
                            "the commit record did not reach the disk, so the transaction did not "
                                    + "commit: " + rootMessage(failure)));
                    goOnWith(link);
                    return;
                }
                if (outcome == WriteConcern.Outcome.TIMED_OUT) {
                    leaveInDoubt(link);
                } else {
                    // Accepted, not 'declared': what is being accepted here is the discharge message,
                    // and for a commit it is accepted only once the commit record is forced, and is
                    // on the replicas it was to reach. The transaction's puts became visible and its
                    // acknowledgements took effect as it was forced.
                    settle(deliveryId, false, DeliveryState.ACCEPTED);
                }
                goOnWith(link);
            }));
        }

        /**
         * Closes a coordinator over a commit whose outcome is not known, instead of answering it.
         *
         * <p>There is no outcome for the discharge that says so. Accepted is a yes. A rejection means
         * that the transaction was rolled back, and Qpid's client reports it as that whatever the
         * condition on it; and it takes {@code modified} and {@code released}, which are not answers to a
         * discharge at all, for a yes. Detaching the coordinator with an error is what the specification
         * has for one that cannot reject, and Qpid's client then fails the commit without saying that
         * anything was rolled back. It attaches another coordinator for the next transaction.
         */
        private void leaveInDoubt(LinkState link) {
            detachWithError(link, AmqpError.of(AmqpError.INTERNAL_ERROR,
                    "the transaction is committed on this broker's disk but that did not reach the "
                            + "replicas it needs in time, so the commit is not acknowledged and may "
                            + "yet be lost; look for what it did before doing it again"));
        }

        /**
         * Says the same for every commit that is still waiting, before this broker closes the connection
         * or ends the session, whatever it does that for.
         *
         * <p>The close by itself would do for most. But Qpid's client, when it is one that reconnects by
         * itself, reports a commit that was cut off by its connection as rolled back.
         */
        private void leaveCommitsInDoubt() {
            List<LinkState> untold = new ArrayList<>(links.values());
            // And the coordinators closed already, whose detach was to come after their answers.
            refused.values().stream().filter(link -> link != null && link.closedBecause != null)
                    .forEach(untold::add);
            for (LinkState link : untold) {
                if (link.isCoordinator && link.unanswered > 0) {
                    link.closedBecause = null;
                    say(new Performative.Detach(UInt.of(link.handle), Boolean.TRUE,
                            AmqpError.of(AmqpError.INTERNAL_ERROR, "this broker is closing the "
                                    + "connection or the session before the commit could be answered, "
                                    + "so it is not known whether the transaction committed; look for "
                                    + "what it did before doing it again")));
                }
            }
        }

        /**
         * Rolls back every transaction still open on this session.
         *
         * <p>Failures are logged and dropped. This runs on the paths where something has already
         * gone -- a detach, an end, a dropped connection -- and there is nobody left to tell.
         *
         * <p>Blocking on purpose, where a discharge that rolls back is not. Nobody is waiting for
         * an answer here, so there is no latency to win; and the caller goes on to hand back this
         * link's open deliveries, which are the very messages a rollback puts back. Deferring the
         * rollback would let those two run in either order against the same in-flight messages. One
         * thread held during a teardown is a cheap way not to have to reason about that.
         */
        private void rollbackEverything(String why) {
            if (transactions.isEmpty()) {
                return;
            }
            transactions.forEach((txnId, declared) -> {
                LOG.fine(() -> "rolling back AMQP transaction " + txnId + " because " + why);
                try {
                    manager.rollback(declared.txnId);
                } catch (IOException | RuntimeException e) {
                    LOG.log(Level.FINE, "could not roll back transaction " + txnId, e);
                }
            });
            transactions.clear();
        }

        private void reject(long deliveryId, boolean presettled, AmqpError error) {
            if (presettled) {
                // Nothing to tell the sender: it settled on the way out and is not listening.
                LOG.fine(() -> "dropping a pre-settled AMQP delivery: " + error.description());
                return;
            }
            settle(deliveryId, false, DeliveryState.rejected(error));
        }

        /** Tells the sender what became of one delivery it sent, and settles it. */
        private void settle(long deliveryId, boolean presettled, Object state) {
            settle(deliveryId, presettled, state, true);
        }

        /**
         * Answers one incoming delivery.
         *
         * <p>{@code settled} is the difference between the two settlement modes. Saying settled ends
         * the delivery here and now, and the broker forgets it. Saying unsettled keeps the delivery
         * open until the sender gives it up, which is what leaves something for a resend to be
         * recognised against -- and is the only reason a sender ever gets a second chance.
         */
        private void settle(long deliveryId, boolean presettled, Object state, boolean settled) {
            if (presettled) {
                return;
            }
            say(new Performative.Disposition(Boolean.TRUE, UInt.of(deliveryId),
                    UInt.of(deliveryId), settled ? Boolean.TRUE : Boolean.FALSE, state, null));
        }

        /**
         * Closes one link with a reason, leaving the connection and its other links alone.
         *
         * <p>For a client that has misused a link rather than the protocol, and for one that may not
         * use it any longer. Taking the connection down would also take down every other session and
         * link on it, which for one bad attach on one session is a punishment the other work did
         * nothing to earn.
         *
         * <p>What is claimed by a sender that settles in two phases stays claimed, as when its
         * connection drops: if the link comes back, so may the deliveries.
         */
        private void detachWithError(LinkState link, AmqpError error) {
            if (!links.remove(link.handle, link)) {
                return; // Closed already, and the handle may be another link's by now.
            }
            refused.put(link.handle, link);
            if (link.isCoordinator) {
                rollbackEverything("its coordinator was detached: " + error.description());
            }
            link.releaseEverything();
            leaveBehind(link);
            link.closedBecause = error;
            detachIfAnswered(link);
        }

        /**
         * Keeps what a closed link had not settled, up to a point.
         *
         * <p>The messages are back on their queue. The client may settle them all the same, not having
         * heard or not having thought of it, and is then told that it is too late: in a transaction
         * that is what stops half of its work from being committed. But it need not say anything, and
         * one that opens and closes consumers all day would leave their deliveries here for as long as
         * its session lasts. Of the oldest there is only the number kept, which is enough to say so.
         */
        private void leaveBehind(LinkState link) {
            for (Outgoing delivery : unsettled.values()) {
                if (delivery.link() == link) {
                    leftBehind.add(delivery.deliveryId());
                }
            }
            while (leftBehind.size() > MAX_LEFT_BEHIND) {
                long oldest = leftBehind.remove();
                if (unsettled.remove(oldest) != null) {
                    forgotten.add(oldest, oldest);
                }
            }
        }

        /**
         * Says that a link is closed, once everything it sent before that has had its answer.
         *
         * <p>A client told first would take what is still at the disk, or on its way to the replicas, for
         * refused along with the rest, and might send it again.
         */
        private void detachIfAnswered(LinkState link) {
            if (link.unanswered == 0) {
                sayItIsClosed(link);
            }
        }

        /** Sends the detach for a link this broker has closed, unless that has been done. */
        private void sayItIsClosed(LinkState link) {
            AmqpError why = link.closedBecause;
            if (why != null) {
                link.closedBecause = null;
                say(new Performative.Detach(UInt.of(link.handle), Boolean.TRUE, why));
                out.flush();
            }
        }

        private void replenish(LinkState link) {
            if (links.get(link.handle) != link) {
                return; // Closed over what it just sent.
            }
            link.deliveryCount++;
            link.credit--;
            topUp(link);
            out.flush();
        }

        /**
         * Lets a sender go on, unless too much of what it sent has yet to be answered.
         *
         * <p>Asked as a message arrives and again as one is answered, however it is answered. One of the
         * two finds that the sender may have more: a link is only passed over with answers outstanding,
         * and each of those comes, or is timed out, or takes the connection with it.
         */
        private void topUp(LinkState link) {
            if (link.credit <= PRODUCER_CREDIT / 2 && link.unanswered < MAX_UNANSWERED
                    && links.get(link.handle) == link) {
                link.credit = PRODUCER_CREDIT;
                sendFlow(link, false);
            }
        }

        // -- dispositions ------------------------------------------------------------------

        /**
         * Applies a receiver's verdict on deliveries it was sent.
         *
         * <p>A disposition covers a <em>range</em> of delivery ids, so one frame can settle a
         * thousand messages, which is most of why AMQP is faster than a protocol that acknowledges
         * one at a time.
         */
        void onDisposition(Performative.Disposition disposition) throws IOException {
            if (Boolean.TRUE.equals(disposition.role())) {
                // From a receiver's point of view this broker is the sender; a disposition with
                // role=receiver is about deliveries this broker sent.
                long first = disposition.first() == null ? 0 : disposition.first().longValue();
                long last = disposition.last() == null ? first : disposition.last().longValue();

                Binary txnId = Transactions.txnIdOf(disposition.state());
                Declared transaction = txnId == null ? null : transactions.get(txnId);
                if (txnId != null && transaction == null) {
                    // The client acknowledged into a transaction this session does not have. The
                    // session is ended rather than the disposition ignored: ignoring it would leave
                    // the client believing its acknowledgement was pending in a transaction, and
                    // ending the session hands every message it was holding back to the queues.
                    endSession(AmqpError.of(Transactions.UNKNOWN_ID,
                            "a disposition named transaction " + txnId
                                    + ", which is not open on this session"));
                    return;
                }

                DeliveryState.Outcome outcome = DeliveryState.outcomeOf(disposition.state());
                // One disposition can settle a whole range, and each acknowledgement in it costs a
                // force. The deliveries leave this session's own books here, on this thread and in
                // the order they were named; only the waiting for the disk is collected up.
                List<CompletableFuture<Void>> waits = new ArrayList<>();
                IdRanges tooLate = forgotten.takeWithin(first, last);
                // The deliveries there are, not every number in the range: that is the client's to
                // choose, and four thousand million of them fit in one frame. Taken out before a link
                // is closed over them, which may forget some.
                List<Outgoing> named = new ArrayList<>();
                idsWithin(unsettled, first, last).forEach(id -> named.add(unsettled.remove(id)));
                Set<LinkState> barred = closeWhatMayNotBeSettled(named);
                if (!tooLate.isEmpty() && outcome.isAccepted()) {
                    notTaken(transaction, "that was closed, and the message given back");
                }
                for (Outgoing delivery : named) {
                    Verdict before = delivery.link().saidBefore(delivery);
                    // Accepted, or it is not transactional work however it was labelled. A release or
                    // a rejection says the consumer is not taking the message, and making that wait
                    // for a commit would hold a message back from every other consumer for as long as
                    // the client kept its transaction open.
                    Declared within = outcome.isAccepted() ? transaction : null;
                    Settlement settlement;
                    if (barred.contains(delivery.link())) {
                        // As on the native port, a consumer that may not read a queue may not say
                        // what becomes of what is on it.
                        settlement = notTaken(within, "the right to consume it was withdrawn");
                    } else {
                        try {
                            settlement = within != null
                                    ? acknowledgeInTransaction(delivery, within, before)
                                    : apply(delivery, outcome, before);
                        } catch (IllegalArgumentException e) {
                            if (manager.queueStats(delivery.lease().queue()).isPresent()) {
                                throw e;
                            }
                            // Its queue has gone since, as a subscription does that was made for a link
                            // when that link is closed. The client may well not have heard.
                            settlement = notTaken(within, "its queue has been removed");
                        }
                    }
                    waits.add(settlement.durable());
                    if (!settlement.took()) {
                        tooLate.add(delivery.deliveryId(), delivery.deliveryId());
                    }
                }
                if (!tooLate.isEmpty()) {
                    LOG.fine(() -> "container '" + containerId
                            + "' settled deliveries that were no longer its own: " + tooLate);
                }

                Runnable answer = () -> {
                    if (!disposition.isSettled()) {
                        // The receiver wants this broker to settle; by now it has.
                        answerSettled(disposition, first, last, tooLate);
                    }
                    pump(null);
                };

                // Answered here when nothing had to wait, which is every release, every rejection
                // and every acknowledgement inside a transaction -- a transactional one is made
                // durable by its commit and has nothing of its own to wait for. Those keep the
                // timing they always had.
                if (settledAlready(waits)) {
                    answer.run();
                    out.flush();
                    return;
                }
                // The settlement this broker sends back must not claim more than the disk has. One
                // continuation for the whole range rather than one per delivery, because the frame
                // that answers it is one frame.
                noteWriteInFlight();
                CompletableFuture.allOf(waits.toArray(new CompletableFuture[0]))
                        .whenComplete((ignored, failure) -> continueOnOwnThread(() -> {
                            if (failure != null) {
                                // The record did not reach the disk, so the message is still in
                                // flight and will be redelivered when its lease lapses. The
                                // disposition is still sent: the client asked this broker to settle
                                // and at-least-once is what it was promised.
                                LOG.log(Level.WARNING, "an AMQP settlement did not reach the disk; "
                                        + "its message will be redelivered", failure);
                            }
                            answer.run();
                        }));
                return;
            }

            // role=sender: the client is talking about deliveries it sent to this broker. In the
            // default settlement mode there is nothing to say -- the broker settled on accepting --
            // and this is where a two-phase sender gives up its claim.
            if (!disposition.isSettled()) {
                // Not a settlement, so nothing has changed. A sender restating an outcome for a
                // delivery this broker already accepted has told it nothing new.
                return;
            }
            long first = disposition.first() == null ? 0 : disposition.first().longValue();
            long last = disposition.last() == null ? first : disposition.last().longValue();
            int released = 0;
            // A link this broker has closed as well. Its sender is finished with the delivery all the
            // same, and will use the tag again if it is ever let back in.
            List<LinkState> senders = new ArrayList<>(links.values());
            refused.values().stream().filter(Objects::nonNull).forEach(senders::add);
            for (LinkState link : senders) {
                for (long id : idsWithin(link.awaitingSettlement, first, last)) {
                    // The sender will not ask about this delivery again, so the broker can stop
                    // being able to answer -- which frees the tag for reuse and unpins the log.
                    giveUp(link, link.awaitingSettlement.remove(id));
                    released++;
                }
            }
            if (released > 0) {
                int count = released;
                LOG.fine(() -> "container '" + containerId + "' settled " + count
                        + " claimed delivery/deliveries");
            }
        }

        /**
         * Closes the links of these deliveries that may not be used any longer, which hands back what
         * they were sent. One that has been detached already may be here too, and is only named.
         */
        private Set<LinkState> closeWhatMayNotBeSettled(List<Outgoing> deliveries) {
            Set<LinkState> asked = new LinkedHashSet<>();
            deliveries.forEach(delivery -> asked.add(delivery.link()));
            Set<LinkState> barred = new LinkedHashSet<>();
            for (LinkState link : asked) {
                AmqpError refusal = refusalNow(link);
                // A subscription that is gone is not a matter of rights, and took its queue with it.
                if (refusal != null
                        && AmqpError.UNAUTHORIZED_ACCESS.equals(refusal.condition())) {
                    barred.add(link);
                    detachWithError(link, refusal);
                }
            }
            return barred;
        }

        /** The delivery ids a map has between two that a client named. A copy, to settle from. */
        private List<Long> idsWithin(NavigableMap<Long, ?> deliveries, long first, long last) {
            return last < first ? List.of()
                    : List.copyOf(deliveries.subMap(first, true, last, true).keySet());
        }

        /**
         * Tells a receiver that what it settled is settled, and what came of it.
         *
         * <p>In the client's own words, except for the deliveries that were no longer its to settle:
         * those are answered `released`, because saying `accepted` back would confirm something that
         * did not happen, and a client that is told can expect to see the message again. One frame for
         * each run of the same answer, which is one frame when all went well.
         */
        private void answerSettled(Performative.Disposition asked, long first, long last,
                                   IdRanges tooLate) {
            if (tooLate.isEmpty()) {
                say(new Performative.Disposition(Boolean.FALSE, asked.first(),
                        asked.last(), Boolean.TRUE, asked.state(), null));
                return;
            }
            long next = first;
            for (Map.Entry<Long, Long> run : tooLate.runs()) {
                sayTheyAreSettled(next, run.getKey() - 1, asked.state());
                sayTheyAreSettled(run.getKey(), run.getValue(), DeliveryState.RELEASED);
                next = run.getValue() + 1;
            }
            sayTheyAreSettled(next, last, asked.state());
        }

        private void sayTheyAreSettled(long first, long last, Object state) {
            if (first <= last) {
                say(new Performative.Disposition(Boolean.FALSE, UInt.of(first),
                        UInt.of(last), Boolean.TRUE, state, null));
            }
        }

        /** What a verdict comes to that changed nothing, and its transaction if it was part of one. */
        private Settlement notTaken(Declared transaction, String why) {
            if (transaction != null) {
                transaction.spoiled =
                        "a message accepted in this transaction was no longer this link's: " + why;
            }
            return new Settlement(false, COMPLETED);
        }

        /**
         * Takes a delivery off its link's books, and says which one the client's verdict is about.
         *
         * <p>Usually that delivery. But a client slower than its prefetch has leases run out on
         * messages it has not got to, and they come back to it down the same link; what it then says
         * about the first delivery of a message comes while the second is waiting behind it. It has
         * dealt with that message, once, and nobody else has it, so the verdict is good for the later
         * delivery too and both are finished with. Held to the first, it would be too late every time,
         * and the message would go round until it was thrown out as abandoned.
         *
         * <p>Only on the same link. A later delivery anywhere else is another consumer's.
         *
         * <p>The later one is still unsettled, because the client has it and will come to it, so what was
         * said is remembered for it; see {@link Verdict}.
         */
        private Outgoing takeLatest(Outgoing delivery) {
            Outgoing latest = delivery.link().inFlight.remove(delivery.lease().messageId());
            return latest == null ? delivery : latest;
        }

        /** Remembers a verdict that was good for a later delivery than the one it was given on. */
        private void remember(Outgoing given, Outgoing latest, boolean accepted, Declared within,
                              Settlement settlement) {
            if (latest.deliveryId() != given.deliveryId()) {
                latest.link().verdicts.put(latest.lease().messageId(),
                        new Verdict(latest.deliveryId(), accepted, within, settlement));
            }
        }

        /** Whether a transaction that a client declared here has not been discharged yet. */
        private boolean isOpen(Declared transaction) {
            return transaction != null
                    && transactions.get(Transactions.txnId(transaction.txnId)) == transaction;
        }

        /**
         * Turns one outcome into one broker action.
         *
         * <p>The four outcomes are four different things and are not interchangeable.
         * {@code accepted} is done with. {@code released} is 'I did not take this', and must leave
         * the redelivery count alone or a consumer that releases everything would dead-letter the
         * whole queue. {@code rejected} and a {@code modified} that says delivery failed are 'I
         * tried and could not', which is what the redelivery count is counting.
         */
        private Settlement apply(Outgoing delivery, DeliveryState.Outcome outcome, Verdict before)
                throws IOException {
            if (before != null && isOpen(before.within())) {
                // The message is that transaction's until it ends, on the very lease this delivery
                // has. Put back now, somebody else would be given it and the commit would take it.
                return new Settlement(false, COMPLETED);
            }
            boolean accepted = outcome.isAccepted();
            if (accepted || outcome.deliveryFailed() || outcome.undeliverableHere()) {
                if (before != null && before.within() == null && before.accepted() == accepted) {
                    return before.settlement();
                }
                Outgoing latest = takeLatest(delivery);
                Settlement settlement = accepted ? acknowledge(latest) : countAttempt(latest);
                remember(delivery, latest, accepted, null, settlement);
                return settlement;
            }
            // released, or a modified that does not blame the consumer. Back on the queue with the
            // redelivery count untouched: the consumer said it did not take the message, not that
            // it tried and failed, and counting the two the same would let a client that releases
            // its prefetch on shutdown dead-letter the queue behind it.
            // release writes nothing at all -- a lease is a memory idea, and a crash redelivers
            // the message anyway -- so there is no disk here to wait for.
            //
            // This delivery and not a later one. It has not dealt with the message, so a second copy
            // of it further down is still there to be worked on.
            delivery.link().inFlight.remove(delivery.lease().messageId(), delivery);
            return new Settlement(manager.release(delivery.lease()), COMPLETED);
        }

        // These two cost a force, and so they are the two that wait.

        private Settlement acknowledge(Outgoing delivery) throws IOException {
            QueueManager.Acknowledgement ack =
                    manager.acknowledgeAsync(delivery.lease(), LogRecord.AUTOCOMMIT, self);
            return new Settlement(ack.accepted(), ack.durable());
        }

        private Settlement countAttempt(Outgoing delivery) throws IOException {
            // negativeAcknowledge advances the redelivery count and dead-letters the message
            // once it has been tried too often, which is what a rejection means.
            //
            // undeliverable-here is folded in here rather than honoured exactly. The outcome
            // asks that this consumer not see the message again, and this broker has no notion
            // of per-consumer routing, so the closest true thing it can do is count the attempt:
            // the message is retried, and a consumer that keeps saying this eventually sends it
            // to the dead letter queue rather than looping on it forever.
            //
            // The redelivery record is forced before the message goes back, which is the order
            // that matters: a message redelivered with its backout count lost would be retried
            // past its limit, and a poison message is exactly the one that must not be.
            QueueManager.Returned returned =
                    manager.negativeAcknowledgeAsync(delivery.lease(), self);
            return new Settlement(returned.returned(), returned.durable());
        }

        /**
         * Acknowledges a delivery inside a transaction.
         *
         * <p>The message stays in flight in the queue manager until the commit, and a rollback hands
         * it back for redelivery. Dropped from this session's own in-flight list now, though,
         * because the queue manager owns its fate from here: a disconnect must not try to return a
         * message a transaction is already holding.
         *
         * <p>One that comes too late is remembered against the transaction, which can then only be
         * rolled back. The disposition is often sent settled, so there may be no other way to say so.
         */
        private Settlement acknowledgeInTransaction(Outgoing delivery, Declared transaction,
                                                    Verdict before) throws IOException {
            if (before != null && before.within() != transaction && isOpen(before.within())) {
                return notTaken(transaction, "another transaction has it already");
            }
            Outgoing latest = takeLatest(delivery);
            // Returns an already-finished wait: a transactional acknowledgement is made durable by
            // its commit, so it has no force of its own to sit behind.
            QueueManager.Acknowledgement ack = manager.acknowledgeAsync(
                    latest.lease(), transaction.txnId, self);
            if (!ack.accepted()) {
                return notTaken(transaction, "it was held for too long, and has gone for redelivery");
            }
            Settlement settlement = new Settlement(true, ack.durable());
            remember(delivery, latest, true, transaction, settlement);
            return settlement;
        }

        /** Ends this session with an error, handing back everything it held. */
        private void endSession(AmqpError error) {
            LOG.fine(() -> "ending AMQP session on channel " + channel + ": "
                    + error.condition() + " " + error.description());
            leaveCommitsInDoubt();
            releaseEverything();
            sessions.remove(channel);
            endedHere.add(channel);
            send(channel, new Performative.End(error));
            out.flush();
        }

        void releaseEverything() {
            // Transactions first. A rollback returns the messages they were holding, and doing it
            // after the links were cleared would mean rolling back into links that no longer exist.
            rollbackEverything("its session ended");
            for (LinkState link : links.values()) {
                // A session ending satisfies the default expiry policy, but a link that asked for
                // 'never' outlives it -- which is the whole of what that policy says.
                link.releaseEverything(true);
            }
            links.clear();
            unsettled.clear();
        }
    }

    /** One link: a direction, a queue, and the credit that governs it. */
    private final class LinkState {

        private final long handle;
        private final String name;
        private final String queue;
        private final boolean clientIsReceiver;
        private final boolean senderSettled;

        /**
         * What this link reads, by a name that is the same when it comes back: the queue, or the
         * topic of a subscription that is not durable, whose queue is named after the connection.
         */
        private String source;

        /** Whether this link is a transaction coordinator rather than a link to a queue. */
        private boolean isCoordinator;

        /**
         * What this receiver will take, from the selector filter on its attach.
         *
         * <p>Per link, not per connection: two receivers on one connection may be filtered
         * differently, which is exactly what a JMS application with two consumers produces.
         */
        private Selector selector = Selector.ALL;

        /** The topic a sending link publishes to, or null when it writes to a queue. */
        private String publishTo;

        /** The subscription a receiving link reads, or null when it reads a queue. */
        private String subscription;

        /** The durable subscription to remove when this link is detached closed, or null. */
        private String deleteOnClose;

        /**
         * The topic this link's source was recalled as, or null if the attach named one.
         *
         * <p>Only set when a durable subscriber attached with no address and the broker found its
         * subscription. The echoed source has to carry the address, because the whole point of the
         * exchange is that the client is asking what its subscription is for.
         */
        private String recoveredAddress;

        private boolean durableSubscription;

        /** The filter entries echoed back, being the ones actually applied; see appliedFilter. */
        private Map<Symbol, Object> appliedFilter;

        private long deliveryCount;
        private long credit;
        private boolean drain;

        /**
         * Messages sent on this link and not yet settled, and the last delivery of each.
         *
         * <p>A message whose lease ran out can be sent here twice, and only the later delivery of it
         * still stands for anything. A disconnect hands these back to the queue, or keeps them for this
         * link and reports them by tag if it reattaches.
         */
        private final Map<Long, Outgoing> inFlight = new LinkedHashMap<>();

        /** What has been said of messages that a later delivery is still unsettled of, by their ids. */
        private final Map<Long, Verdict> verdicts = new HashMap<>();

        /**
         * Whether this link's deliveries are kept for it when its connection goes.
         *
         * <p>Off unless the client's source asked for it, and that default is the important half.
         * A held delivery is a message no other consumer can have, so a broker that held them for
         * every link that ever dropped would answer a bad afternoon on the network by making the
         * queue stop moving. A client that wants the guarantee says so, and pays for it knowingly.
         */
        private boolean resumable;

        /** How long this link's deliveries are kept once its connection has gone. */
        private Duration hold = Duration.ZERO;

        /** Deliveries kept for this link and not yet resent, oldest first. */
        private final List<Resumed> toResume = new ArrayList<>();

        /**
         * The number the next delivery tag this broker invents on this link is made from.
         *
         * <p>Per link, and not the delivery id, although the two look interchangeable and were.
         * A delivery id is numbered within a <em>session</em>; a delivery tag has to be unique among
         * a <em>link's</em> unsettled deliveries, which is a different scope and a longer-lived one.
         * Minting tags from ids works right up until a resumed delivery brings an old tag back: its
         * number is one the new session's ids will reach again, and the second delivery to carry it
         * would be a delivery the client cannot tell apart from the one it is already holding.
         *
         * <p>So resuming moves this past every tag it hands back. See {@link #resumeHeldDeliveries}.
         */
        private long nextTag;

        /** A message arriving across several frames. */
        private ByteBuf partial;
        private long partialDeliveryId = -1;
        private boolean partialSettled;

        /** The {@code state} off the delivery's first frame: which transaction it belongs to. */
        private Object partialState;

        /** The tag off the delivery's first frame, which is what a resend is recognised by. */
        private Binary partialTag;

        /** Whether the first frame said this delivery is a resend of one already sent. */
        private boolean partialResume;

        /**
         * Whether this link settles in two phases, which is the only mode a resend can be caught in.
         *
         * <p>In the default mode the broker settles an incoming delivery the moment it accepts it,
         * which leaves nothing to recognise a resend by: the sender's claim and the broker's memory
         * of it end in the same instant. {@code second} keeps the claim open until the sender gives
         * it up, and that gap is the entire mechanism.
         */
        private boolean twoPhase;

        /** Whether the claims reported on attach were more than one frame could hold. */
        private boolean incompleteUnsettled;

        /**
         * Deliveries taken on this link and not yet given up by the sender, by delivery id. Ones
         * still at the disk are here too: they may be given up before they are accepted.
         *
         * <p>Only the id-to-key mapping is here; the claim itself is in the log, which is why it
         * survives this object, this connection, and the broker.
         */
        private final NavigableMap<Long, DeliveryKey> awaitingSettlement = new TreeMap<>();

        /** Messages sent on this link whose sender has not been told yet what became of them. */
        private int unanswered;

        /** Why this broker closed the link, until the client has been told. */
        private AmqpError closedBecause;

        LinkState(long handle, String name, String queue, boolean clientIsReceiver,
                  boolean senderSettled) {
            this.handle = handle;
            this.name = name == null ? "(unnamed)" : name;
            this.queue = queue;
            this.source = queue;
            this.clientIsReceiver = clientIsReceiver;
            this.senderSettled = senderSettled;
        }

        /** What was said of this message on an earlier delivery, or null. Asked once of each. */
        private Verdict saidBefore(Outgoing delivery) {
            Verdict verdict = verdicts.get(delivery.lease().messageId());
            if (verdict == null || delivery.deliveryId() > verdict.through()) {
                return null; // Or it has been sent again since, which is another matter.
            }
            if (delivery.deliveryId() == verdict.through()) {
                verdicts.remove(delivery.lease().messageId());
            }
            return verdict;
        }

        void releaseEverything() {
            releaseEverything(false);
        }

        /**
         * Gives up this link's open deliveries, and the subscription it read if that was only for it.
         *
         * <p>A subscription that is not durable is made for one link and has no other reader. However
         * the link ends, closed, or suspended, or with its session or the connection, nothing more is
         * wanted on it. Deliveries that are being kept for the link are, and outlast it.
         *
         * @param mayHold whether the link might still come back. True when a connection drops or a
         *                link is suspended; false when it is closed for good or refused, because
         *                then there is nobody left to hold anything for.
         */
        void releaseEverything(boolean mayHold) {
            giveUpDeliveries(mayHold);
            if (subscription != null && !durableSubscription) {
                manager.retireSubscription(subscription);
            }
        }

        private void giveUpDeliveries(boolean mayHold) {
            if (partial != null) {
                partial.release();
                partial = null;
            }
            List<Leased> going = new ArrayList<>(toResume.size() + inFlight.size());
            for (Resumed pending : toResume) {
                // Handed back at attach and never resent, because credit ran out or the connection
                // went again. It is an ordinary in-flight message now and goes back like one.
                going.add(pending.delivery().leased());
            }
            toResume.clear();

            if (mayHold && resumable && !inFlight.isEmpty()) {
                // The resumed ones still go back -- suspending keeps the in-flight deliveries, and
                // these are no longer among them. Two batches rather than one, because the two
                // halves of this link's state are going to different places.
                returnToQueue(going);
                suspend();
                return;
            }
            inFlight.values().forEach(sent -> going.add(sent.lease()));
            inFlight.clear();
            returnToQueue(going);
        }

        /**
         * Keeps this link's deliveries for it rather than putting them back on the queue.
         *
         * <p>What a consumer that asked to be resumed gets: the messages stay exactly where they
         * are, nobody else is offered them, and if the link reattaches within its hold it is handed
         * the very same deliveries under the very same tags.
         */
        private void suspend() {
            List<AmqpLinkRegistry.HeldDelivery> held = new ArrayList<>();
            for (Outgoing sent : inFlight.values()) {
                try {
                    if (manager.holdDelivery(sent.lease(), hold)) {
                        held.add(new AmqpLinkRegistry.HeldDelivery(sent.tag(), sent.lease()));
                    }
                } catch (IOException | RuntimeException e) {
                    LOG.log(Level.FINE, "could not hold message " + sent.lease().messageId()
                            + " on link '" + name + "'", e);
                }
            }
            inFlight.clear();
            LOG.fine(() -> "link '" + name + "' of container '" + containerId + "' suspended, "
                    + held.size() + " delivery/deliveries kept for " + hold.toSeconds() + "s");
            // Anything a previous suspension of this same link was holding is now unreachable.
            releaseHeld(manager, suspendedLinks.suspend(
                    linkId(this), held, hold,
                    manager.clock().millis()));
        }

        /** Hands this link's deliveries back in one batch, which is one force for all of them. */
        private void returnToQueue(List<Leased> deliveries) {
            if (deliveries.isEmpty()) {
                return;
            }
            try {
                // Abandoned rather than rejected: this consumer never said anything about these
                // messages. Its connection went, or its link did, and a client with a large prefetch
                // loses messages it had not looked at along with the one it was working on.
                manager.abandonAll(deliveries);
            } catch (IOException | RuntimeException e) {
                LOG.log(Level.FINE, "could not return " + deliveries.size()
                        + " message(s) on link '" + name + "'", e);
            }
        }
    }

    /**
     * A delivery this broker sent and is waiting to hear about.
     *
     * <p>The tag is kept because a resumed delivery has to go out under the <em>same</em> tag it
     * had the first time -- that is how the consumer recognises it as the delivery it already
     * holds. The delivery id, by contrast, is new: ids are numbered within a session, and the
     * session is gone.
     *
     * @param link the link itself and not its handle, which the client can give to another link while
     *             this is still outstanding
     */
    private record Outgoing(LinkState link, long deliveryId, Leased lease, Binary tag) {
    }

    /**
     * What a client said of a message it has more than one delivery of, and what it was told.
     *
     * <p>It has yet to come to the later one. If it says the same of that, it is to be given the same
     * answer: asked of the queue manager, a message that has been dealt with looks like one held too
     * long. And while the verdict is a transaction's, the later one has nothing to say. It was sent on
     * the lease by which the transaction has the message.
     *
     * @param through the last delivery of the message there was, which is the one this is about
     * @param within  the transaction it was accepted in, or null
     */
    private record Verdict(long through, boolean accepted, Declared within, Settlement settlement) {
    }

    /** A delivery handed back to the link that had it, waiting on credit to go out again. */
    private record Resumed(Binary tag, Delivery delivery) {
    }

    /** Whether a settlement took effect, and the wait for the disk that goes with it. */
    private record Settlement(boolean took, CompletableFuture<Void> durable) {
    }

    /** A transaction a client declared, and whether it can still be committed. */
    private static final class Declared {

        private final long txnId;

        /** Why it can only be rolled back, as its client is told if it asks for the commit, or null. */
        private String spoiled;

        Declared(long txnId) {
            this.txnId = txnId;
        }
    }

    /**
     * Gives up the suspensions whose hold has run out, and hands back whatever they were holding.
     *
     * <p>The broker's housekeeping calls this, and it is here rather than there because it is the
     * same pair of steps a closing detach takes, against the same registry, on the same clock.
     *
     * <p>Nearly always it hands back nothing, and that is not a bug. A held delivery's lease in the
     * core carries the same deadline as the suspension here, the core's own sweep runs first in the
     * housekeeping tick, and it returns the message as an ordinary lapsed lease -- so by the time
     * this runs there is usually nothing in flight left to return and {@code abandonAll} skips it
     * all. What is left is this registry's own record of who the deliveries were being kept for,
     * which the core knows nothing about and which has to go, or a link reattaching later is told it
     * can resume a delivery somebody else now has. The release stays because the two deadlines are
     * computed in two places and nothing but arithmetic keeps them equal: if this one ever runs out
     * first, these messages are in flight with nobody holding them until their leases lapse.
     *
     * @return how many deliveries were being held by the suspensions it gave up
     */
    public static int sweepExpiredHolds(QueueManager manager, AmqpLinkRegistry registry) {
        List<AmqpLinkRegistry.HeldDelivery> expired = registry.sweep(manager.clock().millis());
        releaseHeld(manager, expired);
        return expired.size();
    }

    /**
     * Puts back messages that were being held for a link nothing can resume any more.
     *
     * <p>Static and shared because a hold ends without its link coming back in two different
     * places: a closing detach says it never will, which this class sees, and the hold simply runs
     * out, which the broker's own sweep sees. Both hand back the same thing and must hand it back
     * the same way -- as one batch, for one force. They were two loops in two classes, which is two
     * chances to drift back to one force per message and two tests to write; now there is one of
     * each.
     */
    public static void releaseHeld(QueueManager manager, List<AmqpLinkRegistry.HeldDelivery> held) {
        if (held.isEmpty()) {
            return;
        }
        try {
            manager.abandonAll(held.stream().map(AmqpLinkRegistry.HeldDelivery::lease).toList());
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.FINE, "could not return " + held.size() + " held message(s)", e);
        }
    }

    @Override
    public String toString() {
        return "AmqpConnection[" + connectionId + ", container=" + containerId
                + ", principal=" + (principal == null ? "(none)" : principal.name())
                + ", tls=" + encrypted + ", sessions=" + sessions.size() + "]";
    }
}
