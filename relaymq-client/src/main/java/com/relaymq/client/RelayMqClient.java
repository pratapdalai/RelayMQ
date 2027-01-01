package com.relaymq.client;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicAddress;
import com.relaymq.api.topic.TopicFilter;

import com.relaymq.client.ClientConfig.Address;
import com.relaymq.client.internal.ClientChannelHandler;
import com.relaymq.client.internal.CommandFrameEncoder;
import com.relaymq.client.internal.PendingRequests;
import com.relaymq.client.internal.ResponseFrameDecoder;
import com.relaymq.client.internal.SilenceWatch;
import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.Future;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongFunction;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * A connection to an RelayMQ broker.
 *
 * <p>Thread safe, and meant to be shared. One client holds one TCP connection and pipelines over
 * it, so a pool of clients is usually the wrong shape; a pool of threads sharing one client is the
 * right one.
 *
 * <pre>{@code
 * try (RelayMqClient client = RelayMqClient.connect(ClientConfig.of("localhost", 7999, "orders"))) {
 *     client.defineQueue(QueueDefinition.persistent("ORDERS"));
 *     client.put("ORDERS", "order-4711");
 *
 *     RelayMqMessage message = client.receive("ORDERS", Duration.ofSeconds(5)).orElseThrow();
 *     process(message);
 *     client.acknowledge(message);
 * }
 * }</pre>
 *
 * <h2>Reconnection restores the connection, not the session</h2>
 *
 * <p>When the connection drops, the broker immediately rolls back this session's open transactions
 * and returns the messages it was holding. Reconnecting gets a <em>new</em> session, so a
 * transaction or a received message from before the drop refers to work the broker has already
 * undone.
 *
 * <p>Rather than let that pass silently, every connection is numbered, and using a stale
 * transaction or message raises {@link SessionLostException}. The alternative — committing a
 * transaction that no longer exists, or acknowledging a message another consumer is already working
 * on — fails quietly, which is far worse.
 *
 * <h2>Several addresses are one cluster</h2>
 *
 * <p>A client given more than one, with {@link ClientConfig#withFailover}, uses the broker that leads.
 * It asks each as it connects, before anybody is given the connection, and goes round again when the
 * connection drops or a command is answered {@link ErrorCode#NOT_LEADER}. Nothing is sent a second
 * time for the caller: the command that was refused is refused, and one whose answer was lost may or
 * may not have been applied, as {@link ConnectionException} says.
 *
 * <p>A machine that has lost its power does not close its connections, so a client with a choice also
 * leaves a broker that has gone silent, in less than the request timeout. A broker that has nothing to
 * say, or is slow to say it, is asked with a ping, which it answers whatever else it is waiting for.
 *
 * <p>{@link ErrorCode#NOT_REPLICATED} is no reason to look elsewhere. It comes from the broker that
 * leads, about a message that is on its disk.
 */
public final class RelayMqClient implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(RelayMqClient.class.getName());

    /** Floor on the wait asked of the broker, so a tiny request timeout still asks for something. */
    private static final Duration POLL_MINIMUM = Duration.ofMillis(10);

    /** Kept back from the request timeout, so a parked request is never abandoned at its own deadline. */
    private static final Duration WAIT_HEADROOM = Duration.ofSeconds(2);

    /** How long a connection being left is kept for the answers still due on it. */
    private static final Duration LEAVING = Duration.ofSeconds(2);

    /** Where a channel keeps its {@link Link}. */
    private static final AttributeKey<Link> LINK = AttributeKey.valueOf(RelayMqClient.class, "link");

    /**
     * What belongs to one connection and to no other.
     *
     * <p>Its unanswered requests above all. While there was one address there was very nearly one
     * connection at a time, and they could be the client's. Now one is given up and the next begun at
     * once, and hearing late that the first had closed must not fail what is waiting on the second.
     */
    private static final class Link {
        private final Address address;
        private final PendingRequests pending = new PendingRequests();

        /** Which session it is, or was, counted as {@link #sessionEpoch()} does. Zero until in use. */
        private volatile long epoch;

        /** Null on a plaintext connection. Kept because the pipeline forgets it as it closes. */
        private volatile SslHandler tls;

        /** Given up for another broker, and open only for the answers still due. On the event loop. */
        private boolean leaving;

        /** The last ping sent to hear whether anybody is there. On the event loop. */
        private int ping;

        private Link(Address address) {
            this.address = address;
        }
    }

    /** When to stop waiting, for a wait made of several. */
    private record Deadline(long at, boolean never) {

        /** Each wait takes as long as it is allowed on its own. */
        private static final Deadline NONE = new Deadline(0, true);

        static Deadline in(Duration time) {
            return new Deadline(System.nanoTime() + time.toNanos(), false);
        }

        Duration left() {
            return Duration.ofNanos(Math.max(0, at - System.nanoTime()));
        }

        boolean passed() {
            return !never && left().isZero();
        }

        /** What is left, but no more than {@code usual}, and always something. */
        Duration atMost(Duration usual) {
            if (never) {
                return usual;
            }
            Duration left = left();
            Duration least = Duration.ofMillis(1);
            return left.compareTo(least) < 0 ? least : left.compareTo(usual) < 0 ? left : usual;
        }
    }

    private final ClientConfig config;
    private final List<Address> addresses;
    private final SslContext tlsContext;
    private final EventLoopGroup group;
    private final ScheduledExecutorService reconnector;
    private final AtomicInteger correlationIds = new AtomicInteger(1);
    private final AtomicLong sessionEpoch = new AtomicLong();
    private final Object connectionLock = new Object();

    private volatile Channel channel;

    /** The broker in use or, between connections, the last one that was. */
    private volatile Address address;

    private volatile String sessionId;
    private volatile OptionalInt protocolVersion = OptionalInt.empty();
    private volatile boolean closed;
    private volatile boolean reconnecting;

    /** Why the last attempt to reconnect failed, until one succeeds. Guarded by connectionLock. */
    private RuntimeException lastFailure;

    /** The refusal last put in the log as a warning, until there is another. Guarded by connectionLock. */
    private BrokerException reported;

    /** The protocol versions offered to the broker. */
    private final VersionRange offered;

    private RelayMqClient(ClientConfig config, VersionRange offered) {
        this.config = config;
        this.addresses = config.addresses();
        this.address = addresses.get(0);
        this.offered = offered;
        this.tlsContext = buildTlsContext(config);
        this.group = new MultiThreadIoEventLoopGroup(config.ioThreads(), NioIoHandler.newFactory());
        this.reconnector = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "relaymq-client-reconnect");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Connects and completes the handshake.
     *
     * <p>Returns only once the broker has agreed the protocol version, so a client handed back is
     * one that is ready to use.
     *
     * <p>Given several addresses, it returns once it has found the one that leads, and goes on looking
     * for as long as the connect timeout allows: a cluster takes a few seconds to elect a leader.
     *
     * @throws BrokerException     if a broker refused the handshake, with the reason it gave
     * @throws ConnectionException if there was no broker there, or, of several, none that leads. Of
     *                             several, either names each address and what became of it
     */
    public static RelayMqClient connect(ClientConfig config) {
        return connect(config, VersionRange.SPOKEN);
    }

    /** Connects as a client that speaks fewer versions than this build does; for tests. */
    static RelayMqClient connect(ClientConfig config, VersionRange offered) {
        RelayMqClient client = new RelayMqClient(config, offered);
        try {
            client.openConnection();
        } catch (RuntimeException e) {
            client.shutdownPools();
            throw e;
        }
        return client;
    }

    // ----------------------------------------------------------------------------------------
    // Connection
    // ----------------------------------------------------------------------------------------

    /** Whether there is a choice of brokers, and so a question of which one leads. */
    private boolean hasSeveral() {
        return addresses.size() > 1;
    }

    /** Whether to leave a broker for another, which with reconnection off would only be for nowhere. */
    private boolean mayMove() {
        return hasSeveral() && config.reconnectPolicy().enabled();
    }

    /** The first connection, made on the thread that asked for it. */
    private void openConnection() {
        if (!hasSeveral()) {
            dial(address, Deadline.NONE);
            return;
        }
        Deadline deadline = Deadline.in(config.connectTimeout());
        List<Address> asking = new ArrayList<>(addresses);
        Map<Address, RuntimeException> said = new LinkedHashMap<>();
        for (int round = 1; !goRound(asking, deadline, said); round++) {
            // A wrong password is wrong the second time too, and each broker counts how often it has
            // been told one. So nobody is asked again who has answered for good, and where that is
            // everybody the caller hears of it now.
            asking.removeIf(asked -> isFinal(said.get(asked)));
            Duration pause = pauseAfter(round);
            if (asking.isEmpty() || deadline.left().compareTo(pause) <= 0) {
                throw noneOf("found no broker that leads" + (asking.isEmpty() ? ""
                        : " within " + config.connectTimeout()), said);
            }
            try {
                Thread.sleep(pause.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ConnectionException("interrupted while looking for the broker that leads", e);
            }
        }
    }

    /**
     * The connection after one that was lost. Each address is asked once, for {@link ReconnectPolicy}
     * to say when to ask again.
     */
    private void reopenConnection() {
        if (!hasSeveral()) {
            dial(address, Deadline.NONE);
            return;
        }
        // Beginning with the one after the broker that was in use. Either that one does not lead any
        // more or something has happened to it, and if it was its machine then asking takes a while.
        List<Address> asking = new ArrayList<>(addresses);
        Collections.rotate(asking, -(asking.indexOf(address) + 1));
        Map<Address, RuntimeException> said = new LinkedHashMap<>();
        if (!goRound(asking, Deadline.in(config.connectTimeout()), said)) {
            throw noneOf("found no broker that leads", said);
        }
    }

    /**
     * Tries each address once, in order, until one of them leads.
     *
     * <p>Each may take an equal share of the time that is left, since one that does not answer at all,
     * which is how a machine that is switched off looks, would otherwise use up everybody's.
     *
     * @param said what became of each address, to add to
     * @return whether this client is connected
     */
    private boolean goRound(List<Address> asking, Deadline deadline, Map<Address, RuntimeException> said) {
        for (int i = 0; i < asking.size(); i++) {
            if (closed) {
                throw new ConnectionException("the client was closed");
            }
            Address asked = asking.get(i);
            Deadline share = Deadline.in(deadline.left().dividedBy(asking.size() - i));
            try {
                dial(asked, share);
                return true;
            } catch (RuntimeException e) {
                if (Thread.currentThread().isInterrupted()) {
                    throw e;
                }
                // The shares get smaller. Out of time says less than what this one answered while it
                // still had some.
                if (!share.passed() || !said.containsKey(asked)) {
                    said.put(asked, e);
                }
            }
        }
        return false;
    }

    /**
     * How long to wait between two rounds of a first connection.
     *
     * <p>As the reconnect policy backs off, but not to where one long wait would be most of the time
     * there is, and an election that ended early in it be found out about too late.
     */
    private Duration pauseAfter(int round) {
        ReconnectPolicy policy = config.reconnectPolicy().enabled()
                ? config.reconnectPolicy() : ReconnectPolicy.defaultPolicy();
        Duration backoff = policy.backoffFor(round);
        Duration most = config.connectTimeout().dividedBy(10);
        if (most.compareTo(policy.initialBackoff()) < 0) {
            most = policy.initialBackoff();
        }
        return backoff.compareTo(most) < 0 ? backoff : most;
    }

    /** Whether a broker has refused this client for something that asking again will not change. */
    private static boolean isFinal(RuntimeException answer) {
        return answer instanceof BrokerException refused && switch (refused.errorCode()) {
            case AUTHENTICATION_FAILED, TOO_MANY_ATTEMPTS, TLS_REQUIRED, UNSUPPORTED_VERSION -> true;
            default -> false;
        };
    }

    /**
     * What to throw when no address would do, naming each and what became of it.
     *
     * <p>If one of them refused this client, it is that refusal with its code, for a caller to act on
     * as it would with one address. The cause is what that broker said on its own.
     */
    private static RelayMqException noneOf(String summary, Map<Address, RuntimeException> said) {
        StringBuilder message = new StringBuilder(summary);
        RuntimeException cause = null;
        BrokerException refusal = null;
        for (Map.Entry<Address, RuntimeException> each : said.entrySet()) {
            RuntimeException failure = each.getValue();
            message.append(cause == null ? ": " : ", ").append(each.getKey()).append(" (")
                    .append(failure.getMessage());
            if (failure.getCause() != null && failure.getCause().getMessage() != null) {
                message.append(": ").append(failure.getCause().getMessage());
            }
            message.append(')');
            if (cause == null) {
                cause = failure;
            }
            if (refusal == null && failure instanceof BrokerException refused
                    && refused.errorCode() != ErrorCode.NOT_LEADER) {
                refusal = refused;
            }
        }
        if (refusal == null) {
            return new ConnectionException(message.toString(), cause);
        }
        BrokerException refused = new BrokerException(refusal.errorCode(), message.toString());
        refused.initCause(refusal);
        return refused;
    }

    /** Connects to one broker and begins using it, or leaves nothing of the attempt behind. */
    private void dial(Address to, Deadline deadline) {
        Duration patience = deadline.atMost(config.connectTimeout());
        Link link = new Link(to);
        Bootstrap bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .attr(LINK, link)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) patience.toMillis())
                // A request/response protocol must not wait on Nagle's algorithm; that would add
                // latency to every command.
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socketChannel) {
                        if (config.tls() != null) {
                            link.tls = newTlsHandler(socketChannel, to);
                            socketChannel.pipeline().addLast("tls", link.tls);
                        }
                        ResponseFrameDecoder decoder = new ResponseFrameDecoder(offered);
                        socketChannel.pipeline()
                                .addLast("frameDecoder", decoder)
                                .addLast("frameEncoder", new CommandFrameEncoder(decoder));
                        if (mayMove()) {
                            socketChannel.pipeline().addLast("leader", new LeaderWatch(link));
                        }
                        socketChannel.pipeline()
                                .addLast("client", new ClientChannelHandler(link.pending,
                                        hasSeveral() ? "the broker at " + to : "the broker",
                                        cause -> onDisconnect(socketChannel, cause)));
                    }
                });

        ChannelFuture connectFuture = bootstrap.connect(to.host(), to.port());
        if (!connectFuture.awaitUninterruptibly(patience.toMillis(), TimeUnit.MILLISECONDS)) {
            connectFuture.cancel(true);
            connectFuture.channel().close();
            throw new ConnectionException("timed out connecting to " + to + " after " + patience);
        }
        if (!connectFuture.isSuccess()) {
            throw new ConnectionException("could not connect to " + to, connectFuture.cause());
        }

        Channel newChannel = connectFuture.channel();
        Response.Connected connected;
        try {
            if (hasSeveral() && link.tls != null) {
                requireTls(link, deadline);
            }
            connected = shakeHands(newChannel, deadline);
            if (hasSeveral()) {
                requireLeader(newChannel, deadline);
            }
            if (mayMove()) {
                // In front of the encryption, where part of an answer is heard as well as a whole one.
                newChannel.pipeline().addFirst("silence", new SilenceWatch(config.requestTimeout(),
                        this::ping, () -> leaveSilent(newChannel)));
            }
            use(newChannel, connected);
        } catch (RuntimeException e) {
            // Refused, or not answered in time. Left open, the socket would be a connection the
            // broker goes on holding for a client that has given up on it.
            newChannel.close().awaitUninterruptibly();
            throw e;
        }
        LOG.fine(() -> "connected to " + to + " as session " + connected.sessionId());
    }

    /**
     * Waits for the encryption to be agreed, and says why if it was not.
     *
     * <p>Not needed to be safe, since nothing is written until it is. But the connection closes the
     * moment a certificate is refused, and a handshake begun just after that fails for being on a closed
     * connection. An account of several brokers is no use if it leaves out which certificate was wrong.
     */
    private static void requireTls(Link link, Deadline deadline) {
        Future<Channel> agreed = link.tls.handshakeFuture();
        if (!agreed.awaitUninterruptibly(deadline.left().toMillis())) {
            throw new ConnectionException("timed out agreeing TLS with " + link.address);
        }
        if (!agreed.isSuccess()) {
            throw new ConnectionException("could not agree TLS with " + link.address, agreed.cause());
        }
    }

    /**
     * Agrees a version and proves who this is.
     *
     * <p>Over the new channel directly: the client is not "connected" until the broker has agreed a
     * version, so this must not go through the normal send path, which waits for exactly that.
     */
    private Response.Connected shakeHands(Channel newChannel, Deadline deadline) {
        Response response = sendOn(newChannel,
                new Command.Connect(offered, config.clientId(), config.credentials()), deadline);
        if (response instanceof Response.Error error) {
            throw new BrokerException(error.errorCode(), "handshake refused: " + error.message());
        }
        if (!(response instanceof Response.Connected connected)) {
            throw new ConnectionException("expected a handshake answer, got " + response);
        }
        if (!offered.includes(connected.protocolVersion())) {
            throw new ConnectionException("the broker answered in protocol version "
                    + connected.protocolVersion() + ", which this client did not offer");
        }
        return connected;
    }

    /**
     * Asks a broker whether it leads, by beginning a transaction and rolling it back.
     *
     * <p>Only a leader will begin one. It needs no permission, unlike asking for the replication
     * status, and a transaction with nothing in it writes nothing to the broker's log.
     *
     * @throws BrokerException with {@link ErrorCode#NOT_LEADER} if it does not lead
     */
    private void requireLeader(Channel newChannel, Deadline deadline) {
        long txnId = expect(sendOn(newChannel, new Command.BeginTransaction(), deadline),
                Response.TransactionBegun.class).txnId();
        expect(sendOn(newChannel, new Command.RollbackTransaction(txnId), deadline), Response.Ok.class);
    }

    /**
     * Makes a channel whose handshake is done the one this client sends on.
     *
     * @throws ConnectionException if it has closed in the meantime
     */
    void use(Channel newChannel, Response.Connected connected) {
        synchronized (connectionLock) {
            if (!newChannel.isActive()) {
                // Gone already. The event that would have said so has been and passed, and found a
                // reconnection under way that would deal with it: this one. Kept, the channel would
                // be a dead connection nobody was ever told about.
                throw new ConnectionException("the broker accepted the connection and closed it");
            }
            Link link = newChannel.attr(LINK).get();
            // Numbered before it can be found: whoever sends on it goes by the number it has.
            link.epoch = sessionEpoch.incrementAndGet();
            address = link.address;
            channel = newChannel;
            sessionId = connected.sessionId();
            protocolVersion = OptionalInt.of(connected.protocolVersion());
            lastFailure = null;
            reported = null;
            reconnecting = false;
            connectionLock.notifyAll();
        }
    }

    private void onDisconnect(Channel gone, Throwable cause) {
        if (stopUsing(gone)) {
            LOG.fine(() -> "connection to " + address + " lost (" + cause.getMessage()
                    + "); reconnecting");
            scheduleReconnect(1);
        }
    }

    /**
     * Gives up a connection, if it is the one in use.
     *
     * <p>It may not be. A connection that never got through its handshake closes too, and belongs to
     * whoever is making it; and one that has been left for another broker closes after its successor
     * has taken its place, which it must not take down with it.
     *
     * @return whether there is now another to be made, which is for the caller to begin
     */
    private boolean stopUsing(Channel gone) {
        synchronized (connectionLock) {
            if (channel != gone) {
                return false;
            }
            channel = null;
            sessionId = null;
            protocolVersion = OptionalInt.empty();
            reconnecting = !closed && config.reconnectPolicy().enabled();
            return reconnecting;
        }
    }

    /**
     * Gives up a connection for another broker, and closes it once the answers still due have come or
     * {@code patience} has run out. On its event loop.
     *
     * <p>Every command from now on waits for the next connection. This one is kept for the answers to
     * what had already been sent: a producer with a hundred messages under way is told of each that it
     * was refused, where closing at once would leave it with ninety-nine that may or may not have been
     * stored.
     *
     * @param unanswered what to tell whoever has had no answer by then
     * @return false if it was not the one in use, and nothing has been done
     */
    private boolean leave(Channel left, Duration patience, String unanswered) {
        if (!stopUsing(left)) {
            return false;
        }
        Link link = left.attr(LINK).get();
        link.leaving = true;
        scheduleReconnect(1);
        left.eventLoop().schedule(() -> {
            link.pending.failAll(new ConnectionException(unanswered));
            left.close();
        }, patience.toMillis(), TimeUnit.MILLISECONDS);
        return true;
    }

    /** Closes a connection that has been left and has no answers to come. On its event loop. */
    private static void closeIfDone(Channel channel) {
        Link link = channel.attr(LINK).get();
        if (link.leaving && link.pending.outstanding() == 0) {
            channel.close();
        }
    }

    /**
     * Moves the client on when the broker it is using says that it does not lead.
     *
     * <p>Not there with reconnection turned off; see {@link #mayMove}.
     */
    private final class LeaderWatch extends ChannelInboundHandlerAdapter {

        private final Link link;

        private LeaderWatch(Link link) {
            this.link = link;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object message) {
            // Moved on before the caller hears of it, so that one that tries again at once does not
            // do it here.
            if (!link.leaving && message instanceof FrameCodec.ResponseEnvelope envelope
                    && envelope.response() instanceof Response.Error error
                    && error.errorCode() == ErrorCode.NOT_LEADER
                    && leave(ctx.channel(), LEAVING, "the connection to the broker at "
                            + link.address + " closed")) {
                LOG.fine(() -> link.address + " does not lead (" + error.message()
                        + "); looking for the broker that does");
            }
            ctx.fireChannelRead(message);
            closeIfDone(ctx.channel());
        }
    }

    /** Asks the broker for a sign of life. On the event loop. */
    private CompletableFuture<Response> ping(Channel target) {
        int correlationId = nextCorrelationId();
        target.attr(LINK).get().ping = correlationId;
        return write(target, correlationId, new Command.Ping());
    }

    /**
     * Moves the client on when the broker it is using has gone without a word. On the event loop.
     *
     * <p>Kept for as long as a request is allowed, in case it was only out of reach. Everybody who is
     * waiting for an answer is so left to run out of time as they would have, or given it.
     */
    private void leaveSilent(Channel silent) {
        Link link = silent.attr(LINK).get();
        link.pending.forget(link.ping);
        if (leave(silent, config.requestTimeout(), "the broker at " + link.address
                + " stopped answering; what was sent to it may or may not have been applied")) {
            LOG.info(() -> link.address + " has stopped answering; looking for the broker that leads");
            closeIfDone(silent);
        }
    }

    private void scheduleReconnect(int attempt) {
        if (closed) {
            return;
        }
        Duration backoff = config.reconnectPolicy().backoffFor(attempt);
        reconnector.schedule(() -> {
            if (closed) {
                return;
            }
            try {
                reopenConnection();
                LOG.info(() -> "reconnected to " + address + " after " + attempt + " attempt(s)");
            } catch (RuntimeException e) {
                boolean news;
                synchronized (connectionLock) {
                    BrokerException refused = refusalIn(e);
                    news = refused != null && !saysAgain(reported, refused);
                    if (news || refused == null) {
                        reported = refused;
                    }
                    lastFailure = e;
                }
                if (config.reconnectPolicy().shouldRetry(attempt)) {
                    // A broker that is not there comes back. One that answers and refuses -- a
                    // changed password, a release that no longer speaks to this one -- does not
                    // until somebody does something, so it is said where they will see it, once.
                    // Still retried: what refuses today may have been upgraded, or put back, by the
                    // next attempt.
                    LOG.log(news ? Level.WARNING : Level.FINE,
                            () -> "reconnect attempt " + attempt + " to " + brokers() + " failed: "
                                    + e.getMessage());
                    scheduleReconnect(attempt + 1);
                } else {
                    LOG.log(Level.WARNING, "giving up reconnecting after " + attempt + " attempt(s)", e);
                    synchronized (connectionLock) {
                        reconnecting = false;
                        connectionLock.notifyAll();
                    }
                }
            }
        }, backoff.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * What a broker said in refusing this client, or null if none did.
     *
     * <p>Of several, what the one that refused said and not the account of them all, which has a
     * timeout or a port in it that differs from one round to the next and is not news.
     */
    private static BrokerException refusalIn(RuntimeException failure) {
        if (!(failure instanceof BrokerException refused)) {
            return null;
        }
        return refused.getCause() instanceof BrokerException alone ? alone : refused;
    }

    /**
     * Whether a refusal tells whoever reads the log nothing they have not been told.
     *
     * <p>A client whose password has been changed is told so, and then from one attempt to the next
     * either that again or that it has been wrong too often, with the seconds left. Those are different
     * every time and are not news.
     */
    private static boolean saysAgain(BrokerException before, BrokerException now) {
        if (before == null) {
            return false;
        }
        return Objects.equals(before.getMessage(), now.getMessage())
                || now.errorCode() == ErrorCode.TOO_MANY_ATTEMPTS
                && (before.errorCode() == ErrorCode.TOO_MANY_ATTEMPTS
                || before.errorCode() == ErrorCode.AUTHENTICATION_FAILED);
    }

    /**
     * The channel to send on, waiting for a reconnection in progress.
     *
     * <p>Waiting rather than failing at once is what makes a brief network blip invisible to a
     * caller. Waiting forever would not be: the wait is bounded by the connect timeout, after which
     * the caller is told plainly that there is no connection.
     */
    private Channel requireChannel() {
        if (closed) {
            throw new IllegalStateException("this client is closed");
        }
        Channel current = channel;
        if (current != null && current.isActive()) {
            return current;
        }
        if (!config.reconnectPolicy().enabled()) {
            throw new ConnectionException("not connected to " + brokers());
        }

        long deadline = System.nanoTime() + config.connectTimeout().toNanos();
        synchronized (connectionLock) {
            while (channel == null || !channel.isActive()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0 || closed || !reconnecting) {
                    break;
                }
                try {
                    connectionLock.wait(Math.max(1, remaining / 1_000_000));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new ConnectionException("interrupted while waiting for a connection", e);
                }
            }
            Channel reconnected = channel;
            if (reconnected != null && reconnected.isActive()) {
                return reconnected;
            }
            String none = "no connection to " + brokers()
                    + (reconnecting ? " after waiting " + config.connectTimeout()
                            : ", and no attempt to make one is under way");
            throw lastFailure == null
                    ? new ConnectionException(none)
                    : new ConnectionException(none + "; the last attempt failed: "
                            + lastFailure.getMessage(), lastFailure);
        }
    }

    /** Every address this client may use, for a message. */
    private String brokers() {
        return addresses.stream().map(Address::toString).collect(Collectors.joining(", "));
    }

    /**
     * Builds the TLS context once, or returns null for a plaintext client.
     *
     * <p>Built from the configuration rather than per connection, so a reconnection does not re-read
     * and re-parse the certificates.
     */
    private static SslContext buildTlsContext(ClientConfig config) {
        ClientTlsConfig tls = config.tls();
        if (tls == null) {
            return null;
        }
        try {
            SslContextBuilder builder = SslContextBuilder.forClient()
                    .protocols(ClientTlsConfig.PROTOCOLS.toArray(String[]::new));
            if (tls.trustCertificates() != null) {
                builder.trustManager(tls.trustCertificates().toFile());
            }
            if (tls.hasClientCertificate()) {
                builder.keyManager(tls.clientCertificateChain().toFile(),
                        tls.clientPrivateKey().toFile(), tls.clientPrivateKeyPassword());
            }
            if (!tls.verifyHostname()) {
                LOG.warning(() -> "hostname verification is off for " + config.addresses().stream()
                        .map(Address::toString).collect(Collectors.joining(", ")) + ": the connection is encrypted but the broker's identity "
                        + "is not checked, so any trusted certificate can take its place");
            }
            return builder.build();
        } catch (Exception e) {
            throw new ConnectionException(
                    "could not set up TLS from " + tls + "; refusing to connect unencrypted", e);
        }
    }

    /**
     * An SSL handler that actually checks it is talking to this broker.
     *
     * <p>The endpoint identification algorithm is set by hand. Netty's client context does not set
     * it, so without this line the handshake would accept any certificate signed by a trusted
     * authority, for any host at all — the certificate would be valid and would belong to someone
     * else. The host and port are passed to {@code newEngine} so the name is available both for
     * that check and for SNI. They are those of the broker being dialled, whichever that is: checked
     * against the first name in the list, the second broker would have to pass for the first.
     */
    private SslHandler newTlsHandler(SocketChannel channel, Address to) {
        SSLEngine engine = tlsContext.newEngine(channel.alloc(), to.host(), to.port());
        if (config.tls().verifyHostname()) {
            SSLParameters parameters = engine.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            engine.setSSLParameters(parameters);
        }
        return new SslHandler(engine);
    }

    /** Whether there is a usable connection right now. */
    public boolean isConnected() {
        Channel current = channel;
        return !closed && current != null && current.isActive();
    }

    /** The broker's id for the current session, if connected. */
    public Optional<String> sessionId() {
        return Optional.ofNullable(sessionId);
    }

    /**
     * The protocol version agreed with the broker for the current connection, if connected.
     *
     * <p>The newest that both speak. It can change when the client reconnects, because the broker
     * may have been upgraded meanwhile, or be a different one.
     */
    public OptionalInt protocolVersion() {
        return protocolVersion;
    }

    /**
     * Which connection this client is on, counted from one and incremented by every reconnection.
     *
     * <p>Exposed so a caller can detect that a reconnection happened between two operations, rather
     * than having to infer it from a {@link SessionLostException}.
     */
    public long sessionEpoch() {
        return sessionEpoch.get();
    }

    // ----------------------------------------------------------------------------------------
    // Sending
    // ----------------------------------------------------------------------------------------

    private int nextCorrelationId() {
        // Never zero: the broker uses zero for errors about a frame it could not read, and those
        // must not be mistaken for an answer to a real request.
        return correlationIds.updateAndGet(id -> id == Integer.MAX_VALUE ? 1 : id + 1);
    }

    /**
     * Sends a command and returns the answer without interpreting it.
     *
     * <p>The escape hatch: anything the typed methods do not cover, and the way to pipeline
     * explicitly. An {@link Response.Error} is returned rather than thrown.
     */
    public CompletableFuture<Response> sendAsync(Command command) {
        Channel target = requireChannel();
        return sendAsyncOn(target, command);
    }

    private CompletableFuture<Response> sendAsyncOn(Channel target, Command command) {
        return write(target, nextCorrelationId(), command);
    }

    private CompletableFuture<Response> write(Channel target, int correlationId, Command command) {
        PendingRequests pending = target.attr(LINK).get().pending;
        CompletableFuture<Response> answer = pending.register(correlationId);
        target.writeAndFlush(new FrameCodec.CommandEnvelope(correlationId, command))
                .addListener(write -> {
                    if (!write.isSuccess()) {
                        pending.forget(correlationId);
                        answer.completeExceptionally(new ConnectionException("could not send "
                                + command.getClass().getSimpleName() + named(" to ", target),
                                write.cause()));
                    }
                });
        return answer;
    }

    private Response sendOn(Channel target, Command command) {
        return sendOn(target, command, Deadline.NONE);
    }

    private Response sendOn(Channel target, Command command, Deadline deadline) {
        int correlationId = nextCorrelationId();
        CompletableFuture<Response> answer = write(target, correlationId, command);
        return await(answer, target, correlationId, command, deadline.atMost(config.requestTimeout()));
    }

    private Response send(Command command) {
        return sendOn(requireChannel(), command);
    }

    /**
     * Sends a command about something an earlier session was given, if this is still that session.
     *
     * <p>Asked of the connection the command is about to go down, and after waiting for one. The wait
     * is when sessions change: a transaction begun on the broker that has just stopped leading would
     * otherwise be committed on the one that leads now, by a number that there may be somebody else's.
     *
     * @param lost what to throw if it is not, given the session that this is
     */
    Response sendInSession(long epoch, Command command, LongFunction<SessionLostException> lost) {
        Channel target = requireChannel();
        long current = target.attr(LINK).get().epoch;
        if (current != epoch) {
            throw lost.apply(current);
        }
        return sendOn(target, command);
    }

    /** Which broker, where there is a choice of them and a message would not otherwise say. */
    private String named(String preposition, Channel target) {
        return hasSeveral() ? preposition + target.attr(LINK).get().address : "";
    }

    private Response await(CompletableFuture<Response> answer, Channel target, int correlationId,
                           Command command, Duration patience) {
        PendingRequests pending = target.attr(LINK).get().pending;
        try {
            return answer.get(patience.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pending.forget(correlationId);
            throw new RequestTimeoutException(command.getClass().getSimpleName()
                    + " was not answered" + named(" by ", target) + " within " + patience
                    + "; it may or may not have been applied");
        } catch (ExecutionException e) {
            throw unwrap(e.getCause(), command);
        } catch (InterruptedException e) {
            pending.forget(correlationId);
            Thread.currentThread().interrupt();
            throw new RelayMqException("interrupted waiting for an answer to "
                    + command.getClass().getSimpleName(), e);
        }
    }

    private static RuntimeException unwrap(Throwable cause, Command command) {
        if (cause instanceof RelayMqException alreadyOurs) {
            return alreadyOurs;
        }
        return new ConnectionException("failed to send " + command.getClass().getSimpleName(), cause);
    }

    /** Returns the response if it is the expected type, and throws a typed exception otherwise. */
    private static <T extends Response> T expect(Response response, Class<T> expected) {
        if (expected.isInstance(response)) {
            return expected.cast(response);
        }
        if (response instanceof Response.Error error) {
            throw new BrokerException(error.errorCode(), error.message());
        }
        throw new RelayMqException("expected " + expected.getSimpleName() + " but the broker sent "
                + response.getClass().getSimpleName());
    }

    // ----------------------------------------------------------------------------------------
    // Queues
    // ----------------------------------------------------------------------------------------

    /**
     * Creates a queue.
     *
     * @throws BrokerException with {@link com.relaymq.protocol.ErrorCode#QUEUE_EXISTS} if it is
     *                         already there
     */
    public void defineQueue(QueueDefinition definition) {
        expect(send(new Command.DefineQueue(
                definition.name(),
                definition.persistent(),
                definition.maxRedelivery(),
                definition.maxAbandoned(),
                definition.deadLetterQueue(),
                definition.visibilityTimeout().toMillis())), Response.Ok.class);
    }

    /**
     * Creates a queue, and says nothing if it already exists.
     *
     * <p>For start-up code that wants the queue to be there and does not care who created it.
     *
     * @return true if this call created it
     */
    public boolean defineQueueIfAbsent(QueueDefinition definition) {
        try {
            defineQueue(definition);
            return true;
        } catch (BrokerException e) {
            if (e.errorCode() == com.relaymq.protocol.ErrorCode.QUEUE_EXISTS) {
                return false;
            }
            throw e;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Producing
    // ----------------------------------------------------------------------------------------

    /** Sends a UTF-8 string with default options. */
    public long put(String queue, String body) {
        return put(queue, body.getBytes(StandardCharsets.UTF_8), PutOptions.defaults());
    }

    /** Sends a message with default options. */
    public long put(String queue, byte[] body) {
        return put(queue, body, PutOptions.defaults());
    }

    /**
     * Sends a message.
     *
     * <p>On a persistent queue this returns only once the broker has the message on stable storage.
     *
     * @return the broker-assigned message id
     */
    public long put(String queue, byte[] body, PutOptions options) {
        return expect(send(toPutCommand(queue, body, options, Command.NO_TRANSACTION)),
                Response.PutAccepted.class).messageId();
    }

    /**
     * Sends a message without waiting for the broker to confirm it.
     *
     * <p>The way to pipeline a batch: send many, then wait on all the futures. Note that the future
     * completing is still what makes the message durable — this defers the wait, it does not skip
     * it.
     *
     * <p>A refusal arrives as a {@link BrokerException} wrapped by {@link CompletableFuture}'s own
     * conventions: {@code CompletionException} from {@code join()} and {@code ExecutionException}
     * from {@code get()}. That wrapping is the JDK's, not this library's, so a caller wanting the
     * typed exception should unwrap the cause.
     */
    public CompletableFuture<Long> putAsync(String queue, byte[] body, PutOptions options) {
        return sendAsync(toPutCommand(queue, body, options, Command.NO_TRANSACTION))
                .thenApply(response -> expect(response, Response.PutAccepted.class).messageId());
    }

    static Command.Put toPutCommand(String queue, byte[] body, PutOptions options, long txnId) {
        return new Command.Put(queue, (byte) options.priority(),
                options.timeToLive().toMillis(), txnId, options.properties(), body);
    }

    // ----------------------------------------------------------------------------------------
    // Topics
    // ----------------------------------------------------------------------------------------

    /** Publishes a message to a topic with default options. */
    public int publish(String topic, String body) {
        return publish(topic, body.getBytes(StandardCharsets.UTF_8), PutOptions.defaults());
    }

    /** Publishes a message to a topic with default options. */
    public int publish(String topic, byte[] body) {
        return publish(topic, body, PutOptions.defaults());
    }

    /**
     * Publishes a message to a topic, for every subscription that wants it.
     *
     * <p>Returns only once the broker has the publication on stable storage, where any of the
     * matching subscriptions is durable.
     *
     * <p>The topic is checked here before the frame is sent, so a wildcard or a malformed address is
     * the caller's own exception rather than a round trip; the broker checks it again regardless.
     *
     * @return how many subscriptions it reached, which may be zero
     */
    public int publish(String topic, byte[] body, PutOptions options) {
        TopicAddress.parse(topic);
        return expect(send(toPublishCommand(topic, body, options, Command.NO_TRANSACTION)),
                Response.Published.class).delivered();
    }

    /**
     * Publishes without waiting for the broker to confirm it.
     *
     * <p>The counterpart of {@link #putAsync}, with the same conventions about how a refusal
     * arrives.
     */
    public CompletableFuture<Integer> publishAsync(String topic, byte[] body, PutOptions options) {
        TopicAddress.parse(topic);
        return sendAsync(toPublishCommand(topic, body, options, Command.NO_TRANSACTION))
                .thenApply(response -> expect(response, Response.Published.class).delivered());
    }

    static Command.Publish toPublishCommand(String topic, byte[] body, PutOptions options,
                                            long txnId) {
        return new Command.Publish(topic, (byte) options.priority(),
                options.timeToLive().toMillis(), txnId, options.properties(), body);
    }

    /**
     * Subscribes to a topic, and returns the queue to get from.
     *
     * <p>There is no separate receive call for topics, and that is the point: a subscription is a
     * queue, so whatever this returns is read with {@link #get(String)}, {@link #receive(String,
     * Duration)}, a selector, a long poll, a transaction -- everything a queue can do.
     *
     * <p>Calling this again with the same name and the same filter and selector is harmless and
     * returns the same queue, which is what lets a client re-subscribe on every reconnection without
     * first checking. Calling it with the same name and something different is refused.
     *
     * @param name        this subscriber's own name for the subscription, unique across the broker
     * @param topicFilter which topics it wants; {@code +} matches one level and {@code #} the rest
     * @param selector    which of those messages, or null for all of them
     * @param durable     whether it keeps accumulating while this client is away
     * @return the queue the subscription is delivered into
     */
    public String subscribe(String name, String topicFilter, String selector, boolean durable) {
        TopicFilter.parse(topicFilter);
        if (selector != null && !selector.isBlank()) {
            Selector.parse(selector);
        }
        return expect(send(new Command.Subscribe(name, topicFilter,
                selector == null ? Command.Subscribe.ANY : selector, durable)),
                Response.Subscribed.class).queue();
    }

    /** Subscribes without a selector. */
    public String subscribe(String name, String topicFilter, boolean durable) {
        return subscribe(name, topicFilter, null, durable);
    }

    /**
     * Subscribes until {@link #unsubscribe}, or until the broker restarts.
     *
     * <p>Non-durable: the subscription and everything on it are only in the broker's memory. It belongs
     * to its name and not to this connection, so it goes on collecting messages after the connection has
     * gone, until somebody unsubscribes. The name has to be unique across the broker while it exists.
     */
    public String subscribe(String name, String topicFilter) {
        return subscribe(name, topicFilter, null, false);
    }

    /**
     * Removes a subscription and every message waiting on it.
     *
     * <p>The only thing that stops a durable subscription accumulating. A durable subscription
     * nobody unsubscribes from is a queue that grows for as long as anybody publishes to its topic.
     */
    public void unsubscribe(String name) {
        expect(send(new Command.Unsubscribe(name)), Response.Ok.class);
    }

    // ----------------------------------------------------------------------------------------
    // Consuming
    // ----------------------------------------------------------------------------------------

    /**
     * Takes the next message, or returns empty at once if the queue has nothing ready.
     *
     * <p>Does not wait; {@link #receive(String, Duration)} is the one that does. The message is
     * leased to this client until it is acknowledged or the lease lapses.
     */
    public Optional<RelayMqMessage> get(String queue) {
        return get(queue, Command.Get.ANY);
    }

    /**
     * Takes the next message matching a selector, or returns empty at once if there is none.
     *
     * <p>Messages the selector does not match are left on the queue, untouched, for a consumer that
     * wants them. A selector cannot reorder a queue: among the messages it does match, priority and
     * arrival order hold as they always do.
     *
     * <p>The selector is parsed here before it is sent, so a malformed one is a
     * {@link com.relaymq.api.selector.SelectorException} from this call rather than a refusal
     * arriving later from the broker. The broker parses it again -- a client's word about its own
     * input is not evidence -- but a mistake is reported where it was made.
     *
     * @param selector a conditional expression over the messages' properties, or empty for any
     *                 message; see {@link com.relaymq.api.selector.Selector} for the language
     */
    public Optional<RelayMqMessage> get(String queue, String selector) {
        Selector.parse(selector);
        return take(new Command.Get(queue, Command.Get.NO_WAIT, selector));
    }

    /**
     * Waits up to {@code timeout} for a message.
     *
     * <p>The broker holds the request open rather than being asked again in a loop, so an idle
     * consumer costs one parked request and a message is handed over the moment it arrives. A
     * {@code timeout} longer than one request allows is served by asking again, which is invisible
     * to the caller.
     */
    public Optional<RelayMqMessage> receive(String queue, Duration timeout) {
        return receive(queue, timeout, Command.Get.ANY);
    }

    /** Waits up to {@code timeout} for a message matching a selector. */
    public Optional<RelayMqMessage> receive(String queue, Duration timeout, String selector) {
        Selector.parse(selector);
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long remainingMillis = (deadline - System.nanoTime()) / 1_000_000;
            if (remainingMillis <= 0) {
                return Optional.empty();
            }
            Optional<RelayMqMessage> message = waitForMessage(queue, remainingMillis, selector);
            if (message.isPresent()) {
                return message;
            }
        }
    }

    /**
     * Waits indefinitely for a message.
     *
     * <p>What {@code MessageConsumer.receive()} needs. Returns empty only if the client is closed or
     * the waiting thread is interrupted, since otherwise there is nothing to report.
     */
    public Optional<RelayMqMessage> receive(String queue) {
        return receive(queue, Command.Get.ANY);
    }

    /** Waits indefinitely for a message matching a selector. */
    public Optional<RelayMqMessage> receive(String queue, String selector) {
        Selector.parse(selector);
        while (!closed && !Thread.currentThread().isInterrupted()) {
            Optional<RelayMqMessage> message = waitForMessage(queue, Long.MAX_VALUE, selector);
            if (message.isPresent()) {
                return message;
            }
        }
        return Optional.empty();
    }

    /**
     * One parked request, for at most as long as this client will wait for any answer.
     *
     * <p>The wait asked of the broker is kept below the request timeout on purpose. If they were
     * equal, a request the broker was still legitimately holding would be abandoned by the client at
     * the same moment, and every idle consumer would see a spurious timeout.
     */
    private Optional<RelayMqMessage> waitForMessage(String queue, long remainingMillis,
                                                    String selector) {
        long headroomMillis = Math.max(POLL_MINIMUM.toMillis(),
                config.requestTimeout().toMillis() - WAIT_HEADROOM.toMillis());
        long waitMillis = Math.min(remainingMillis, headroomMillis);

        return take(new Command.Get(queue, waitMillis, selector));
    }

    private Optional<RelayMqMessage> take(Command.Get get) {
        Channel target = requireChannel();
        Response response = sendOn(target, get);
        if (response instanceof Response.NoMessage) {
            return Optional.empty();
        }
        // Marked with the session it was asked for in. By now there may be another, which has never
        // heard of this message.
        return Optional.of(toMessage(expect(response, Response.Delivered.class),
                target.attr(LINK).get().epoch));
    }

    /**
     * Confirms a message is handled, so the broker may forget it.
     *
     * @throws SessionLostException if the client reconnected since the message arrived, in which
     *                              case the broker has already returned it for redelivery
     * @throws BrokerException      with {@link com.relaymq.protocol.ErrorCode#LEASE_LAPSED} if the
     *                              lease ran out and another consumer has the message
     */
    public void acknowledge(RelayMqMessage message) {
        requireSameSession(message);
        expect(sendAbout(message,
                new Command.Ack(message.queue(), message.id(), Command.NO_TRANSACTION)),
                Response.Ok.class);
    }

    /**
     * Gives a message back and reports that this consumer could not handle it.
     *
     * <p>Advances the message's backout count, which is what {@code maxRedelivery} is measured
     * against, so enough of these send the message to its dead letter queue. A consumer that is
     * handing a message back without having tried it wants {@link #release} instead.
     */
    public void negativeAcknowledge(RelayMqMessage message) {
        requireSameSession(message);
        expect(sendAbout(message, new Command.Nack(message.queue(), message.id())),
                Response.Ok.class);
    }

    /**
     * Gives a message back without saying anything against it.
     *
     * <p>The message is requeued with neither of its counts touched, so releasing it costs it
     * nothing: this is for a consumer shutting down, looking at a queue, or finding that a message
     * is not its work after all. Use {@link #negativeAcknowledge} to report an actual failure --
     * that is the one the dead letter queue is listening to.
     *
     * @throws SessionLostException if the client reconnected since the message arrived, in which
     *                              case the broker has already returned it
     * @throws BrokerException      with {@link com.relaymq.protocol.ErrorCode#LEASE_LAPSED} if the
     *                              lease ran out and another consumer has the message
     */
    public void release(RelayMqMessage message) {
        requireSameSession(message);
        expect(sendAbout(message, new Command.Release(message.queue(), message.id())),
                Response.Ok.class);
    }

    private void requireSameSession(RelayMqMessage message) {
        long current = sessionEpoch.get();
        if (message.sessionEpoch() != current) {
            throw messageLost(message, current);
        }
    }

    private Response sendAbout(RelayMqMessage message, Command command) {
        return sendInSession(message.sessionEpoch(), command, current -> messageLost(message, current));
    }

    private static SessionLostException messageLost(RelayMqMessage message, long current) {
        return new SessionLostException("message " + message.id() + " on " + message.queue()
                + " arrived on an earlier connection (session " + message.sessionEpoch()
                + ", now " + current + "); the broker returned it for redelivery when that "
                + "connection dropped, so acknowledging it now would acknowledge nothing");
    }

    private static RelayMqMessage toMessage(Response.Delivered delivered, long epoch) {
        return new RelayMqMessage(delivered.messageId(), delivered.queue(), delivered.priority(),
                delivered.enqueueTime(), delivered.expiryTime(), delivered.redeliveryCount(),
                delivered.abandonedCount(),
                delivered.properties(), delivered.body(), epoch);
    }

    // ----------------------------------------------------------------------------------------
    // Transactions
    // ----------------------------------------------------------------------------------------

    /**
     * Begins a transaction, whose puts and acknowledgements take effect together or not at all.
     *
     * <p>The returned handle is {@link AutoCloseable} and rolls back if it is closed without being
     * resolved, so a transaction cannot be left open by an early return or a thrown exception.
     */
    public ClientTransaction beginTransaction() {
        Channel target = requireChannel();
        Response.TransactionBegun begun = expect(sendOn(target, new Command.BeginTransaction()),
                Response.TransactionBegun.class);
        return new ClientTransaction(this, begun.txnId(), target.attr(LINK).get().epoch);
    }

    /**
     * Commits a branch this broker prepared, whoever prepared it.
     *
     * <p>The connection that prepared it may always resolve it. Any other connection -- a
     * transaction manager that has restarted, an operator unblocking a queue -- needs {@code admin}
     * on the broker, because it is deciding the fate of somebody else's work.
     *
     * @throws BrokerException if no such branch is in doubt, which is also the answer for a branch
     *                         that was already resolved: the broker keeps no record of which
     */
    public void commitPrepared(Xid xid) {
        expect(send(new Command.CommitPrepared(xid)), Response.Ok.class);
    }

    /** Rolls back a branch this broker prepared, returning its messages for redelivery. */
    public void rollbackPrepared(Xid xid) {
        expect(send(new Command.RollbackPrepared(xid)), Response.Ok.class);
    }

    /**
     * Every branch the broker has prepared and not yet resolved: XA's {@code recover}.
     *
     * <p>What a transaction manager asks after its own crash, to find the work it left behind. An
     * empty list is the ordinary answer. Requires {@code admin} on the broker, because the list is a
     * list of what somebody else is in the middle of.
     *
     * <p>In the order the broker prepared them, which is the order they are easiest to read in.
     *
     * <p>A leader that waits for replicas answers when they have what the list says, because whoever
     * asks will act on it. A follower lists what is in its own log, which may be behind or be discarded:
     * enough to look at, and not to decide anything by.
     *
     * @throws BrokerException if the replicas did not have it in time. What is in doubt is then not
     *                         known, and in particular it is not known that nothing is; ask again
     */
    public List<Xid> preparedTransactions() {
        return expect(send(new Command.PreparedTransactions()),
                Response.PreparedTransactions.class).branches();
    }

    // A package-private hook for ClientTransaction, so transaction state stays in one place.

    static <T extends Response> T expectFor(Response response, Class<T> expected) {
        return expect(response, expected);
    }

    // ----------------------------------------------------------------------------------------
    // Monitoring
    // ----------------------------------------------------------------------------------------

    /** Statistics for every queue the broker knows about. */
    public List<QueueStatistics> queueStatistics() {
        Response.Stats stats = expect(send(new Command.QueueStats("")), Response.Stats.class);
        List<QueueStatistics> result = new ArrayList<>(stats.queues().size());
        for (Response.QueueDepth depth : stats.queues()) {
            result.add(toStatistics(depth));
        }
        return List.copyOf(result);
    }

    /** Statistics for one queue. */
    public QueueStatistics queueStatistics(String queue) {
        Response.Stats stats = expect(send(new Command.QueueStats(queue)), Response.Stats.class);
        if (stats.queues().isEmpty()) {
            throw new RelayMqException("the broker reported no statistics for queue " + queue);
        }
        return toStatistics(stats.queues().get(0));
    }

    /**
     * Every topic subscription this user may browse.
     *
     * <p>The same listing the administration API serves, through the same command, because a route
     * that reached past the wire protocol would be a second answer to the same question. A client
     * that can read it is a client that can show it without knowing how the broker names the queue
     * behind a subscription.
     */
    public List<SubscriptionStatistics> subscriptionStatistics() {
        Response.Subscriptions answer =
                expect(send(new Command.SubscriptionStats()), Response.Subscriptions.class);
        List<SubscriptionStatistics> result = new ArrayList<>(answer.subscriptions().size());
        for (Response.SubscriptionInfo subscription : answer.subscriptions()) {
            result.add(new SubscriptionStatistics(
                    subscription.name(),
                    subscription.topicFilter(),
                    // Normalised to null here rather than passed through, so that every caller does
                    // not have to decide for itself whether an empty string means "no selector".
                    subscription.selector() == null || subscription.selector().isEmpty()
                            ? null : subscription.selector(),
                    subscription.durable(),
                    subscription.queue(),
                    subscription.depth(),
                    subscription.inFlight()));
        }
        return List.copyOf(result);
    }

    private static QueueStatistics toStatistics(Response.QueueDepth depth) {
        return new QueueStatistics(depth.queue(), depth.persistent(), depth.depth(),
                depth.inFlight(), depth.held(), depth.inDoubt(), depth.totalEnqueued(),
                depth.totalAcknowledged());
    }

    /** What the broker reports about itself: its version, its totals, and its log. */
    public BrokerStatistics brokerStatistics() {
        Response.BrokerInfo info = expect(send(new Command.BrokerInfo()), Response.BrokerInfo.class);
        return new BrokerStatistics(
                info.version(),
                info.protocolVersion(),
                java.time.Duration.ofMillis(info.uptimeMillis()),
                info.queues(),
                info.totalDepth(),
                info.totalInFlight(),
                info.openTransactions(),
                info.parkedRequests(),
                info.logSegments(),
                info.logBytes(),
                info.nextLogSequence(),
                info.liveMessages(),
                info.unsettledDeliveries(),
                info.bodyCacheBytes(),
                info.bodyCacheMaxBytes(),
                info.bodyCacheHits(),
                info.bodyCacheMisses(),
                info.encrypted(),
                info.authenticationRequired(),
                info.oldestProtocolVersion(),
                info.logFormat());
    }

    // ----------------------------------------------------------------------------------------
    // Administration
    // ----------------------------------------------------------------------------------------

    /**
     * Discards every message on a queue, keeping the queue.
     *
     * <p>Not undoable, and not a tidy-up: this is the operation for a queue that has filled with
     * messages nobody wants. Messages currently leased to consumers go too.
     *
     * @return how many messages were discarded
     */
    public long purgeQueue(String queue) {
        return expect(send(new Command.PurgeQueue(queue)), Response.Purged.class).messagesRemoved();
    }

    /**
     * Removes a queue and everything on it.
     *
     * @return how many messages went with it
     * @throws BrokerException with {@link com.relaymq.protocol.ErrorCode#INVALID_ARGUMENT} if a
     *                         transaction that has put something on the queue or acknowledged
     *                         something from it is still open or in doubt, or if the queue is a topic
     *                         subscription's, which goes with {@link #unsubscribe}
     */
    public long deleteQueue(String queue) {
        return expect(send(new Command.DeleteQueue(queue)), Response.Purged.class).messagesRemoved();
    }

    /**
     * Sends every message on a dead letter queue back to the queue it came from, to be tried again.
     *
     * @see #requeue(String, String, long)
     */
    public RequeueResult requeue(String queue) {
        return requeue(queue, null, Long.MAX_VALUE);
    }

    /**
     * Moves messages off a dead letter queue, to be tried again.
     *
     * <p>A message starts again with no attempts against it, in its old place in the order. Each is
     * moved in one step, so that a crash leaves it on one queue or on the other. One that a consumer has
     * taken from the dead letter queue stays there.
     *
     * <p>Goes through the queue once. A message that fails again meanwhile is not sent round a second
     * time, and the ones behind it still have their turn.
     *
     * <p>Needs admin rights on the dead letter queue and the right to put on each queue a message goes
     * to. Messages from a queue that this user has no such right to are left, and counted. With a target,
     * it also needs the right to consume from the dead letter queue.
     *
     * @param queue  the queue to take them from
     * @param target the queue to put them on, or null for the one each of them came from
     * @param max    the most to move, those of the highest priority and the oldest first
     * @throws BrokerException if the broker refuses, or is of a release that cannot do this. Its message
     *                         says how many had been moved by then, if any had
     */
    public RequeueResult requeue(String queue, String target, long max) {
        if (max < 1) {
            throw new IllegalArgumentException("the most messages to requeue has to be at least 1, not "
                    + max);
        }
        if (target != null && target.isBlank()) {
            throw new IllegalArgumentException("a queue to requeue to needs a name; null is for the one"
                    + " that each message came from");
        }
        RequeueResult all = new RequeueResult(0, 0, 0, 0, 0, 0, 0);
        // As many as there are now, and no more: others may be dead-lettered for as long as this runs.
        long there = Long.MAX_VALUE;
        String after = "";
        while (true) {
            Response.Requeued part;
            try {
                requireRequeue();
                part = expect(send(new Command.Requeue(queue, target,
                        (int) Math.min(max - all.moved(), Integer.MAX_VALUE), after)),
                        Response.Requeued.class);
            } catch (BrokerException e) {
                throw all.moved() == 0 ? e : new BrokerException(e.errorCode(),
                        e.getMessage().substring(e.errorCode().name().length() + 2) + ", after "
                                + all.moved() + " message(s) had been requeued");
            }
            if (after.isEmpty()) {
                there = (long) part.moved() + part.waiting();
            }
            all = all.and(part);
            after = part.next();
            if (after.isEmpty() || all.moved() >= max || all.moved() + all.stayed() >= there) {
                return all;
            }
        }
    }

    /** An older broker answers a command it does not know by closing the connection. */
    private void requireRequeue() {
        if (protocolVersion.isEmpty()) {
            ping();
        }
        int version = protocolVersion.orElse(Protocol.REQUEUE_SINCE);
        if (version < Protocol.REQUEUE_SINCE) {
            throw new BrokerException(ErrorCode.UNSUPPORTED_VERSION, "this broker is of a release that"
                    + " cannot requeue messages: it speaks protocol " + version + ", and that came with "
                    + Protocol.REQUEUE_SINCE);
        }
    }

    /**
     * Asks the broker to discard the parts of its log that recovery no longer reads.
     *
     * <p>The broker also does this on its own timer. This is for when the disk, rather than the
     * timer, has become the pressing concern.
     */
    public PruneResult pruneLog() {
        Response.Pruned pruned = expect(send(new Command.PruneLog()), Response.Pruned.class);
        return new PruneResult(pruned.horizonSequence(), pruned.segmentsRemoved(),
                pruned.bytesReclaimed(), pruned.segmentsRemaining(), pruned.bytesRemaining());
    }

    /**
     * Has the broker re-read its user and policy files, and its certificate if it has one.
     *
     * <p>The new policy governs the next request of every session already open. A connection whose
     * user's line in the user file has gone or changed, a new password included, is closed; every other
     * one is left alone. This client's own is no exception, and is closed after it has been answered.
     *
     * <p>A new certificate is given to connections made from then on and closes none.
     */
    public void reloadSecurity() {
        expect(send(new Command.ReloadSecurity()), Response.Ok.class);
    }

    /**
     * Asks this broker what its replication role is and how its replicas are keeping up.
     *
     * <p>Needs browse rights on {@code $broker}, not admin: deciding whether to promote means
     * reading the positions first, and a monitoring account that can read and change nothing is the
     * right account to be scraping this.
     */
    public ReplicationStatus replicationStatus() {
        Response.Replication state =
                expect(send(new Command.ReplicationStatus()), Response.Replication.class);
        java.util.List<ReplicationStatus.Replica> replicas =
                new java.util.ArrayList<>(state.replicas().size());
        for (Response.ReplicaPosition position : state.replicas()) {
            replicas.add(new ReplicationStatus.Replica(
                    position.replicaId(),
                    position.acknowledgedSequence(),
                    position.millisSinceContact() < 0
                            ? null
                            : java.time.Duration.ofMillis(position.millisSinceContact()),
                    position.caughtUp()));
        }
        return new ReplicationStatus(state.role(), state.epoch(), state.leaderId(),
                state.nextSequence(), state.acceptingWrites(), state.minimumReplicas(),
                state.state(), state.votedFor(), state.clusterSize(), state.lastEpoch(), replicas);
    }

    /**
     * Makes this broker the leader of a new epoch.
     *
     * <p>Refused unless the follower holds everything its leader had. {@code force} overrides that
     * and accepts the loss of whatever it is missing — records that were acknowledged to clients, so
     * this is a real decision and not a retry flag.
     *
     * <p>Nothing here prevents promoting a second broker while the first is still running, and
     * nothing on the broker does either. Two brokers that both believe they lead will both accept
     * writes, and the two logs will not be reconcilable afterwards. Promote the old leader's
     * successor only once you know the old leader is down or fenced off.
     *
     * @return the epoch this broker now leads, and where its log ends
     */
    public Promotion promote(boolean force) {
        Response.Promoted promoted =
                expect(send(new Command.Promote(force)), Response.Promoted.class);
        return new Promotion(promoted.epoch(), promoted.nextSequence());
    }

    /** The result of a promotion: the epoch now led, and where that broker's log ends. */
    public record Promotion(long epoch, long nextSequence) {
    }

    /**
     * Adds a broker to the cluster.
     *
     * <p>Sent to the leader, and only useful on a cluster that elects its own leader. The broker
     * being added must already be running and fetching from the cluster: it is made a voter after it
     * has caught up, never before, because a voter that holds nothing is a voter every write has to
     * wait for.
     *
     * <p>This call does not return until the change is committed, which takes two rounds of
     * agreement and can therefore take seconds. A refusal -- not the leader, already a member, a
     * change already running -- comes back as a result with {@code succeeded} false and the current
     * membership, not as an exception: the operator wants to see where the cluster is either way.
     *
     * @param host the address the <em>other brokers</em> will reach it at, which need not be the one
     *             this client used to reach anybody
     */
    public ClusterChange addBroker(String brokerId, String host, int port) {
        return clusterChange(Command.ChangeMembership.add(brokerId, host, port));
    }

    /**
     * Removes a broker from the cluster, the leader itself included.
     *
     * <p>A leader asked to remove itself carries out the change and then stands down, in that order,
     * because the change needs an authority to carry it out and giving that up first would leave it
     * half done. Removing a broker does not stop it; it stops the others counting it.
     */
    public ClusterChange removeBroker(String brokerId) {
        return clusterChange(Command.ChangeMembership.remove(brokerId));
    }

    private ClusterChange clusterChange(Command.ChangeMembership command) {
        Response.Membership answer = expect(send(command), Response.Membership.class);
        return new ClusterChange(answer.succeeded(), answer.detail(), answer.members(),
                answer.membersLeaving());
    }

    /**
     * What a membership change did, and what the cluster is now.
     *
     * <p>{@code membersLeaving} is empty unless the change stopped half way, in which case the
     * cluster is in a joint configuration: correct, still serving, and needing a majority of both
     * lists for anything. {@code detail} is written to be shown to a person as it stands.
     */
    public record ClusterChange(boolean succeeded, String detail, List<String> members,
                                List<String> membersLeaving) {

        public ClusterChange {
            members = List.copyOf(members);
            membersLeaving = List.copyOf(membersLeaving);
        }

        public boolean isJoint() {
            return !membersLeaving.isEmpty();
        }
    }

    /** Checks the broker is answering. */
    public void ping() {
        expect(send(new Command.Ping()), Response.Pong.class);
    }

    /** How many requests have been sent but not yet answered. */
    public int outstandingRequests() {
        Channel current = channel;
        return current == null ? 0 : current.attr(LINK).get().pending.outstanding();
    }

    // ----------------------------------------------------------------------------------------

    /**
     * Closes the connection.
     *
     * <p>Anything still outstanding fails rather than hanging, and any open transaction is rolled
     * back by the broker when it sees the connection go.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        synchronized (connectionLock) {
            connectionLock.notifyAll();
        }
        Channel current = channel;
        if (current != null) {
            current.close().awaitUninterruptibly(2, TimeUnit.SECONDS);
            current.attr(LINK).get().pending.failAll(new ConnectionException("the client was closed"));
        }
        shutdownPools();
    }

    private void shutdownPools() {
        reconnector.shutdownNow();
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS);
    }

    @Override
    public String toString() {
        return "RelayMqClient[" + address
                + ", connected=" + isConnected() + ", session=" + sessionEpoch.get() + "]";
    }
}
