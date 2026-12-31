package com.relaymq.client;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicAddress;
import com.relaymq.api.topic.TopicFilter;

import com.relaymq.client.internal.ClientChannelHandler;
import com.relaymq.client.internal.CommandFrameEncoder;
import com.relaymq.client.internal.PendingRequests;
import com.relaymq.client.internal.ResponseFrameDecoder;
import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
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

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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
import java.util.logging.Level;
import java.util.logging.Logger;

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
 */
public final class RelayMqClient implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(RelayMqClient.class.getName());

    /** Floor on the wait asked of the broker, so a tiny request timeout still asks for something. */
    private static final Duration POLL_MINIMUM = Duration.ofMillis(10);

    /** Kept back from the request timeout, so a parked request is never abandoned at its own deadline. */
    private static final Duration WAIT_HEADROOM = Duration.ofSeconds(2);

    private final ClientConfig config;
    private final SslContext tlsContext;
    private final EventLoopGroup group;
    private final ScheduledExecutorService reconnector;
    private final PendingRequests pending = new PendingRequests();
    private final AtomicInteger correlationIds = new AtomicInteger(1);
    private final AtomicLong sessionEpoch = new AtomicLong();
    private final Object connectionLock = new Object();

    private volatile Channel channel;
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

    private void openConnection() {
        Bootstrap bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) config.connectTimeout().toMillis())
                // A request/response protocol must not wait on Nagle's algorithm; that would add
                // latency to every command.
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel socketChannel) {
                        if (config.tls() != null) {
                            socketChannel.pipeline().addLast("tls", newTlsHandler(socketChannel));
                        }
                        ResponseFrameDecoder decoder = new ResponseFrameDecoder(offered);
                        socketChannel.pipeline()
                                .addLast("frameDecoder", decoder)
                                .addLast("frameEncoder", new CommandFrameEncoder(decoder))
                                .addLast("client", new ClientChannelHandler(
                                        pending, RelayMqClient.this::onDisconnect));
                    }
                });

        ChannelFuture connectFuture = bootstrap.connect(config.host(), config.port());
        if (!connectFuture.awaitUninterruptibly(config.connectTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
            connectFuture.cancel(true);
            throw new ConnectionException("timed out connecting to " + config.host() + ":" + config.port()
                    + " after " + config.connectTimeout());
        }
        if (!connectFuture.isSuccess()) {
            throw new ConnectionException("could not connect to " + config.host() + ":" + config.port(),
                    connectFuture.cause());
        }

        Channel newChannel = connectFuture.channel();
        // The handshake goes over the new channel directly: the client is not "connected" until the
        // broker has agreed a version, so it must not go through the normal send path, which waits
        // for exactly that.
        Response response;
        try {
            response = sendOn(newChannel,
                    new Command.Connect(offered, config.clientId(), config.credentials()));
        } catch (RuntimeException e) {
            // Not answered in time, most likely. Left open, the socket would be a connection the
            // broker goes on holding for a client that has given up on it.
            newChannel.close().awaitUninterruptibly();
            throw e;
        }
        if (response instanceof Response.Error error) {
            newChannel.close().awaitUninterruptibly();
            throw new BrokerException(error.errorCode(), "handshake refused: " + error.message());
        }
        if (!(response instanceof Response.Connected connected)) {
            newChannel.close().awaitUninterruptibly();
            throw new ConnectionException("expected a handshake answer, got " + response);
        }
        if (!offered.includes(connected.protocolVersion())) {
            newChannel.close().awaitUninterruptibly();
            throw new ConnectionException("the broker answered in protocol version "
                    + connected.protocolVersion() + ", which this client did not offer");
        }

        use(newChannel, connected);
        LOG.fine(() -> "connected to " + config.host() + ":" + config.port()
                + " as session " + connected.sessionId());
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
            channel = newChannel;
            sessionId = connected.sessionId();
            protocolVersion = OptionalInt.of(connected.protocolVersion());
            lastFailure = null;
            reported = null;
            sessionEpoch.incrementAndGet();
            reconnecting = false;
            connectionLock.notifyAll();
        }
    }

    private void onDisconnect(Throwable cause) {
        synchronized (connectionLock) {
            channel = null;
            sessionId = null;
            protocolVersion = OptionalInt.empty();
        }
        if (closed || !config.reconnectPolicy().enabled()) {
            return;
        }
        synchronized (connectionLock) {
            if (reconnecting) {
                return;
            }
            reconnecting = true;
        }
        LOG.fine(() -> "connection lost (" + cause.getMessage() + "); reconnecting");
        scheduleReconnect(1);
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
                openConnection();
                LOG.info(() -> "reconnected to " + config.host() + ":" + config.port()
                        + " after " + attempt + " attempt(s)");
            } catch (RuntimeException e) {
                boolean news;
                synchronized (connectionLock) {
                    BrokerException refused = e instanceof BrokerException b ? b : null;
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
                            () -> "reconnect attempt " + attempt + " to " + config.host() + ":"
                                    + config.port() + " failed: " + e.getMessage());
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
            throw new ConnectionException("not connected to " + config.host() + ":" + config.port());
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
            String none = "no connection to " + config.host() + ":" + config.port()
                    + (reconnecting ? " after waiting " + config.connectTimeout()
                            : ", and no attempt to make one is under way");
            throw lastFailure == null
                    ? new ConnectionException(none)
                    : new ConnectionException(none + "; the last attempt failed: "
                            + lastFailure.getMessage(), lastFailure);
        }
    }

    /** Whether there is a usable connection right now. */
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
                LOG.warning(() -> "hostname verification is off for " + config.host() + ":"
                        + config.port() + ": the connection is encrypted but the broker's identity "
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
     * that check and for SNI.
     */
    private SslHandler newTlsHandler(SocketChannel channel) {
        SSLEngine engine = tlsContext.newEngine(channel.alloc(), config.host(), config.port());
        if (config.tls().verifyHostname()) {
            SSLParameters parameters = engine.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            engine.setSSLParameters(parameters);
        }
        return new SslHandler(engine);
    }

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
        int correlationId = nextCorrelationId();
        CompletableFuture<Response> answer = pending.register(correlationId);
        target.writeAndFlush(new FrameCodec.CommandEnvelope(correlationId, command))
                .addListener(write -> {
                    if (!write.isSuccess()) {
                        pending.forget(correlationId);
                        answer.completeExceptionally(new ConnectionException(
                                "could not send " + command.getClass().getSimpleName(), write.cause()));
                    }
                });
        return answer;
    }

    private Response sendOn(Channel target, Command command) {
        int correlationId = nextCorrelationId();
        CompletableFuture<Response> answer = pending.register(correlationId);
        target.writeAndFlush(new FrameCodec.CommandEnvelope(correlationId, command))
                .addListener(write -> {
                    if (!write.isSuccess()) {
                        pending.forget(correlationId);
                        answer.completeExceptionally(new ConnectionException(
                                "could not send " + command.getClass().getSimpleName(), write.cause()));
                    }
                });
        return await(answer, correlationId, command);
    }

    private Response send(Command command) {
        return sendOn(requireChannel(), command);
    }

    private Response await(CompletableFuture<Response> answer, int correlationId, Command command) {
        try {
            return answer.get(config.requestTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pending.forget(correlationId);
            throw new RequestTimeoutException(command.getClass().getSimpleName()
                    + " was not answered within " + config.requestTimeout()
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
        Response response = send(new Command.Get(queue, Command.Get.NO_WAIT, selector));
        if (response instanceof Response.NoMessage) {
            return Optional.empty();
        }
        return Optional.of(toMessage(expect(response, Response.Delivered.class)));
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

        Response response = send(new Command.Get(queue, waitMillis, selector));
        if (response instanceof Response.NoMessage) {
            return Optional.empty();
        }
        return Optional.of(toMessage(expect(response, Response.Delivered.class)));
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
        expect(send(new Command.Ack(message.queue(), message.id(), Command.NO_TRANSACTION)),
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
        expect(send(new Command.Nack(message.queue(), message.id())), Response.Ok.class);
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
        expect(send(new Command.Release(message.queue(), message.id())), Response.Ok.class);
    }

    private void requireSameSession(RelayMqMessage message) {
        long current = sessionEpoch.get();
        if (message.sessionEpoch() != current) {
            throw new SessionLostException("message " + message.id() + " on " + message.queue()
                    + " arrived on an earlier connection (session " + message.sessionEpoch()
                    + ", now " + current + "); the broker returned it for redelivery when that "
                    + "connection dropped, so acknowledging it now would acknowledge nothing");
        }
    }

    RelayMqMessage toMessage(Response.Delivered delivered) {
        return new RelayMqMessage(delivered.messageId(), delivered.queue(), delivered.priority(),
                delivered.enqueueTime(), delivered.expiryTime(), delivered.redeliveryCount(),
                delivered.abandonedCount(),
                delivered.properties(), delivered.body(), sessionEpoch.get());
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
        Response.TransactionBegun begun = expect(send(new Command.BeginTransaction()),
                Response.TransactionBegun.class);
        return new ClientTransaction(this, begun.txnId(), sessionEpoch.get());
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
     */
    public List<Xid> preparedTransactions() {
        return expect(send(new Command.PreparedTransactions()),
                Response.PreparedTransactions.class).branches();
    }

    // Package-private hooks for ClientTransaction, so transaction state stays in one place.

    Response sendForTransaction(Command command) {
        return send(command);
    }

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
     * Has the broker re-read its user and policy files.
     *
     * <p>The new policy governs the next request of every session already open. A connection whose
     * user's line in the user file has gone or changed, a new password included, is closed; every other
     * one is left alone. This client's own is no exception, and is closed after it has been answered.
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
        return pending.outstanding();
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
        }
        pending.failAll(new ConnectionException("the client was closed"));
        shutdownPools();
    }

    private void shutdownPools() {
        reconnector.shutdownNow();
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS);
    }

    @Override
    public String toString() {
        return "RelayMqClient[" + config.host() + ":" + config.port()
                + ", connected=" + isConnected() + ", session=" + sessionEpoch.get() + "]";
    }
}
