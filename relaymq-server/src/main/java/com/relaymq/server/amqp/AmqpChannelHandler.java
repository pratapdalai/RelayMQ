package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.SaslPerformative;
import com.relaymq.core.QueueManager;
import com.relaymq.server.UsersReloaded;
import com.relaymq.server.InboundBacklog;
import com.relaymq.server.replication.WriteConcern;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.DecoderException;
import io.netty.util.concurrent.ScheduledFuture;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Drives one {@link AmqpConnection} from a Netty channel.
 *
 * <h2>Which thread this runs on</h2>
 *
 * <p>Added to the pipeline on the AMQP pool, not the I/O pool, because a transfer ends in a
 * {@code put} and a put touches a disk. The pool pins a channel to one of its threads for that
 * channel's life, and every continuation runs on that same thread, so the connection's state needs
 * no locking of its own -- which for a state machine of this size is what keeps it reviewable.
 *
 * <p>That pool is the AMQP listener's own, not shared with native connections, and the separation is
 * load-bearing rather than tidiness. A continuation's first half is the in-memory apply of a write,
 * and an apply must never be queued behind a thread waiting for it. Native connections carry
 * commands that do wait that way -- a purge, a delete -- so sharing threads with them would put an
 * apply behind a wait for itself. Nothing an AMQP connection does waits for an apply, so on these
 * threads the cycle cannot form. See {@link com.relaymq.server.RelayMqServer}.
 *
 * <h2>Waking a consumer</h2>
 *
 * <p>A receiver with credit and an empty queue is the AMQP equivalent of a parked {@code Get}: the
 * broker owes it a message the moment one arrives. The queue manager's activity listener is how that
 * news travels, and it arrives on whichever thread did the put, holding the queue manager's lock —
 * so the listener does nothing but hand the queue's name to this channel's own executor. Doing the
 * delivery there would run the whole broker's work on one producer's thread.
 */
public final class AmqpChannelHandler extends ChannelInboundHandlerAdapter {

    private static final Logger LOG = Logger.getLogger(AmqpChannelHandler.class.getName());

    /**
     * How long a peer is given to answer a close this broker started, before the socket is closed
     * under it.
     *
     * <p>Long enough for a client on a slow link to read the close and reply; short enough that a
     * peer which never replies holds a socket and nothing else for a few seconds. By then it holds
     * no messages and no place in the connection count: both were given back when the close was
     * sent, so a refused client waiting here does not keep the next one out.
     */
    static final long CLOSE_LINGER_MILLIS = 5_000;

    private final QueueManager manager;
    private final SecurityConfig security;
    private final AmqpFrameDecoder decoder;
    private final boolean encrypted;
    private final AmqpLinkRegistry suspendedLinks;
    private final Executor blocking;
    private final com.relaymq.server.ConnectionLimit connections;
    private final WriteConcern writeConcern;

    private AmqpConnection connection;
    private QueueManager.ActivityListener activityListener;
    private ScheduledFuture<?> heartbeat;
    private boolean loggedIn;

    public AmqpChannelHandler(QueueManager manager, SecurityConfig security,
                              AmqpFrameDecoder decoder, boolean encrypted, Executor blocking) {
        this(manager, security, decoder, encrypted, new AmqpLinkRegistry(), blocking);
    }

    /**
     * @param suspendedLinks shared by every connection on this broker, because the connection that
     *                       resumes a link is never the one that suspended it
     * @param blocking       where a queue-manager call that waits for the disk is run. Never this
     *                       channel's own executor, which is where the connection's applies go; see
     *                       {@link AmqpConnection}
     */
    public AmqpChannelHandler(QueueManager manager, SecurityConfig security,
                              AmqpFrameDecoder decoder, boolean encrypted,
                              AmqpLinkRegistry suspendedLinks, Executor blocking) {
        this(manager, security, decoder, encrypted, suspendedLinks, blocking,
                com.relaymq.server.ConnectionLimit.unlimited(), WriteConcern.none());
    }

    /**
     * @param connections the broker-wide count of connected clients, shared with the native
     *                    listener so that one ceiling covers both ports
     * @param writeConcern the broker's one wait for replicas, shared with the native listener so that
     *                     being told "accepted" means the same on both ports
     */
    public AmqpChannelHandler(QueueManager manager, SecurityConfig security,
                              AmqpFrameDecoder decoder, boolean encrypted,
                              AmqpLinkRegistry suspendedLinks, Executor blocking,
                              com.relaymq.server.ConnectionLimit connections,
                              WriteConcern writeConcern) {
        this.writeConcern = Objects.requireNonNull(writeConcern, "writeConcern");
        this.connections = Objects.requireNonNull(connections, "connections");
        this.manager = manager;
        this.security = security;
        this.decoder = decoder;
        this.encrypted = encrypted;
        this.suspendedLinks = suspendedLinks;
        this.blocking = Objects.requireNonNull(blocking, "blocking");
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        // ctx.executor() is this channel's own thread for the whole of its life, which is what every
        // continuation is handed back to.
        connection = new AmqpConnection(manager, security, new NettyOutput(ctx, decoder), encrypted,
                String.valueOf(ctx.channel().remoteAddress()), suspendedLinks, ctx.executor(),
                blocking, writeConcern);
        connection.limitConnections(connections);

        activityListener = new QueueManager.ActivityListener() {
            // On whichever thread has the queue manager's lock. Handed over at once.
            @Override
            public void onQueueActivity(String queue) {
                tell(there -> there.onQueueActivity(queue));
            }

            @Override
            public void onForgotten() {
                tell(AmqpConnection::onForgotten);
            }

            private void tell(Consumer<AmqpConnection> news) {
                if (ctx.channel().isActive()) {
                    ctx.executor().execute(() -> {
                        if (connection != null && !connection.isClosed()) {
                            news.accept(connection);
                        }
                    });
                }
            }
        };
        manager.addActivityListener(activityListener);
        InboundBacklog.closeUnless(connection::isLoggedIn, ctx);
        ctx.fireChannelActive();
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object message) {
        try {
            switch (message) {
                case AmqpFrameDecoder.ProtocolHeader header ->
                        connection.onProtocolHeader(header.bytes());
                case AmqpFrameDecoder.Frame frame -> {
                    int bytes = frame.body().readableBytes();
                    try {
                        onFrame(ctx, frame);
                        if (!loggedIn && connection.isOpened()) {
                            loggedIn = true;
                            decoder.backlog().loggedIn(ctx.channel());
                        }
                    } finally {
                        frame.body().release();
                        decoder.backlog().handled(ctx.channel(), bytes);
                    }
                }
                default -> ctx.fireChannelRead(message);
            }
        } catch (AmqpDecodeException e) {
            connection.closeWithError(AmqpError.of(AmqpError.DECODE_ERROR, e.getMessage()));
        }
    }

    private void onFrame(ChannelHandlerContext ctx, AmqpFrameDecoder.Frame frame) {
        ByteBuf body = frame.body();
        if (frame.type() == AmqpFraming.TYPE_SASL) {
            // The connection flips the decoder back to header mode itself, before it writes the
            // outcome; doing it here, afterwards, is a race the client wins about one time in fifty.
            connection.onSaslPerformative(SaslPerformative.read(body));
            return;
        }
        if (frame.type() != AmqpFraming.TYPE_AMQP) {
            connection.closeWithError(AmqpError.of(AmqpError.NOT_IMPLEMENTED,
                    "frame type " + frame.type() + " is not one this broker speaks"));
            return;
        }
        if (!body.isReadable()) {
            // A heartbeat. Nothing to do: the read itself is the point.
            return;
        }
        Performative performative = PerformativeCodec.read(body);
        connection.onPerformative(frame.channel(), performative, body);
        startHeartbeatIfAsked(ctx);
    }

    /**
     * Starts sending empty frames, if the peer asked for them in its {@code open}.
     *
     * <p>Only once the peer has said it wants them, and only at half its stated timeout: a broker
     * that heartbeats on its own schedule is sending traffic nobody asked for, and one that
     * heartbeats exactly at the timeout drops healthy connections on any network with jitter.
     */
    private void startHeartbeatIfAsked(ChannelHandlerContext ctx) {
        if (heartbeat != null) {
            return;
        }
        long period = connection.heartbeatPeriodMillis();
        if (period <= 0) {
            return;
        }
        heartbeat = ctx.executor().scheduleAtFixedRate(
                () -> connection.sendHeartbeat(), period, period, TimeUnit.MILLISECONDS);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) throws Exception {
        if (event == UsersReloaded.EVENT && connection != null) {
            connection.onUsersReloaded();
        }
        super.userEventTriggered(ctx, event);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        cleanUp();
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        Throwable root = unwrap(cause);
        if (root instanceof AmqpDecodeException && connection != null && !connection.isClosed()) {
            connection.closeWithError(AmqpError.of(AmqpError.DECODE_ERROR, root.getMessage()));
            return;
        }
        if (connection == null) {
            // Before channelActive, which should not happen: logged loudly rather than closed
            // quietly, because a client would otherwise see nothing but a dropped socket.
            LOG.log(Level.WARNING, "an AMQP channel failed before its connection existed", root);
            ctx.close();
            return;
        }
        LOG.log(Level.FINE, "AMQP connection failed", root);
        if (!connection.isClosed()) {
            connection.closeWithError(AmqpError.of(AmqpError.INTERNAL_ERROR,
                    String.valueOf(root.getMessage())));
        }
        ctx.close();
    }

    /**
     * Digs the real cause out of a Netty wrapper.
     *
     * <p>A decoder's exception arrives wrapped in a {@link DecoderException}, so matching on the
     * type without unwrapping first matches nothing and reports every protocol error as an internal
     * one.
     */
    private static Throwable unwrap(Throwable cause) {
        Throwable current = cause;
        while (current instanceof DecoderException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private void cleanUp() {
        if (activityListener != null) {
            manager.removeActivityListener(activityListener);
            activityListener = null;
        }
        if (heartbeat != null) {
            heartbeat.cancel(false);
            heartbeat = null;
        }
        if (connection != null) {
            // Hands back whatever this connection had in flight, rather than leaving it invisible
            // until the visibility timeouts lapse.
            connection.onDisconnect();
        }
    }

    /** Writes through the channel, and switches the decoder's mode. */
    private record NettyOutput(ChannelHandlerContext ctx, AmqpFrameDecoder decoder)
            implements AmqpConnection.Output {

        @Override
        public ByteBufAllocator alloc() {
            return ctx.alloc();
        }

        @Override
        public void write(ByteBuf frame) {
            ctx.write(frame, ctx.voidPromise());
        }

        @Override
        public void flush() {
            ctx.flush();
        }

        @Override
        public void closeWhenFlushed() {
            ctx.flush();
            ctx.close();
        }

        @Override
        public void closeOncePeerHasClosed() {
            ctx.flush();
            // The peer hanging up closes the channel by itself, and its close frame brings the
            // connection back to closeWhenFlushed. This is for the peer that does neither.
            ScheduledFuture<?> giveUp = ctx.executor().schedule(
                    () -> { ctx.close(); }, CLOSE_LINGER_MILLIS, TimeUnit.MILLISECONDS);
            ctx.channel().closeFuture().addListener(closed -> giveUp.cancel(false));
        }

        @Override
        public void expectProtocolHeader() {
            decoder.expectProtocolHeader();
        }
    }
}
