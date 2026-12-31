package com.relaymq.client.internal;

import com.relaymq.client.ConnectionException;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Response;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;

import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Matches answers to the requests waiting for them.
 *
 * <p>Also the one place that notices a connection has ended, which is why it both fails everything
 * outstanding and tells the client, so reconnection can start.
 */
public final class ClientChannelHandler extends SimpleChannelInboundHandler<FrameCodec.ResponseEnvelope> {

    private static final Logger LOG = Logger.getLogger(ClientChannelHandler.class.getName());

    /**
     * What the broker answers with when it could not read which request it is answering, or is
     * answering none. No request is ever sent under it.
     */
    private static final int NO_REQUEST = 0;

    private final PendingRequests pending;
    private final String broker;
    private final Consumer<Throwable> onDisconnect;

    /** @param broker what to call the other end when saying that it has gone */
    public ClientChannelHandler(PendingRequests pending, String broker,
                                Consumer<Throwable> onDisconnect) {
        this.pending = pending;
        this.broker = broker;
        this.onDisconnect = onDisconnect;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FrameCodec.ResponseEnvelope envelope) {
        if (pending.complete(envelope.correlationId(), envelope.response())) {
            return;
        }

        // About the connection rather than any one request -- a frame the broker could not read, a
        // user who may no longer be signed in -- so every caller needs to hear about it.
        if (envelope.correlationId() == NO_REQUEST
                && envelope.response() instanceof Response.Error error) {
            ConnectionException failure = new ConnectionException(
                    "broker reported a connection-level error: " + error.errorCode()
                            + ": " + error.message());
            pending.failAll(failure);
            ctx.close();
            return;
        }

        // An answer to a request whose caller gave up. Dropping it is correct, and a refusal no less
        // than any other: it is about that request alone, and the connection has other callers' on
        // it, and their transactions and leases. Logging it is how a persistently slow broker becomes
        // visible rather than merely slow.
        LOG.fine(() -> "discarding a late answer to request " + envelope.correlationId()
                + (envelope.response() instanceof Response.Error error
                        ? ": " + error.errorCode() + ": " + error.message() : ""));
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        ConnectionException failure = new ConnectionException("the connection to " + broker + " closed");
        pending.failAll(failure);
        onDisconnect.accept(failure);
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        LOG.log(Level.FINE, "connection failed", cause);
        pending.failAll(new ConnectionException("the connection to " + broker + " failed", cause));
        ctx.close();
    }
}
