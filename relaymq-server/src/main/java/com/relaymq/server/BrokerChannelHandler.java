package com.relaymq.server;

import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.ProtocolException;
import com.relaymq.protocol.Response;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.TooLongFrameException;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Serves one connection.
 *
 * <p>One instance per channel, because it owns that connection's {@link Session}. Commands on a
 * channel are <em>started</em> one at a time on a single executor thread, and in the order the
 * client sent them. They do not all finish there: a parked {@code Get} and the three writes that
 * cost a force are answered later, from whichever broker thread took the work up. {@link Session} is
 * locked for that reason, and the ordering a client is entitled to is kept by each of those paths
 * doing its session bookkeeping here, before it waits -- see {@link CommandHandler#acknowledgeAsync}.
 *
 * <p>This handler runs on a broker executor rather than on an event loop; see {@link RelayMqServer}.
 * What it calls may block on disk, which is why it is not on an event loop.
 */
public final class BrokerChannelHandler extends SimpleChannelInboundHandler<FrameCodec.CommandEnvelope> {

    private static final Logger LOG = Logger.getLogger(BrokerChannelHandler.class.getName());

    /**
     * Correlation id used when replying to a frame that could not be parsed, since its real one
     * could not be read.
     */
    private static final int UNKNOWN_CORRELATION_ID = 0;

    private final CommandDispatcher dispatcher;
    private final Session session;

    public BrokerChannelHandler(CommandDispatcher dispatcher, boolean encrypted,
                                String remoteAddress) {
        this.dispatcher = dispatcher;
        // Encryption is read off the pipeline, never from anything the client sends: a client that
        // could assert it was encrypted could ask the broker to accept its password in the clear.
        this.session = new Session(encrypted, remoteAddress);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FrameCodec.CommandEnvelope envelope) {
        // Most commands are answered before this returns. A waiting Get is not, so the answer is
        // written from whichever thread completes it; Netty moves that onto the event loop itself.
        dispatcher.dispatch(session, envelope.command())
                .whenComplete((response, failure) -> {
                    Response toSend = failure == null
                            ? response
                            : new Response.Error(ErrorCode.INTERNAL_ERROR, String.valueOf(failure));
                    if (ctx.channel().isActive()) {
                        ctx.writeAndFlush(
                                new FrameCodec.ResponseEnvelope(envelope.correlationId(), toSend))
                                .addListener(written -> closeIfRefused(ctx, toSend));
                    }
                });
    }

    /**
     * Drops the connection after a refused handshake, once the refusal has been written.
     *
     * <p>The client is told why first — a dropped connection is indistinguishable from a network
     * fault, and a client that cannot tell the two apart will retry forever. Then the connection
     * goes, which is what makes guessing passwords expensive: each attempt costs a TCP connection
     * and, where TLS is configured, a handshake.
     */
    private static void closeIfRefused(ChannelHandlerContext ctx, Response response) {
        if (response instanceof Response.Error error
                && (error.errorCode() == ErrorCode.AUTHENTICATION_FAILED
                        || error.errorCode() == ErrorCode.TLS_REQUIRED
                        || error.errorCode() == ErrorCode.TOO_MANY_CONNECTIONS)) {
            ctx.close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        dispatcher.onDisconnect(session);
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // A client that sent something unparseable is told so and then disconnected. It cannot be
        // kept on the connection: framing is lost, so nothing after this point can be trusted to be
        // a frame boundary.
        Throwable root = unwrap(cause);

        ErrorCode code;
        String message;
        if (root instanceof ProtocolException protocolFailure) {
            code = protocolFailure.code();
            message = protocolFailure.getMessage();
        } else if (root instanceof TooLongFrameException) {
            code = ErrorCode.PROTOCOL_ERROR;
            message = "frame exceeds this server's limit: " + root.getMessage();
        } else {
            code = ErrorCode.INTERNAL_ERROR;
            message = "connection failed: " + cause;
            LOG.log(Level.WARNING, "unexpected failure on session " + session.sessionId(), cause);
        }

        if (ctx.channel().isActive()) {
            ctx.writeAndFlush(new FrameCodec.ResponseEnvelope(UNKNOWN_CORRELATION_ID,
                            new Response.Error(code, message)))
                    .addListener(ChannelFutureListener.CLOSE);
        } else {
            ctx.close();
        }
    }

    /**
     * Finds the real cause behind Netty's wrapping.
     *
     * <p>A decoder that throws has its exception wrapped in a {@link DecoderException}, so testing
     * the thrown object directly would never match {@link ProtocolException} and every malformed
     * frame would be reported as an internal error instead of as the protocol error it is.
     */
    private static Throwable unwrap(Throwable cause) {
        Throwable current = cause;
        while (current instanceof DecoderException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
