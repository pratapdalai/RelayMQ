package com.relaymq.server;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.ProtocolException;
import com.relaymq.protocol.Response;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.DuplexChannel;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.concurrent.ScheduledFuture;

import java.util.concurrent.TimeUnit;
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
public final class BrokerChannelHandler
        extends SimpleChannelInboundHandler<CommandFrameDecoder.Inbound> {

    private static final Logger LOG = Logger.getLogger(BrokerChannelHandler.class.getName());

    /**
     * Correlation id of an error that answers no request in particular: the reply to a frame that
     * could not be parsed, whose real one could not be read, and what a client is told when its user
     * has been removed or changed.
     */
    private static final int UNKNOWN_CORRELATION_ID = 0;

    /** How long a client that has been refused gets to hang up before the broker does. */
    static final long LINGER_MILLIS = 5_000;

    private final CommandDispatcher dispatcher;
    private final Session session;

    /**
     * This broker has said the last thing it has to say on this connection, and is hanging up.
     *
     * <p>Hanging up does not reach what the client had already sent. Those frames have been read and
     * are queued for this thread, ahead of the close, and each one acted on is a request carried out
     * for a client that has been turned away. Two hundred handshakes in one write used to be two
     * hundred passwords tried, the right one among them accepted, on a connection that was closed
     * after the first.
     *
     * <p>Touched only on this connection's own thread. A {@code Connect} is answered on that thread
     * before {@link #channelRead0} returns, so this is set before the next frame is looked at.
     */
    private boolean hangingUp;

    private boolean sessionEnded;

    private final CommandFrameDecoder decoder;

    BrokerChannelHandler(CommandDispatcher dispatcher, CommandFrameDecoder decoder,
                         boolean encrypted, String remoteAddress) {
        this.dispatcher = dispatcher;
        this.decoder = decoder;
        // Encryption is read off the pipeline, never from anything the client sends: a client that
        // could assert it was encrypted could ask the broker to accept its password in the clear.
        this.session = new Session(encrypted, remoteAddress);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, CommandFrameDecoder.Inbound inbound) {
        try {
            if (!hangingUp) {
                act(ctx, inbound.envelope());
            }
        } finally {
            decoder.backlog().handled(ctx.channel(), inbound.bytes());
        }
    }

    private void act(ChannelHandlerContext ctx, FrameCodec.CommandEnvelope envelope) {
        boolean handshake = envelope.command() instanceof Command.Connect;
        // Most commands are answered before this returns. A waiting Get is not, so the answer is
        // written from whichever thread completes it; Netty moves that onto the event loop itself.
        dispatcher.dispatch(session, envelope.command())
                .whenComplete((response, failure) -> {
                    Response toSend = failure == null
                            ? response
                            : new Response.Error(ErrorCode.INTERNAL_ERROR, String.valueOf(failure));
                    // A refused handshake is the end of the connection, whatever it was refused
                    // for. The client is told why first -- a dropped connection is
                    // indistinguishable from a network fault, and a client that cannot tell the
                    // two apart will retry forever. Then the connection goes, which is what makes
                    // guessing passwords expensive: each attempt costs a TCP connection and, where
                    // TLS is configured, a handshake. A second Connect on a session that is open is
                    // refused too, and changes nothing.
                    boolean refused = handshake && toSend instanceof Response.Error
                            && !session.isConnected();
                    FrameCodec.ResponseEnvelope answer =
                            new FrameCodec.ResponseEnvelope(envelope.correlationId(), toSend);
                    if (handshake && toSend instanceof Response.Connected) {
                        decoder.backlog().loggedIn(ctx.channel());
                    }
                    if (refused) {
                        answerAndHangUp(ctx, answer);
                    } else if (ctx.channel().isActive()) {
                        ctx.writeAndFlush(answer);
                    }
                });
    }

    /**
     * Ends a connection whose client has been refused, without taking the refusal back.
     *
     * <p>Closing a socket that still has unread bytes in it, or that receives some afterwards, is a
     * reset, and a reset can throw away what the client had not yet read: here, the reason. A client
     * that sends more than its {@code Connect} before hearing back -- which one that speaks a single
     * version is free to do -- would be told of a network fault, and try again for ever. So only this
     * end's half is closed. The client reads its answer and then the end of the stream, whatever it
     * goes on sending is read and thrown away, and the rest closes when it hangs up, or shortly.
     *
     * <p>Shortly is counted from here and not from when the answer has gone, because the answer to a
     * client that reads nothing may never go.
     *
     * <p>What the session held is given back now. Only the socket is being kept, for the client's
     * sake; a message that arrived for a {@code Get} it left waiting would be handed to a client that
     * can no longer be answered, and be invisible to every other until the socket went.
     */
    private void answerAndHangUp(ChannelHandlerContext ctx, FrameCodec.ResponseEnvelope last) {
        hangingUp = true;
        decoder.discardTheRest();
        endSession();
        if (!ctx.channel().isActive()) {
            ctx.close();
            return;
        }
        ScheduledFuture<?> giveUp = ctx.executor().schedule(
                () -> { ctx.close(); }, LINGER_MILLIS, TimeUnit.MILLISECONDS);
        ctx.channel().closeFuture().addListener(closed -> giveUp.cancel(false));
        ctx.writeAndFlush(last).addListener(sent -> closeOurHalf(ctx));
    }

    private static void closeOurHalf(ChannelHandlerContext ctx) {
        if (!(ctx.channel() instanceof DuplexChannel channel)) {
            ctx.close();
            return;
        }
        SslHandler tls = channel.pipeline().get(SslHandler.class);
        if (tls == null) {
            channel.shutdownOutput();
        } else {
            tls.closeOutbound().addListener(told -> channel.shutdownOutput());
        }
    }

    /** Closes the connection if its user is no longer who it was when the connection was made. */
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) throws Exception {
        if (event == UsersReloaded.EVENT && !hangingUp && session.isConnected()
                && !dispatcher.isCurrent(session)) {
            answerAndHangUp(ctx, new FrameCodec.ResponseEnvelope(UNKNOWN_CORRELATION_ID,
                    new Response.Error(ErrorCode.AUTHENTICATION_FAILED, UsersReloaded.REASON)));
        }
        super.userEventTriggered(ctx, event);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        endSession();
        ctx.fireChannelInactive();
    }

    private void endSession() {
        if (!sessionEnded) {
            sessionEnded = true;
            dispatcher.onDisconnect(session);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // A client that sent something unparseable is told so and then disconnected. It cannot be
        // kept on the connection: framing is lost, so nothing after this point can be trusted to be
        // a frame boundary.
        if (hangingUp) {
            return;
        }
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

        answerAndHangUp(ctx, new FrameCodec.ResponseEnvelope(UNKNOWN_CORRELATION_ID,
                new Response.Error(code, message)));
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
