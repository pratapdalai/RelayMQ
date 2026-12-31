package com.relaymq.client.internal;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundBuffer;

import java.time.Duration;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Notices that the other end of a connection has gone without the connection having closed.
 *
 * <p>A machine that loses its power, or the network to it, says nothing, and nor does the operating
 * system at this end for a quarter of an hour or more. All there is to see is silence, and silence is
 * also what a broker with nothing to say sounds like. So it is asked something that any broker answers
 * at once, whatever else it is holding open for this client, and only one that does not answer that
 * either is taken to have gone.
 *
 * <p>Any byte that arrives is a sign of life, and so is any the other end has made room for: a large
 * message on its way over a slow line is a reason for the answers to be late.
 *
 * <h2>Counted and not timed</h2>
 *
 * <p>The request timeout is divided into {@value #PARTS} and what is counted is the parts in which
 * nothing was heard. Were it the time since something was, a process that had been stopped for a minute
 * would find a minute gone by, and give up the connection with the answer lying unread in its socket.
 * Counted, that minute is one part, and the socket is read before the next.
 */
public final class SilenceWatch extends ChannelInboundHandlerAdapter {

    private static final int PARTS = 8;

    /** Parts of silence after which it is asked. */
    private static final int ASK_AFTER = 2;

    /**
     * Parts of silence after which it has gone. Fewer than there are, so that by the time a caller is
     * told that a request has timed out the next one goes somewhere else.
     */
    private static final int GONE_AFTER = 6;

    /** However impatient the caller, less than this says more about this machine than about the other. */
    private static final Duration LEAST_PART = Duration.ofMillis(100);

    private final long partMillis;
    private final Function<Channel, ? extends Future<?>> ask;
    private final Runnable gone;

    private ScheduledFuture<?> next;
    private Future<?> asked;
    private int silent;

    /** The message being written, by identity, and how much of it has been. */
    private int writing;
    private long written;

    /**
     * @param requestTimeout how long this client waits for one answer
     * @param ask            sends something that is answered at once, and returns the answer to come
     * @param gone           called once, on the event loop, when there has been none
     */
    public SilenceWatch(Duration requestTimeout, Function<Channel, ? extends Future<?>> ask,
                        Runnable gone) {
        this.partMillis = Math.max(LEAST_PART.toMillis(), requestTimeout.toMillis() / PARTS);
        this.ask = ask;
        this.gone = gone;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        if (ctx.channel().isActive()) {
            listen(ctx);
        }
    }

    /** Also what happens when the connection closes. */
    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        if (next != null) {
            next.cancel(false);
        }
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object message) {
        silent = 0;
        ctx.fireChannelRead(message);
    }

    private void listen(ChannelHandlerContext ctx) {
        next = ctx.executor().schedule(() -> endOfPart(ctx), partMillis, TimeUnit.MILLISECONDS);
    }

    private void endOfPart(ChannelHandlerContext ctx) {
        silent = hasWritten(ctx.channel()) ? 0 : silent + 1;
        if (silent >= GONE_AFTER) {
            gone.run();
            return;
        }
        if (silent >= ASK_AFTER && (asked == null || asked.isDone())) {
            asked = ask.apply(ctx.channel());
        }
        listen(ctx);
    }

    /**
     * Whether the system has taken any of what is waiting to be written since this was last asked.
     *
     * <p>It takes a certain amount for a machine that has gone, too, and then no more.
     */
    private boolean hasWritten(Channel channel) {
        ChannelOutboundBuffer waiting = channel.unsafe().outboundBuffer();
        Object first = waiting == null ? null : waiting.current();
        int current = System.identityHashCode(first);
        long progress = first == null ? 0 : waiting.currentProgress();
        boolean moved = current != writing || progress != written;
        writing = current;
        written = progress;
        return moved;
    }
}
