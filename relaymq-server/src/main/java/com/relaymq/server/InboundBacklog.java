package com.relaymq.server;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What one connection has sent and this broker has not got round to, and when to stop reading more.
 *
 * <p>Frames are cut up on an I/O thread and acted on by another, which may be busy: checking a
 * password takes a tenth of a second on purpose, and a connection shares its thread with others that
 * are logging in. What arrives meanwhile waits in memory, and nothing else limits how much. So
 * reading stops when too much is waiting and starts again when half of that has been dealt with, and
 * the client's own socket holds the rest.
 *
 * <p>Very little may wait before the login, because that much is given to anybody who can open a
 * socket. Afterwards it is enough that a client writing ahead of its answers is never held up by it.
 *
 * <p>Reading is switched on and off on the event loop only. The count is shared.
 */
public final class InboundBacklog {

    static final int MOST_BEFORE_LOGIN = 64 * 1024;
    static final int MOST_AFTER_LOGIN = 4 * 1024 * 1024;

    /** What a frame costs besides its bytes. A flood of empty ones is a flood too. */
    private static final int COST_OF_A_FRAME = 64;

    /**
     * How long a client may be connected without having asked to log in.
     *
     * <p>Longer than anything that means to needs. A connection that says nothing costs a socket and
     * what little it has sent, for as long as it likes, and is counted against no limit.
     */
    public static final long LOGIN_DEADLINE_SECONDS = 30;

    private final AtomicLong waiting = new AtomicLong();
    private final boolean mindsWritability;
    private volatile int most = MOST_BEFORE_LOGIN;
    private volatile boolean full;

    /**
     * @param mindsWritability whether reading also stops while the client is not reading its answers
     */
    public InboundBacklog(boolean mindsWritability) {
        this.mindsWritability = mindsWritability;
    }

    /** A frame has been cut and handed on. On the event loop. */
    public void arrived(ChannelHandlerContext ctx, int bytes) {
        if (waiting.addAndGet((long) bytes + COST_OF_A_FRAME) >= most && !full) {
            update(ctx.channel());
        }
    }

    /** That frame has been acted on. On any thread. */
    public void handled(Channel channel, int bytes) {
        long left = waiting.addAndGet(-((long) bytes + COST_OF_A_FRAME));
        if (full && left < most / 2) {
            channel.eventLoop().execute(() -> update(channel));
        }
    }

    /** The client has logged in, and may have more waiting. On any thread. */
    public void loggedIn(Channel channel) {
        most = MOST_AFTER_LOGIN;
        channel.eventLoop().execute(() -> update(channel));
    }

    /** Decides whether to read. On the event loop. */
    public void update(Channel channel) {
        if (waiting.get() >= most) {
            full = true;
        }
        // Looked at again after saying so, and not in one go: the last frame may have been dealt
        // with in between, by a thread that did not yet see that anybody was waiting to be told.
        if (full && waiting.get() < most / 2) {
            full = false;
        }
        channel.config().setAutoRead(!full && (!mindsWritability || channel.isWritable()));
    }

    /** Closes a connection unless {@code askedToLogIn} by the deadline. On the event loop. */
    public static void closeUnless(java.util.function.BooleanSupplier askedToLogIn,
                                   ChannelHandlerContext ctx) {
        var deadline = ctx.executor().schedule(() -> {
            if (!askedToLogIn.getAsBoolean()) {
                ctx.close();
            }
        }, LOGIN_DEADLINE_SECONDS, TimeUnit.SECONDS);
        ctx.channel().closeFuture().addListener(closed -> deadline.cancel(false));
    }
}
