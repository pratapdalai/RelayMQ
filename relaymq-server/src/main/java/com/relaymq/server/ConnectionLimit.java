package com.relaymq.server;

import java.util.concurrent.atomic.AtomicLong;

/**
 * How many clients may be connected at once, across both listeners.
 *
 * <p>A connection costs the broker a socket, a session and whatever its client holds through it,
 * and nothing about the protocol stops an application from opening one per request and forgetting
 * to close any of them. Without a ceiling the first sign of that is the operating system refusing
 * to give the broker another file descriptor -- at which point it cannot open a log segment either.
 *
 * <h2>What is counted</h2>
 *
 * <p>Connections that have said who they are: a native session that has answered {@code Connect},
 * an AMQP connection that has sent {@code open}. One count for both listeners, because the thing
 * being protected is the process and it does not care which port a socket arrived on. The
 * administration API is not counted -- it is another port and holds no connection open -- so the
 * console still works on a broker that is turning clients away.
 *
 * <p>A socket that has connected and said nothing is not counted, and this does not defend against
 * one: it is a limit on clients, not a defence against somebody opening sockets on purpose.
 *
 * <h2>Who is let in past it</h2>
 *
 * <p>An administrator and a replica. A limit that can lock out the person who would raise it, or
 * the replica that makes the broker's writes safe, is a limit nobody dares set low enough to be
 * useful. They are still counted, so the figure an operator sees is the truth; they are simply
 * never the one refused. Which callers those are is the caller's question, answered from the
 * access policy; this class is told.
 */
public final class ConnectionLimit {

    /** No ceiling, which is the default. */
    public static final int UNLIMITED = 0;

    private final int max;

    /** Guarded by this object's monitor: admitting is a comparison and an increment that must agree. */
    private int open;

    private final AtomicLong refused = new AtomicLong();

    public ConnectionLimit(int max) {
        if (max < 0) {
            throw new IllegalArgumentException("the connection limit must not be negative, got "
                    + max + "; " + UNLIMITED + " means no limit");
        }
        this.max = max;
    }

    public static ConnectionLimit unlimited() {
        return new ConnectionLimit(UNLIMITED);
    }

    /**
     * Counts a connection in, unless the broker is full and this one has no claim to be let in
     * regardless.
     *
     * @param privileged whether this caller is one the limit must never lock out
     * @return whether the connection was admitted; one that was must be {@link #release}d
     */
    public synchronized boolean admit(boolean privileged) {
        if (max != UNLIMITED && open >= max && !privileged) {
            refused.incrementAndGet();
            return false;
        }
        open++;
        return true;
    }

    /** Counts out a connection that {@link #admit} counted in. */
    public synchronized void release() {
        if (open == 0) {
            throw new IllegalStateException("no connection is open; one was released twice");
        }
        open--;
    }

    /** Connections currently counted, the privileged ones included. */
    public synchronized int open() {
        return open;
    }

    /** The ceiling, or {@link #UNLIMITED}. */
    public int max() {
        return max;
    }

    /** How many connections have been turned away since the broker started. */
    public long refused() {
        return refused.get();
    }

    /** The sentence a refused client is told, the same on both listeners. */
    public String refusal() {
        return "this broker already has " + max + " client connection(s) open, which is the most "
                + "it is configured to accept; close one, or try again when one has gone";
    }
}
