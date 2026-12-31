package com.relaymq.server;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.ClosedByInterruptException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * The threads one HTTP port is served on, which callers who never finish cannot use up.
 *
 * <p>The JDK's server hands a connection to its executor when the first byte of a request arrives, and
 * reads the rest on that thread, waiting for as long as it takes; a TLS handshake is waited for in the
 * same way. On a pool of four, four connections that each sent half a request were the end of the port:
 * the console did not load and {@code /healthz} did not answer, for as long as somebody who had proved
 * nothing cared to keep them open.
 *
 * <h2>Two limits instead of one</h2>
 *
 * <p>How many requests are being <em>answered</em> is the small number it was, because that is what
 * costs the broker something. Any number up to {@link #threads} may be <em>on the wire</em>, arriving
 * or being sent back, which costs a thread that is waiting. When those are all taken as well, whoever
 * has kept the broker waiting longest is cut off to make room.
 *
 * <p>So nobody is cut off for being slow while there is room, and there is no limit on how long a
 * request may take. An answer goes out in pieces and each piece that is taken starts the wait again, so
 * a client that is slowly reading one is behind everybody who is doing nothing. The JDK has a limit of
 * its own, {@code sun.net.httpserver.maxReqTime}, and it is not used: it is one number for the whole
 * JVM, read when the first server is created, so an application that embeds this broker and has a server
 * already would not have it, and one that creates its server afterwards would, unasked.
 *
 * <h2>Cutting off is an interrupt, and never reaches a file</h2>
 *
 * <p>The socket cannot be got at from here until its headers have been read, which is what is being
 * waited for. Interrupting the thread closes the channel it is waiting on, and that is also why nothing
 * else in this broker interrupts a thread: the next channel along might be the log's. Here it can only
 * be the socket. A handler says when its request has arrived ({@link #answering}) and when what is left
 * is to send the answer ({@link #sending}); a thread is interrupted only outside those two, under the
 * lock they take, and one that was interrupted first is refused by {@code answering}.
 */
public final class HttpWorkers implements Executor, AutoCloseable {

    private static final Logger LOG = Logger.getLogger(HttpWorkers.class.getName());

    /**
     * The backlog to create a server with: connections the system holds that have not been accepted yet.
     *
     * <p>The JDK asks for 50 unless told, and its server accepts one each time round its loop, so a burst
     * of callers had the ones after it refused. This is as much as Windows gives without being asked in
     * another way.
     */
    public static final int BACKLOG = 200;

    /** Requests on the wire for each one that may be answered at once. */
    private static final int ON_THE_WIRE = 8;

    /** Requests that may wait for a thread. A connection past this is closed by the JDK's server. */
    private static final int MOST_WAITING = 256;

    /**
     * How long anybody is given before they can be cut off, so that a crowd of callers who are all
     * about to finish is made to wait its turn rather than thinned out.
     */
    private static final Duration GRACE = Duration.ofMillis(250);

    /** How much of an answer is sent before it counts as having moved. */
    private static final int PIECE = 8 * 1024;

    private static final ThreadLocal<Call> CURRENT = new ThreadLocal<>();

    private final String name;
    private final int threads;
    private final long graceNanos;
    private final ExecutorService pool;
    private final Semaphore turns;

    // Everything below, and every Call, is guarded by this. Held for a few steps at a time and never
    // across anything that waits, because the server's one accepting thread takes it in execute.
    private final Object lock = new Object();
    private final List<Call> running = new ArrayList<>();
    private final Deque<Runnable> waiting = new ArrayDeque<>();
    private int busy;
    private int leaving;
    private boolean lookingAgain;

    /** One request, or one connection that has yet to become one. */
    private final class Call {
        private final Thread thread = Thread.currentThread();
        /** Whether what this thread is waiting for is the other end, and since when. */
        private boolean onTheWire = true;
        private long since = System.nanoTime();
        private boolean cutOff;
        /** Touched by its own thread alone. */
        private boolean hasTurn;

        private HttpWorkers workers() {
            return HttpWorkers.this;
        }
    }

    /**
     * @param name      what to call the threads
     * @param answering how many requests may be answered at once
     */
    public HttpWorkers(String name, int answering) {
        this(name, answering, answering * ON_THE_WIRE, GRACE);
    }

    HttpWorkers(String name, int answering, int threads, Duration grace) {
        this.name = name;
        this.threads = threads;
        this.graceNanos = grace.toNanos();
        this.turns = new Semaphore(answering, true);
        // Without a limit of its own, because execute has one. Daemons, so that a broker that has
        // otherwise finished is not held open by a port nobody is asking anything of.
        this.pool = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public void execute(Runnable request) {
        synchronized (lock) {
            if (busy < threads) {
                busy++;
                start(request);
                return;
            }
            if (waiting.size() >= MOST_WAITING) {
                throw new RejectedExecutionException(name + " has " + MOST_WAITING + " requests waiting");
            }
            waiting.add(request);
            makeRoom();
        }
    }

    /** Runs a request that has been counted in {@link #busy}, or counts it out again. */
    private void start(Runnable request) {
        try {
            pool.execute(() -> run(request));
        } catch (RuntimeException | Error e) {
            busy--;
            throw e;
        }
    }

    private void run(Runnable request) {
        Call call = new Call();
        synchronized (lock) {
            running.add(call);
            makeRoom();
        }
        CURRENT.set(call);
        try {
            request.run();
        } finally {
            CURRENT.remove();
            endTurn(call);
            finished(call);
        }
    }

    private void finished(Call call) {
        synchronized (lock) {
            running.remove(call);
            if (call.cutOff) {
                leaving--;
                // Meant for this request, and it is over. Nobody can interrupt this thread now, since
                // it is no longer among those running.
                Thread.interrupted();
            }
            Runnable next = waiting.poll();
            if (next == null) {
                busy--;
                return;
            }
            try {
                start(next);
            } catch (RejectedExecutionException e) {
                // Closing, and the connection this was for has been closed already.
                waiting.clear();
            }
        }
    }

    /**
     * Cuts off one caller for each request that has no thread, longest silent first.
     *
     * <p>Called whenever the answer may have changed: a request had to wait, or somebody has begun to
     * be waited for. When the longest has not been given its {@link #GRACE} yet this looks again once
     * it has, so a waiting request never depends on another one arriving. If nobody is on the wire then
     * every thread is the broker's own to finish with, and the next to finish takes the request.
     */
    private void makeRoom() {
        while (leaving < waiting.size()) {
            long now = System.nanoTime();
            Call longest = null;
            for (Call call : running) {
                if (call.onTheWire && !call.cutOff
                        && (longest == null || now - call.since > now - longest.since)) {
                    longest = call;
                }
            }
            if (longest == null) {
                return;
            }
            long left = graceNanos - (now - longest.since);
            if (left > 0) {
                lookAgainIn(left);
                return;
            }
            longest.cutOff = true;
            leaving++;
            longest.thread.interrupt();
        }
    }

    private void lookAgainIn(long nanos) {
        if (lookingAgain) {
            return;
        }
        lookingAgain = true;
        // On the JDK's own timer thread, which this holds for as long as makeRoom takes.
        CompletableFuture.delayedExecutor(nanos, TimeUnit.NANOSECONDS, Runnable::run).execute(() -> {
            synchronized (lock) {
                lookingAgain = false;
                makeRoom();
            }
        });
    }

    /**
     * Says that the request on this thread has arrived, and waits for its turn to be answered.
     *
     * <p>From here until {@link #sending} the thread is not interrupted. Anything that may reach a file
     * belongs between the two.
     *
     * @throws ClosedByInterruptException if it was cut off first, in which case there is nobody to answer
     */
    public static void answering() throws ClosedByInterruptException {
        Call call = CURRENT.get();
        if (call != null) {
            call.workers().answering(call);
        }
    }

    private void answering(Call call) throws ClosedByInterruptException {
        synchronized (lock) {
            if (call.cutOff) {
                throw new ClosedByInterruptException();
            }
            call.onTheWire = false;
        }
        if (!call.hasTurn) {
            turns.acquireUninterruptibly();
            call.hasTurn = true;
        }
    }

    /** Says that the answer is ready and what is left is for the caller to take it, or some more of it. */
    public static void sending() {
        Call call = CURRENT.get();
        if (call != null) {
            call.workers().sending(call);
        }
    }

    private void sending(Call call) {
        endTurn(call);
        synchronized (lock) {
            call.onTheWire = true;
            call.since = System.nanoTime();
            makeRoom();
        }
    }

    private void endTurn(Call call) {
        if (call.hasTurn) {
            call.hasTurn = false;
            turns.release();
        }
    }

    /** Sends the body of an answer, a piece at a time so that a caller who is taking it is seen to. */
    public static void send(OutputStream out, byte[] body) throws IOException {
        for (int sent = 0; sent < body.length; sent += PIECE) {
            sending();
            out.write(body, sent, Math.min(PIECE, body.length - sent));
        }
    }

    /** Whether the request on this thread failed because its caller was cut off. */
    public static boolean wasCutOff() {
        Call call = CURRENT.get();
        return call != null && call.workers().isCutOff(call);
    }

    private boolean isCutOff(Call call) {
        synchronized (lock) {
            return call.cutOff;
        }
    }

    /** Stops, giving what is running two seconds. For after the server has closed its connections. */
    @Override
    public void close() {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(2, TimeUnit.SECONDS)) {
                // Not interrupted, for the reason above: what is still going has a file under it.
                LOG.warning(name + " threads did not stop within two seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
