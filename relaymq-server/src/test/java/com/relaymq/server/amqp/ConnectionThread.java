package com.relaymq.server.amqp;

import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stands in for the one thread an {@link AmqpConnection} runs on.
 *
 * <p>In the broker that thread is the channel's own, and everything a write owes its client happens
 * there once the disk has the record. The frame-level tests drive a connection from the test thread
 * instead, so they need somewhere for those continuations to go and a way to decide when they have
 * all arrived -- otherwise every assertion about a disposition is a race against an {@code fsync}.
 *
 * <p>{@link #settle} is that decision, and it is exact rather than a sleep: the connection counts
 * the writes it has registered and not yet answered, so "nothing is outstanding" is a question with
 * a real answer. Tests call it at the few points they funnel frames through, which is why the tests
 * themselves barely changed when the writes stopped blocking.
 */
final class ConnectionThread implements Executor {

    /** Long enough for a real {@code fsync} on a slow disk; short enough to fail a test, not hang it. */
    private static final long PATIENCE_MILLIS = 10_000;

    /** How long a straggling apply is given to be handed over before teardown gives up on it. */
    private static final long GRACE_MILLIS = 250;

    private final LinkedBlockingQueue<Runnable> pending = new LinkedBlockingQueue<>();

    @Override
    public void execute(Runnable task) {
        pending.add(task);
    }

    /**
     * Runs continuations until the connection owes its client nothing.
     *
     * <p>Each write costs two tasks here -- the in-memory apply, and then the frames that answer it
     * -- and the second is queued by the first, so draining is a loop rather than a pass.
     */
    void settle(AmqpConnection connection) {
        long deadline = System.currentTimeMillis() + PATIENCE_MILLIS;
        while (connection.writesInFlight() > 0) {
            long left = deadline - System.currentTimeMillis();
            assertTrue(left > 0, "the broker still owes " + connection.writesInFlight()
                    + " write(s) an answer and nothing more arrived to run");
            Runnable task;
            try {
                task = pending.poll(left, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while settling", e);
            }
            assertNotNull(task, "no continuation arrived for a write that was registered");
            task.run();
        }
        runWhateverIsQueued();
    }

    /** Waits for one task and runs it, for a test that has something to do between two. */
    void runNext() {
        Runnable task;
        try {
            task = pending.poll(PATIENCE_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for a task", e);
        }
        assertNotNull(task, "nothing arrived to run");
        task.run();
    }

    /**
     * Runs what is outstanding without asserting anything, for a test tearing itself down.
     *
     * <p>Needed because an apply left sitting in this queue is a record the queue manager counts as
     * written and not yet applied, and {@code close} waits for exactly that -- for ever, and with
     * interrupts deliberately swallowed. A test that ended without draining would hang in its own
     * {@code @AfterEach} rather than failing, which is the least useful way for a test to go wrong.
     *
     * <p>Which is also why this does not stop the moment the connection owes nothing. A test that
     * failed early can leave an apply that has not been handed over yet -- the log's commit thread
     * schedules it, and that thread is not this one -- so stopping on the count alone would leave
     * the queue empty-looking and the manager waiting. It waits a short grace period for stragglers
     * instead, and a failing assertion then reaches the report as a failing assertion.
     */
    void drainQuietly(AmqpConnection connection) {
        long deadline = System.currentTimeMillis() + PATIENCE_MILLIS;
        int quietPolls = 0;
        while (System.currentTimeMillis() < deadline) {
            boolean owing = connection != null && connection.writesInFlight() > 0;
            Runnable task;
            try {
                task = pending.poll(GRACE_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (task != null) {
                task.run();
                quietPolls = 0;
                continue;
            }
            if (owing) {
                continue;
            }
            if (++quietPolls == 2) {
                return;
            }
        }
        runWhateverIsQueued();
    }

    /** Anything a continuation queued behind itself. */
    private void runWhateverIsQueued() {
        Runnable task;
        while ((task = pending.poll()) != null) {
            task.run();
        }
    }
}
