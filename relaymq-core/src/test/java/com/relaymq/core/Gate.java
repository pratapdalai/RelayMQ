package com.relaymq.core;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.Executor;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An executor that runs nothing until it is told to.
 *
 * <p>Stands in for the broker's thread pool so a test can stop time in the one place that matters
 * for a continuation: after the writing thread has gone and before the write has taken effect in
 * memory. Nothing else can observe that window from outside, because on a real pool it is
 * microseconds wide and closes on its own.
 *
 * <p>Shared by {@link PutContinuationTest}, {@link AckContinuationTest} and
 * {@link CommitContinuationTest}, which all need the same trick.
 */
final class Gate implements Executor {

    private static final long PATIENCE_MILLIS = 5_000;

    private final Deque<Runnable> pending = new ArrayDeque<>();

    @Override
    public synchronized void execute(Runnable command) {
        pending.add(command);
        notifyAll();
    }

    synchronized int queued() {
        return pending.size();
    }

    /** Waits for a task to arrive, then runs it. Fails the test rather than hanging for ever. */
    void runNext() throws InterruptedException {
        Runnable task;
        synchronized (this) {
            long deadline = System.currentTimeMillis() + PATIENCE_MILLIS;
            while (pending.isEmpty()) {
                long left = deadline - System.currentTimeMillis();
                assertTrue(left > 0, "no apply was ever handed to the executor");
                wait(left);
            }
            task = pending.poll();
        }
        task.run();
    }

    /**
     * Runs exactly {@code n} tasks, waiting for each.
     *
     * <p>Not "run what is queued": an apply is handed over only once the committer has forced its
     * record, so at any instant the queue holds the applies that are ready and not the ones still at
     * the disk. Draining what happens to be there leaves the rest written and unapplied, which is a
     * broker that cannot shut down.
     */
    void runExactly(int n) throws InterruptedException {
        for (int i = 0; i < n; i++) {
            runNext();
        }
    }

    /** Waits for {@code n} applies to be handed over, without running any of them. */
    synchronized void awaitQueued(int n) throws InterruptedException {
        long deadline = System.currentTimeMillis() + PATIENCE_MILLIS;
        while (pending.size() < n) {
            long left = deadline - System.currentTimeMillis();
            assertTrue(left > 0, "only " + pending.size() + " of " + n + " applies arrived");
            wait(left);
        }
    }
}
