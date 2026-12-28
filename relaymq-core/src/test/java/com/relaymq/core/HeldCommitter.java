package com.relaymq.core;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Holds the log's committer still, so that everything written meanwhile is provably waiting together.
 *
 * <p>Group commit is one force covering every record written while the previous force was running,
 * and the tests of it used to assert the consequence -- fewer forces than writes -- by writing a few
 * hundred records from one thread and counting. That is a statement about the machine as much as
 * the broker. Where a force takes a millisecond a loop gets dozens of writes in behind each one and
 * the count is far below the total; where a force returns in less time than one pass of the loop,
 * every write finds the committer idle, gets a force to itself, and the count equals the total with
 * nothing wrong at all. The first Linux machine this suite ran on did exactly that, one run in
 * eight, and a test that fails for the disk's reasons teaches people to run it again.
 *
 * <p>So the wait is arranged instead of hoped for. The committer hands each apply to an executor
 * from its own thread, straight after the force that made the record durable. This executor passes
 * the task on and then does not return from the first such call until {@link #release}. The
 * committer is therefore parked between two forces, by its own callback, for as long as the test
 * likes; whatever the test writes in that time is written, registered and waiting; and when it is
 * let go its next pass forces once, through the last of them. Two forces, on any disk: one for the
 * write that went alone and one for all the writes that waited.
 *
 * <p>Wrap the executor the test would have used, submit one write, {@link #awaitHeld}, submit the
 * rest, {@link #release}.
 */
final class HeldCommitter implements Executor {

    private static final long PATIENCE_MILLIS = 5_000;

    /**
     * The longest the committer is kept, released or not.
     *
     * <p>A test that fails between holding and releasing leaves through its try-with-resources,
     * which closes the manager, which waits for the committer. Held for ever, that is a hung suite
     * where a failed test should be -- the trap {@link Gate} has, and this need not share.
     */
    private static final long LONGEST_HOLD_MILLIS = 20_000;

    private final Executor delegate;
    private final Thread submitter = Thread.currentThread();
    private final AtomicBoolean holding = new AtomicBoolean();
    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    /** @param delegate where the applies really go; created on the thread that will submit */
    HeldCommitter(Executor delegate) {
        this.delegate = delegate;
    }

    @Override
    public void execute(Runnable task) {
        delegate.execute(task);
        // Never the submitting thread. A write whose record is already durable when it asks is
        // answered on the caller's own thread, and holding that would be the test waiting for
        // itself.
        if (Thread.currentThread() != submitter && holding.compareAndSet(false, true)) {
            held.countDown();
            try {
                released.await(LONGEST_HOLD_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                // The log does not interrupt its committer; if something else did, let it go on.
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Waits until the committer has forced the first write and is parked in handing it over. */
    void awaitHeld() throws InterruptedException {
        assertTrue(held.await(PATIENCE_MILLIS, TimeUnit.MILLISECONDS),
                "the committer never handed an apply over, so there was nothing to hold it by");
    }

    /** Lets the committer go on to its next force. */
    void release() {
        released.countDown();
    }
}
