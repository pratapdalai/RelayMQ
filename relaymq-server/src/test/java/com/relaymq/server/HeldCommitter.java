package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Holds a broker's log committer still, so that everything a test sends meanwhile is provably at the
 * disk together.
 *
 * <p>The tests of group commit above the core used to send a few hundred writes down one connection
 * and require "far fewer forces than writes". That is a statement about the machine as much as the
 * broker: where a force returns in less time than the test takes to send its next write, each write
 * finds the committer idle and is forced on its own, and the count climbs towards the total with
 * nothing wrong at all. {@code AmqpContinuationTest} took fifty-four forces for two hundred
 * transfers on one build in three, against a limit of fifty, with the broker's code unchanged.
 *
 * <p>So the wait is arranged instead of hoped for, the way the core's own tests arrange it. The
 * committer hands each apply to an executor from its own thread, straight after the force that made
 * the record durable. {@link #hold} makes one write of its own, to a queue of its own, whose
 * executor runs the apply and then does not return. The committer is parked in that callback,
 * between two forces, for as long as the test likes. Whatever the broker is sent in that time is
 * written, registered and waiting, and nothing is forced; when the committer is let go its next
 * pass forces once, through the last of them. <strong>One force, on any disk</strong>, for however
 * many writes were waiting -- and a broker that gave each write a force of its own, or held a
 * thread across each, cannot produce that number by being quick.
 *
 * <p>This holds the writes that register a continuation, which is every write a listener makes. It
 * does not hold {@code QueueManager.put} and the other blocking calls: those force on the calling
 * thread and never ask the committer.
 *
 * <p>Use it in a try-with-resources and call {@link #release} at the point the test wants the disk
 * back, so that a test which fails in between still lets the broker close.
 */
public final class HeldCommitter implements AutoCloseable {

    /** The queue the holding write goes to, so that no test's own queue gains a message. */
    private static final String QUEUE = "COMMITTER.HOLD";

    private static final long PATIENCE_MILLIS = 5_000;

    /**
     * The longest the committer is kept, released or not.
     *
     * <p>Shorter than the ten seconds {@code TestClient} waits for a frame, on purpose. A broker
     * that holds its thread across a force never reaches the command a test is waiting to see
     * answered; with the committer let go first, that test reads the wrong answer and fails on its
     * own assertion, saying what happened, instead of on a socket timeout that says nothing.
     */
    private static final long LONGEST_HOLD_MILLIS = 8_000;

    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    private HeldCommitter() {
    }

    /**
     * Parks the committer and returns once it is parked.
     *
     * <p>Take the force count after this returns: the write that does the holding has been forced
     * by then, and nothing else will be until {@link #release}.
     */
    public static HeldCommitter hold(QueueManager manager) throws Exception {
        if (manager.queueStats(QUEUE).isEmpty()) {
            manager.defineQueue(QueueConfig.persistent(QUEUE));
        }
        HeldCommitter hold = new HeldCommitter();
        Thread caller = Thread.currentThread();
        manager.putAsync(QUEUE, new byte[] {1}, QueueManager.PutOptions.defaults(), apply -> {
            apply.run();
            // Never the calling thread. A write whose record is already durable when it asks is
            // settled where it stands, and parking there would be the test waiting for itself.
            if (Thread.currentThread() != caller) {
                hold.park();
            }
        });
        assertTrue(hold.held.await(PATIENCE_MILLIS, TimeUnit.MILLISECONDS),
                "the committer never handed the holding write's apply over, so there was nothing "
                        + "to hold it by; either this log does not force on the write path or "
                        + "something else forced the record first");
        return hold;
    }

    private void park() {
        held.countDown();
        try {
            released.await(LONGEST_HOLD_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            // The log does not interrupt its committer; if something else did, let it go on.
            Thread.currentThread().interrupt();
        }
    }

    /** Lets the committer go on to its next force. */
    public void release() {
        released.countDown();
    }

    @Override
    public void close() {
        release();
    }
}
