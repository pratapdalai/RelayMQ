package com.relaymq.core;

import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Decides whether the volume holding the log has room for another message.
 *
 * <h2>Why a floor and not "until the disk is full"</h2>
 *
 * <p>Because the way out of a full disk is through the disk. A consumer's acknowledgement is a log
 * record. So is a commit, and so is the handful of records a prune writes before it deletes
 * anything. A broker that keeps accepting messages until an append fails has spent the space those
 * need: its producers are refused, which is right, and its consumers are refused too, which means
 * nothing can drain it and nothing can shrink it. The only repair left is somebody finding more
 * disk.
 *
 * <p>So the floor is a reserve. Below it the broker takes on nothing new -- no put, no publication
 * -- and goes on taking everything that finishes work it already holds. Consuming is what frees
 * space, and it stays possible.
 *
 * <h2>How often it looks</h2>
 *
 * <p>Asking the operating system is a system call, and this is asked on every put, under the one
 * lock the whole broker shares. So the answer is remembered for {@link #SAMPLE_INTERVAL_MILLIS}.
 *
 * <p>A remembered answer is stale by up to that long, and a producer writing fast can use a great
 * deal of disk in that time. So the bytes this broker has itself accepted since it last looked are
 * subtracted from what it saw: between two looks the estimate can only be too low because of
 * somebody else's writes, never because of this broker's own. Acknowledgements and the other small
 * records are not counted, which is what the reserve is for.
 *
 * <h2>When it cannot tell</h2>
 *
 * <p>It lets the write through. A store that cannot report its free space is a monitoring failure,
 * and refusing every message because of one would turn a guard into an outage. It is logged, once
 * per change, so that a floor which is not being enforced does not go unnoticed.
 *
 * <p>Not thread-safe: the queue manager calls it under its own lock.
 */
final class FreeSpaceFloor {

    private static final Logger LOG = Logger.getLogger(FreeSpaceFloor.class.getName());

    /** How long one reading of the free space is trusted for. */
    static final long SAMPLE_INTERVAL_MILLIS = 1_000;

    /** What {@link #lastSeenBytes()} answers before the first reading, or after one that failed. */
    static final long UNKNOWN = -1;

    private final long floorBytes;
    private final LongSupplier usableBytes;

    private boolean sampled;
    private long sampledAtMillis;
    private long seenBytes = UNKNOWN;
    private long acceptedSinceSample;
    private boolean warnedUnreadable;

    /**
     * @param floorBytes  the free space below which nothing new is accepted
     * @param usableBytes asks the store how much is free; may throw, which is treated as not knowing
     */
    FreeSpaceFloor(long floorBytes, LongSupplier usableBytes) {
        if (floorBytes < 1) {
            throw new IllegalArgumentException("the free space floor must be at least one byte");
        }
        this.floorBytes = floorBytes;
        this.usableBytes = java.util.Objects.requireNonNull(usableBytes, "usableBytes");
    }

    long floorBytes() {
        return floorBytes;
    }

    /** What the store last said was free, or {@link #UNKNOWN}. Not adjusted for writes since. */
    long lastSeenBytes() {
        return seenBytes;
    }

    /**
     * Whether a message of this size has to be refused, and if not, counts it as taken.
     *
     * @return the free space the refusal is based on, or {@link #UNKNOWN} if the message may go in
     */
    long refuses(long messageBytes, long nowMillis) {
        if (!sampled || nowMillis - sampledAtMillis >= SAMPLE_INTERVAL_MILLIS
                || nowMillis < sampledAtMillis) {
            sample(nowMillis);
        }
        if (seenBytes == UNKNOWN) {
            return UNKNOWN;
        }
        long estimate = seenBytes - acceptedSinceSample;
        if (estimate - messageBytes < floorBytes) {
            return Math.max(0, estimate);
        }
        acceptedSinceSample += messageBytes;
        return UNKNOWN;
    }

    private void sample(long nowMillis) {
        sampled = true;
        sampledAtMillis = nowMillis;
        acceptedSinceSample = 0;
        try {
            seenBytes = usableBytes.getAsLong();
            if (seenBytes < 0) {
                // Some stores answer with a negative number for "more than fits in a long".
                seenBytes = Long.MAX_VALUE;
            }
            if (warnedUnreadable) {
                warnedUnreadable = false;
                LOG.info("the free space of the data directory can be read again; "
                        + "the free space floor is being enforced");
            }
        } catch (RuntimeException e) {
            seenBytes = UNKNOWN;
            if (!warnedUnreadable) {
                warnedUnreadable = true;
                LOG.log(Level.WARNING, "the free space of the data directory cannot be read, so the "
                        + "free space floor is not being enforced until it can", e);
            }
        }
    }
}
