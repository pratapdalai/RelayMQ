package com.relaymq.core.queue;

import java.time.Duration;

/**
 * When something that lasts a given time from now is over.
 *
 * <p>How long is a client's to say, and a client that means "for ever" may well send the largest number
 * there is. Added to the time as it stands, that wraps round to a moment long past: a message is
 * accepted and expired before anybody can have it, and a lease has lapsed as it is given. So the sum
 * stops at the last moment a {@code long} can name, which never comes.
 *
 * <p>Done once, where the message is accepted, and the result is what the log and every replica are
 * given. Nobody reading it back adds anything up.
 */
public final class Deadline {

    private Deadline() {
    }

    /** {@code millis} after {@code nowMillis}, or as late as there is. */
    public static long after(long nowMillis, long millis) {
        long sum = nowMillis + millis;
        // Only a sum of two positives can come out too small, and time does not go backwards here.
        return millis > 0 && sum < nowMillis ? Long.MAX_VALUE : sum;
    }

    /** {@code length} after {@code nowMillis}, or as late as there is. */
    public static long after(long nowMillis, Duration length) {
        return after(nowMillis, millisOf(length));
    }

    /**
     * The length in milliseconds, or as many as there are.
     *
     * <p>{@link Duration#toMillis} throws for one too long to say in milliseconds, which a duration
     * counted in seconds can be.
     */
    public static long millisOf(Duration length) {
        try {
            return length.toMillis();
        } catch (ArithmeticException e) {
            return length.isNegative() ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }
}
