package com.relaymq.client;

import java.time.Duration;

/**
 * Whether and how hard to reconnect after the connection drops.
 *
 * <p>Backoff is exponential and capped. The cap matters more than the growth: a broker that is down
 * will be down for a while, and a fleet of clients retrying every hundred milliseconds turns its
 * recovery into a thundering herd at the moment it can least afford one.
 *
 * <p>Reconnection restores the <em>connection</em>, never the <em>session</em>. Transactions and
 * leases from before the drop are gone; see {@link SessionLostException}.
 *
 * @param enabled        whether to reconnect at all
 * @param maxAttempts    attempts before giving up, or {@link #UNLIMITED}
 * @param initialBackoff wait before the first retry
 * @param maxBackoff     ceiling on the wait
 * @param multiplier     factor the wait grows by between attempts
 */
public record ReconnectPolicy(
        boolean enabled,
        int maxAttempts,
        Duration initialBackoff,
        Duration maxBackoff,
        double multiplier) {

    public static final int UNLIMITED = -1;

    public ReconnectPolicy {
        if (enabled) {
            if (maxAttempts == 0 || maxAttempts < UNLIMITED) {
                throw new IllegalArgumentException(
                        "maxAttempts must be positive or UNLIMITED, got " + maxAttempts);
            }
            if (initialBackoff.isNegative() || initialBackoff.isZero()) {
                throw new IllegalArgumentException("initialBackoff must be positive");
            }
            if (maxBackoff.compareTo(initialBackoff) < 0) {
                throw new IllegalArgumentException("maxBackoff must not be shorter than initialBackoff");
            }
            if (multiplier < 1.0) {
                throw new IllegalArgumentException(
                        "multiplier must be at least 1.0 or the backoff shrinks, got " + multiplier);
            }
        }
    }

    /** Keep trying, backing off from 100ms to 30s. The sensible default for a long-lived client. */
    public static ReconnectPolicy defaultPolicy() {
        return new ReconnectPolicy(true, UNLIMITED,
                Duration.ofMillis(100), Duration.ofSeconds(30), 2.0);
    }

    /** Never reconnect; a dropped connection is final. */
    public static ReconnectPolicy none() {
        return new ReconnectPolicy(false, UNLIMITED,
                Duration.ofMillis(100), Duration.ofSeconds(30), 2.0);
    }

    /** The wait before the given attempt, counted from one. */
    public Duration backoffFor(int attempt) {
        if (attempt <= 1) {
            return initialBackoff;
        }
        double millis = initialBackoff.toMillis() * Math.pow(multiplier, attempt - 1);
        long capped = Math.min((long) Math.min(millis, Long.MAX_VALUE), maxBackoff.toMillis());
        return Duration.ofMillis(capped);
    }

    public boolean shouldRetry(int attemptsSoFar) {
        return enabled && (maxAttempts == UNLIMITED || attemptsSoFar < maxAttempts);
    }
}
