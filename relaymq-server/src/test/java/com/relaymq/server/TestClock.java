package com.relaymq.server;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;

/**
 * A clock the test drives by hand, so lease expiry can be tested exactly instead of by sleeping.
 *
 * <p>A near-duplicate of the one in the core's tests. Sharing it would mean publishing a test-jar
 * from the core purely so two small test helpers could be one, which is more build machinery than
 * twenty lines of clock is worth.
 */
public final class TestClock extends Clock {

    private final ZoneId zone;
    private Instant now;

    private TestClock(Instant start, ZoneId zone) {
        this.now = start;
        this.zone = zone;
    }

    public static TestClock startingAt(long epochMillis) {
        return new TestClock(Instant.ofEpochMilli(epochMillis), ZoneId.of("UTC"));
    }

    public void advance(Duration amount) {
        now = now.plus(amount);
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    @Override
    public Clock withZone(ZoneId newZone) {
        return new TestClock(now, newZone);
    }

    @Override
    public Instant instant() {
        return now;
    }
}
