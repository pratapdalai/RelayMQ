package com.relaymq.core;

import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the log says about its own fsyncs.
 *
 * <p>The one number this milestone had to add rather than expose. Everything else a dashboard wants
 * already existed somewhere in the broker; how long the disk takes to answer did not, and it is the
 * number that matters most, because an {@code fsync} is the only thing in this broker that costs
 * milliseconds and every durable write waits for one.
 *
 * <p>These tests also cover a reporting bug that predated the metrics: under
 * {@link SyncPolicy#INTERVAL} the background flusher is the only thing that forces, and it was
 * forcing without counting. Nothing noticed while {@code forceCount} was only used to compute a
 * group-commit ratio on an {@code ALWAYS} log -- but exposed on a dashboard it would have shown a
 * broker doing no fsyncs at all while it forced every hundred milliseconds.
 */
class ForceStatsTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path directory;

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("the count, the buckets and the total agree with each other")
    void theStatsAreSelfConsistent() throws IOException {
        try (QueueManager manager = QueueManager.open(directory)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 25; i++) {
                manager.put(ORDERS, bytes("message-" + i));
            }

            WriteAheadLog.ForceStats stats = manager.forceStats();
            assertEquals(manager.forceCount(), stats.count(),
                    "two numbers for the same thing must not disagree");
            assertTrue(stats.count() > 0, "twenty-five durable puts should have forced something");

            long inBuckets = 0;
            for (long count : stats.bucketCounts()) {
                inBuckets += count;
            }
            assertEquals(stats.count(), inBuckets,
                    "every force lands in exactly one bucket, the last catching everything above "
                            + "the highest bound; a force in none of them is a force missing from "
                            + "every quantile");
            assertTrue(stats.totalNanos() > 0, "a force that took no time at all did not happen");
        }
    }

    @Test
    @DisplayName("each force is recorded in the bucket its duration falls in")
    void durationsLandInTheRightBucket() throws IOException {
        try (QueueManager manager = QueueManager.open(directory)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("one"));

            WriteAheadLog.ForceStats stats = manager.forceStats();
            long[] bounds = stats.bucketUpperNanos();
            long[] counts = stats.bucketCounts();
            assertEquals(bounds.length + 1, counts.length,
                    "one bucket per bound, plus the overflow");

            // The average has to sit inside the span the occupied buckets describe. This is a weak
            // assertion on purpose: the real duration depends on the disk, and a test that asserted
            // a number of microseconds would fail on somebody else's machine for no reason.
            long average = stats.totalNanos() / stats.count();
            long lowest = Long.MAX_VALUE;
            long highest = 0;
            for (int i = 0; i < counts.length; i++) {
                if (counts[i] == 0) {
                    continue;
                }
                long lower = i == 0 ? 0 : bounds[i - 1];
                long upper = i < bounds.length ? bounds[i] : Long.MAX_VALUE;
                lowest = Math.min(lowest, lower);
                highest = upper == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(highest, upper);
            }
            assertTrue(average >= lowest && average <= highest,
                    "an average of " + average + "ns outside the occupied buckets [" + lowest + ", "
                            + highest + "] means the timing and the bucketing measured different "
                            + "things");
        }
    }

    @Test
    @DisplayName("the interval flusher counts its forces, which it did not before")
    void theIntervalFlusherIsCounted() throws Exception {
        // INTERVAL is the policy where nothing on the write path forces: the background flusher does
        // it all. A broker configured this way reported forceCount zero for ever, so records-per-
        // force -- the only reason that counter exists -- was a division by zero, and a dashboard
        // would have shown a disk being asked for nothing.
        WriteAheadLog.Config interval = new WriteAheadLog.Config(SyncPolicy.INTERVAL, 1 << 20, 50);
        try (WriteAheadLog log = WriteAheadLog.open(directory.resolve("wal"), interval)) {
            log.recover((location, record) -> { });
            log.append(new LogRecord.EpochBegin(1, "broker-1"));

            long deadline = System.currentTimeMillis() + 10_000;
            while (log.forceCount() == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(25);
            }

            assertTrue(log.forceCount() > 0,
                    "the flusher forces every 50ms under INTERVAL; if this is still zero after ten "
                            + "seconds then the only force this policy performs is uncounted");
            WriteAheadLog.ForceStats stats = log.forceStats();
            assertEquals(log.forceCount(), stats.count());
            assertTrue(stats.totalNanos() > 0, "and timed, not just counted");
        }
    }

    @Test
    @DisplayName("housekeeping forces are deliberately not counted")
    void housekeepingForcesAreNotCounted() throws IOException {
        // Rolling a segment forces the one it is closing. That is not latency any writer waits on,
        // and counting it would spoil the ratio forceCount exists for -- records appended per force
        // is the group-commit batch size, and padding the denominator with housekeeping makes a
        // healthy broker look like it is forcing per record.
        WriteAheadLog.Config never = new WriteAheadLog.Config(SyncPolicy.NEVER, 1 << 20, 0);
        try (WriteAheadLog log = WriteAheadLog.open(directory.resolve("wal"), never)) {
            log.recover((location, record) -> { });
            log.append(new LogRecord.EpochBegin(1, "broker-1"));
            log.roll();
            log.append(new LogRecord.EpochBegin(2, "broker-1"));
            log.roll();

            assertEquals(0, log.forceCount(),
                    "under NEVER nothing on the durability path forces, so the count stays at nought "
                            + "however many segments were rolled");
            assertEquals(0, log.forceStats().count());
        }
    }

    @Test
    @DisplayName("the snapshot cannot be altered by whoever holds it")
    void theSnapshotIsACopy() throws IOException {
        try (QueueManager manager = QueueManager.open(directory)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("one"));

            WriteAheadLog.ForceStats stats = manager.forceStats();
            long[] counts = stats.bucketCounts();
            java.util.Arrays.fill(counts, 99);
            long[] bounds = stats.bucketUpperNanos();
            java.util.Arrays.fill(bounds, 1);

            long[] again = manager.forceStats().bucketCounts();
            assertEquals(manager.forceCount(), java.util.Arrays.stream(again).sum(),
                    "a caller that scribbled on its copy must not have changed the log's own "
                            + "figures, and an exporter holds one of these on every scrape");
            assertTrue(manager.forceStats().bucketUpperNanos()[0] > 1, "nor the bucket bounds");
        }
    }
}
