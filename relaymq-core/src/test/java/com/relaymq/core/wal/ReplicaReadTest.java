package com.relaymq.core.wal;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link WriteAheadLog#readEncodedFrom}, which is where a replica's log comes from.
 *
 * <p>Finding a record used to mean counting frames from the start of its segment, which is slow and
 * cannot be wrong. It is now counted from the nearest place the log remembers, which is fast and
 * can: a replica files what it is sent under the number it asked for, and a record from one place
 * along is intact, decodes, and is never noticed. So these compare what is read from <em>every</em>
 * position with what was written there, after each thing that can move a record or forget one.
 */
@Timeout(120)
class ReplicaReadTest {

    private static final int SMALL_SEGMENT = 3 * RecordIndex.SPACING;

    @TempDir
    Path directory;

    /** What was written, by sequence; entries below the oldest surviving record are kept as null. */
    private final List<byte[]> written = new ArrayList<>();
    private final Random random = new Random(7);

    private WriteAheadLog open(SyncPolicy policy, long segmentBytes) throws IOException {
        WriteAheadLog log = WriteAheadLog.open(directory,
                new WriteAheadLog.Config(policy, segmentBytes, 1_000));
        log.recover((location, record) -> { });
        return log;
    }

    /** Mostly small, as acknowledgements are; some longer than an index entry covers. */
    private byte[] aRecord() {
        int roll = random.nextInt(200);
        int body = roll == 0 ? 2 * RecordIndex.SPACING + random.nextInt(9_000)
                : roll < 8 ? 9_000 + random.nextInt(30_000)
                : random.nextInt(900);
        byte[] bytes = new byte[body];
        random.nextBytes(bytes);
        return RecordCodec.encode(new LogRecord.Put(LogRecord.AUTOCOMMIT, written.size(), "ORDERS",
                (byte) 4, 0, 0, 0, Map.of(), bytes, null, 0));
    }

    private void append(WriteAheadLog log, int count) throws IOException {
        for (int i = 0; i < count; i++) {
            byte[] record = aRecord();
            assertEquals(written.size(), log.appendEncoded(record));
            written.add(record);
        }
    }

    /** Reads from every position there is, in batches small enough that each position is a search. */
    private void assertEveryPositionReadsRight(WriteAheadLog log) throws IOException {
        int oldest = (int) log.oldestSequence();
        for (int from = 0; from < written.size(); from++) {
            List<byte[]> read = log.readEncodedFrom(from, 3, 1 << 20);
            if (from < oldest) {
                assertEquals(0, read.size(), "record " + from + " was pruned");
                continue;
            }
            assertEquals(Math.min(3, written.size() - from), read.size(), "from " + from);
            for (int i = 0; i < read.size(); i++) {
                assertArrayEquals(written.get(from + i), read.get(i), "from " + from + ", number " + i);
            }
        }
        assertEquals(0, log.readEncodedFrom(written.size(), 3, 1 << 20).size());
        List<byte[]> all = log.readEncodedFrom(oldest, Integer.MAX_VALUE, Integer.MAX_VALUE);
        assertEquals(written.size() - oldest, all.size());
        assertArrayEquals(written.get(written.size() - 1), all.get(all.size() - 1));
    }

    private void truncate(WriteAheadLog log, int sequence) throws IOException {
        log.truncateFrom(sequence);
        written.subList(sequence, written.size()).clear();
    }

    @Test
    @DisplayName("every position reads what was written there, as the log grows and rolls")
    void growing() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            for (int round = 0; round < 4; round++) {
                append(log, 150);
                assertEveryPositionReadsRight(log);
            }
            assertTrue(log.segmentFiles().size() > 2, "the log never rolled");
        }
    }

    @Test
    @DisplayName("and after a restart, and as it grows from there")
    void afterARestart() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 400);
        }
        for (int round = 0; round < 2; round++) {
            try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
                assertEveryPositionReadsRight(log);
                append(log, 60);
                assertEveryPositionReadsRight(log);
            }
        }
    }

    @Test
    @DisplayName("and after the end is cut off, wherever it is cut, and written again")
    void afterATruncation() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 400);
            for (int round = 0; round < 6; round++) {
                truncate(log, written.size() - 1 - random.nextInt(140));
                assertEveryPositionReadsRight(log);
                append(log, 90);
                assertEveryPositionReadsRight(log);
            }
            // Exactly where a segment begins, which leaves that segment behind and empty.
            long base = Long.parseLong(log.segmentFiles().get(1).getFileName().toString()
                    .replaceAll("\\D", ""));
            truncate(log, (int) base);
            assertEveryPositionReadsRight(log);
            append(log, 90);
            assertEveryPositionReadsRight(log);
        }
    }

    @Test
    @DisplayName("and after the beginning is pruned away")
    void afterAPrune() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 500);
            assertTrue(log.pruneBefore(written.size() / 2).segmentsRemoved() > 0);
            assertTrue(log.oldestSequence() > 0);
            assertEquals(log.segmentFiles().get(0).getFileName().toString(),
                    String.format("log-%020d.seg", log.oldestSequence()));
            assertEveryPositionReadsRight(log);
            append(log, 60);
            assertEveryPositionReadsRight(log);
            log.roll();
            log.pruneBefore(written.size());
            assertEquals(written.size(), log.oldestSequence());
            append(log, 5);
            assertEveryPositionReadsRight(log);
        }
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            assertEveryPositionReadsRight(log);
        }
    }

    @Test
    @DisplayName("and after the whole log is thrown away and numbered from somewhere else")
    void afterAReset() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 300);
            log.resetTo(1_000);
            assertEquals(1_000, log.oldestSequence());
            assertEquals(0, log.readEncodedFrom(250, 3, 1 << 20).size());
            while (written.size() < 1_000) {
                written.add(null);
            }
            append(log, 300);
            assertEveryPositionReadsRight(log);
        }
    }

    @Test
    @DisplayName("a place is remembered every so often, however small the records")
    void placesAreCloseTogether() throws Exception {
        RecordIndex index = new RecordIndex();
        long offset = LogSegment.HEADER_BYTES;
        for (int sequence = 0; sequence < 100_000; sequence++) {
            index.note(sequence, offset);
            RecordIndex.Position nearest = index.atOrBefore(sequence);
            assertTrue(nearest.sequence() <= sequence
                    && offset - nearest.offset() < RecordIndex.SPACING, "record " + sequence);
            offset += 40;
        }
        assertEquals(1 + 100_000 * 40 / RecordIndex.SPACING, index.size(), 1);
    }

    @Test
    @DisplayName("a batch stops at the limit it was given, and one large record is still sent")
    void theLimits() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 400);
            for (int from = 0; from < written.size(); from += 7) {
                for (int limit : new int[] {1, 500, 5_000, 200_000}) {
                    List<byte[]> read = log.readEncodedFrom(from, 1_000, limit);
                    int bytes = 0;
                    int expected = 0;
                    while (from + expected < written.size() && (expected == 0
                            || bytes + written.get(from + expected).length <= limit)) {
                        bytes += written.get(from + expected).length;
                        expected++;
                        if (bytes >= limit) {
                            break;
                        }
                    }
                    assertEquals(expected, read.size(), "from " + from + " within " + limit);
                }
            }
        }
    }

    @Test
    @DisplayName("a record is on the disk before it is shown, and one already there costs no force")
    void onlyWhatIsForced() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.ALWAYS, 1 << 20)) {
            append(log, 5);
            assertFalse(log.isDurable(4));
            assertEquals(5, log.readEncodedFrom(0, 100, 1 << 20).size());
            assertTrue(log.isDurable(4));
            long forces = log.forceCount();
            append(log, 5);
            assertEquals(3, log.readEncodedFrom(1, 3, 1 << 20).size());
            assertEquals(forces, log.forceCount(), "forced for records that were not asked for");
            assertEquals(10, log.readEncodedFrom(0, 100, 1 << 20).size());
            assertEquals(forces + 1, log.forceCount());
        }
    }

    /** Runs {@code during} once, at one of the two moments a fetch holds nothing and may be misled. */
    private static void during(WriteAheadLog log, boolean beforeReading, Change during) {
        AtomicBoolean once = new AtomicBoolean();
        log.watchFetches(new WriteAheadLog.FetchWatcher() {
            @Override
            public void aboutToRead() {
                run(beforeReading);
            }

            @Override
            public void haveRead() {
                run(!beforeReading);
            }

            private void run(boolean now) {
                if (now && once.compareAndSet(false, true)) {
                    try {
                        // On another thread, so that a fetch holding a lock is found out.
                        CompletableFuture.runAsync(() -> {
                            try {
                                during.happens();
                            } catch (IOException e) {
                                throw new java.io.UncheckedIOException(e);
                            }
                        }).get(20, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new AssertionError("it was waiting for the fetch", e);
                    }
                }
            }
        });
    }

    private interface Change {
        void happens() throws IOException;
    }

    @Test
    @DisplayName("a log cut back or thrown away while it is read answers with nothing at all")
    void changedWhileItWasRead() throws Exception {
        for (boolean beforeReading : new boolean[] {true, false}) {
            for (int from : new int[] {100, 160, 199}) {
                for (int cut : new int[] {150, 0}) {
                    try (WriteAheadLog log = open(SyncPolicy.NEVER, 1 << 24)) {
                        log.resetTo(0);
                        written.clear();
                        append(log, 200);
                        during(log, beforeReading, () -> {
                            if (cut == 0) {
                                log.resetTo(0);
                            } else {
                                log.truncateFrom(cut);
                            }
                            // Of the lengths of those that were there, so that they line up.
                            for (byte[] old : List.copyOf(written.subList(cut, 200))) {
                                byte[] other = old.clone();
                                other[other.length - 1] ^= 1;
                                log.appendEncoded(other);
                            }
                        });
                        assertEquals(0, log.readEncodedFrom(from, 1_000, 1 << 24).size(),
                                "from " + from + ", cut at " + cut + ", before: " + beforeReading);
                    }
                }
            }
        }
    }

    @Test
    @DisplayName("a log cut back to nothing more is nothing to read, not a damaged file")
    void cutBackBelowWhatWasAskedFor() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, 1 << 24)) {
            append(log, 200);
            during(log, true, () -> log.truncateFrom(150));
            assertEquals(0, log.readEncodedFrom(190, 10, 1 << 24).size());
        }
    }

    @Test
    @DisplayName("a segment pruned just before it is opened is the end of the batch")
    void prunedBeforeItWasOpened() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 500);
            during(log, true, () -> log.pruneBefore(400));
            assertEquals(0, log.readEncodedFrom(0, 1_000, 1 << 24).size());
            assertTrue(log.oldestSequence() > 0, "nothing was pruned");
        }
    }

    @Test
    @DisplayName("an append, a prune and a roll go on while a replica's records are being read")
    void nobodyWaitsForARead() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.ALWAYS, SMALL_SEGMENT)) {
            append(log, 100);
            for (boolean beforeReading : new boolean[] {true, false}) {
                during(log, beforeReading, () -> {
                    log.append(new LogRecord.TxnCommit(1));
                    log.sync();
                    log.roll();
                    log.pruneBefore(0);
                });
                assertEquals(50, log.readEncodedFrom(50, 50, 1 << 24).size());
            }
        }
    }

    @Test
    @DisplayName("a record is found from the nearest place remembered, not from the start of its segment")
    void theSearchDoesNotBeginAtTheBeginning() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, 1 << 24)) {
            append(log, 600);
            try (FileChannel file = FileChannel.open(log.segmentFiles().get(0),
                    StandardOpenOption.WRITE)) {
                // Nobody who counted from the first record would get past it.
                file.write(java.nio.ByteBuffer.wrap(new byte[] {-1, -1, -1, -1}),
                        LogSegment.HEADER_BYTES);
            }
            List<byte[]> read = log.readEncodedFrom(599, 10, 1 << 24);
            assertEquals(1, read.size());
            assertArrayEquals(written.get(599), read.get(0));
        }
    }

    @Test
    @DisplayName("an append does not wait for the force a replica's fetch has to make first")
    void nobodyWaitsForAReplica() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.ALWAYS, 1 << 20)) {
            append(log, 3);
            FailingDisk disk = FailingDisk.holdingAForceItWillRefuse(log);
            CompletableFuture<Object> replica = CompletableFuture.supplyAsync(() -> {
                try {
                    return log.readEncodedFrom(0, 100, 1 << 20);
                } catch (IOException e) {
                    return e;
                }
            });
            disk.awaitReached();
            CompletableFuture<Long> producer = CompletableFuture.supplyAsync(() -> {
                try {
                    return log.append(new LogRecord.TxnCommit(1));
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
            assertEquals(3L, producer.get(20, TimeUnit.SECONDS));
            disk.release();
            assertTrue(replica.get(20, TimeUnit.SECONDS) instanceof IOException);
        }
    }

    @Test
    @DisplayName("a replica reading while the log is cut back and rewritten never sees the two mixed")
    void readingDuringATruncation() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, SMALL_SEGMENT)) {
            append(log, 200);
            int kept = 150;
            byte[][] prefix = written.subList(0, kept).toArray(byte[][]::new);
            AtomicBoolean done = new AtomicBoolean();
            AtomicInteger batches = new AtomicInteger();
            CompletableFuture<Void> reader = CompletableFuture.runAsync(() -> {
                while (!done.get()) {
                    try {
                        // Below the cut, then across it: past it every record is one generation's.
                        List<byte[]> read = log.readEncodedFrom(kept - 20, 1_000, 1 << 24);
                        byte mark = 0;
                        for (int i = 0; i < read.size(); i++) {
                            if (i < 20) {
                                assertArrayEquals(prefix[kept - 20 + i], read.get(i));
                            } else if (i == 20) {
                                mark = lastByte(read.get(i));
                            } else {
                                assertEquals(mark, lastByte(read.get(i)), "two histories in one batch");
                            }
                        }
                        if (read.size() > 20) {
                            batches.incrementAndGet();
                        }
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                }
            });
            for (byte generation = 1; generation <= 60 && !reader.isDone(); generation++) {
                // Not until the last history has been read across the cut, so that the next cut
                // falls somewhere in a batch that begins like that one.
                int seen = batches.get();
                while (batches.get() == seen && !reader.isDone()) {
                    Thread.onSpinWait();
                }
                log.truncateFrom(kept);
                for (int i = 0; i < 60; i++) {
                    byte[] body = new byte[300 + 10 * generation];
                    Arrays.fill(body, generation);
                    log.appendEncoded(body);
                }
            }
            done.set(true);
            reader.get(60, TimeUnit.SECONDS);
            assertTrue(batches.get() >= 60, "read only " + batches.get());
        }
    }

    private static byte lastByte(byte[] record) {
        return record[record.length - 1];
    }

    @Test
    @DisplayName("a segment pruned while it is being read is the end of the batch, not an error")
    void readingDuringAPrune() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, 4_000)) {
            append(log, 600);
            AtomicBoolean done = new AtomicBoolean();
            AtomicInteger batches = new AtomicInteger();
            CompletableFuture<Void> reader = CompletableFuture.runAsync(() -> {
                while (!done.get()) {
                    try {
                        int from = (int) log.oldestSequence();
                        List<byte[]> read = log.readEncodedFrom(from, 200, 1 << 24);
                        for (int i = 0; i < read.size(); i++) {
                            assertArrayEquals(written.get(from + i), read.get(i));
                        }
                        batches.incrementAndGet();
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                }
            });
            for (int horizon = 5; horizon < written.size() && !reader.isDone(); horizon += 5) {
                int seen = batches.get();
                while (batches.get() == seen && !reader.isDone()) {
                    Thread.onSpinWait();
                }
                log.pruneBefore(horizon);
            }
            done.set(true);
            reader.get(60, TimeUnit.SECONDS);
            assertTrue(batches.get() > 100, "read only " + batches.get());
        }
    }

    @Test
    @DisplayName("a damaged record is an error to the replica that asks for it, not the end of the log")
    void damageIsNotTheEnd() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.ALWAYS, 1 << 20)) {
            append(log, 3);
            WriteAheadLog.Location damaged = log.appendLocating(new LogRecord.TxnCommit(77));
            append(log, 0);
            log.sync();
            try (FileChannel file = FileChannel.open(log.segmentFiles().get(0),
                    StandardOpenOption.WRITE)) {
                file.write(java.nio.ByteBuffer.wrap(new byte[] {99}),
                        damaged.offset() + LogSegment.FRAME_PREFIX_BYTES + 1);
            }
            assertEquals(3, log.readEncodedFrom(0, 100, 1 << 20).size(), "those before it are good");
            CorruptLogException e = assertThrows(CorruptLogException.class,
                    () -> log.readEncodedFrom(3, 100, 1 << 20));
            assertTrue(e.getMessage().contains("record 3"), e.getMessage());
            Files.delete(log.segmentFiles().get(0));
            assertThrows(IOException.class, () -> log.readEncodedFrom(0, 100, 1 << 20),
                    "a file that is gone and was not pruned");
        }
    }
}
