package com.relaymq.core.wal;

import com.relaymq.api.PropertyValue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What two releases do with each other's logs: the newer reads the older's in place, and the older
 * refuses the newer's without touching it.
 *
 * <p>There is one format so far, so there are not two releases to try this with. Each test is both
 * of them in turn instead, by opening the same directory as a build that writes format 1 and as one
 * that writes format 2 -- the version is a parameter of the log for exactly this. What differs
 * between the two here is the number and nothing else, which is the part these tests are about:
 * which segments are opened, which are appended to, and what the header of each says afterwards.
 * That an older release's <em>records</em> still read is a different question, answered by the
 * fixtures the released brokers wrote.
 */
class LogFormatVersionTest {

    private static final int OLDER = 1;
    private static final int NEWER = 2;

    @TempDir
    Path directory;

    private static LogRecord.Put put(long id) {
        return new LogRecord.Put(LogRecord.AUTOCOMMIT, id, "ORDERS", (byte) 4, 1_700_000_000_000L,
                0L, 0, Map.of("k", PropertyValue.of("v")), ("body-" + id).getBytes());
    }

    private WriteAheadLog open(int formatVersion) throws IOException {
        return WriteAheadLog.open(directory, WriteAheadLog.Config.unsynced(), formatVersion);
    }

    /** Opens as the given build, recovers, and returns the message ids replayed, in order. */
    private static List<Long> recover(WriteAheadLog log) throws IOException {
        List<Long> ids = new ArrayList<>();
        log.recover((location, record) -> ids.add(((LogRecord.Put) record).messageId()));
        return ids;
    }

    private void write(int formatVersion, long... ids) throws IOException {
        try (WriteAheadLog log = open(formatVersion)) {
            recover(log);
            for (long id : ids) {
                log.append(put(id));
            }
        }
    }

    /** The version in a segment's header, read straight off the disk. */
    private static int headerVersion(Path segment) throws IOException {
        return ByteBuffer.wrap(Files.readAllBytes(segment)).getInt(8);
    }

    /** The first sequence a segment's header says it holds, read straight off the disk. */
    private static long headerBase(Path segment) throws IOException {
        return ByteBuffer.wrap(Files.readAllBytes(segment)).getLong(12);
    }

    /** Every segment's header version, keyed by file name, in append order. */
    private Map<String, Integer> headerVersions() throws IOException {
        Map<String, Integer> versions = new LinkedHashMap<>();
        try (WriteAheadLog log = open(NEWER)) {
            recover(log);
            for (Path segment : log.segmentFiles()) {
                versions.put(segment.getFileName().toString(), headerVersion(segment));
            }
        }
        return versions;
    }

    private Map<String, byte[]> contents() throws IOException {
        Map<String, byte[]> files = new LinkedHashMap<>();
        try (var stream = Files.list(directory)) {
            for (Path path : stream.sorted().toList()) {
                files.put(path.getFileName().toString(), Files.readAllBytes(path));
            }
        }
        return files;
    }

    private static String segmentName(long baseSequence) {
        return String.format("log-%020d.seg", baseSequence);
    }

    @Test
    @DisplayName("a newer build reads an older log where it lies, and writes beside it, not into it")
    void anOlderLogIsReadInPlaceAndNeverAppendedTo() throws IOException {
        write(OLDER, 1, 2, 3);
        byte[] olderSegment = Files.readAllBytes(directory.resolve(segmentName(0)));

        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(1L, 2L, 3L), recover(log), "the older build's records, unmigrated");
            assertEquals(3, log.append(put(4)), "numbered on from where the older build stopped");
        }

        assertArrayEquals(olderSegment, Files.readAllBytes(directory.resolve(segmentName(0))),
                "an older segment is closed as it stands: a record of this build's beneath an"
                        + " older header is one an older build would open and misread");
        Map<String, Integer> expected = new LinkedHashMap<>();
        expected.put(segmentName(0), OLDER);
        expected.put(segmentName(3), NEWER);
        assertEquals(expected, headerVersions());

        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(1L, 2L, 3L, 4L), recover(log),
                    "one log, in order, across the two formats");
        }
    }

    @Test
    @DisplayName("an older build refuses a log a newer one has written to, says why, and changes nothing")
    void aNewerLogIsRefusedUntouched() throws IOException {
        write(OLDER, 1, 2, 3);
        write(NEWER, 4);
        Map<String, byte[]> before = contents();

        UnsupportedLogFormatException refusal;
        try (WriteAheadLog log = open(OLDER)) {
            refusal = assertThrows(UnsupportedLogFormatException.class, () -> recover(log));
        }

        String message = refusal.getMessage();
        assertTrue(message.contains(segmentName(3)), "names the segment: " + message);
        assertTrue(message.contains("log format " + NEWER), "says what it found: " + message);
        assertTrue(message.contains("newer release"), "says what that means: " + message);
        assertTrue(message.contains("reads format " + OLDER), "says what it reads: " + message);
        assertFalse(message.toLowerCase().contains("corrupt"),
                "nothing is corrupt, and saying so sends somebody to restore a backup: " + message);

        Map<String, byte[]> after = contents();
        assertEquals(before.keySet(), after.keySet());
        for (String name : before.keySet()) {
            assertArrayEquals(before.get(name), after.get(name), name + " was changed by a build"
                    + " that then refused the directory");
        }
    }

    @Test
    @DisplayName("the refusal comes before any segment is replayed, so not even a torn tail is trimmed")
    void theRefusalComesBeforeAnyReplay() throws IOException {
        write(OLDER, 1, 2);
        write(NEWER, 3);
        // A torn frame at the end of the older segment, which replaying it would truncate away.
        // Not a state a broker leaves behind -- only the last segment is ever written to -- but it
        // is the one way to see whether an older segment was replayed before the newer was refused.
        Path older = directory.resolve(segmentName(0));
        byte[] torn = {0, 0, 0, 9, 1, 2, 3};
        Files.write(older, torn, java.nio.file.StandardOpenOption.APPEND);
        long tornSize = Files.size(older);

        try (WriteAheadLog log = open(OLDER)) {
            assertThrows(UnsupportedLogFormatException.class, () -> recover(log));
        }

        assertEquals(tornSize, Files.size(older),
                "a directory that is refused is refused as it was found");
    }

    @Test
    @DisplayName("a newer build that writes nothing leaves the log readable by the older one")
    void openingWithoutWritingChangesNothing() throws IOException {
        write(OLDER, 1, 2);

        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(1L, 2L), recover(log));
        }

        try (WriteAheadLog log = open(OLDER)) {
            assertEquals(List.of(1L, 2L), recover(log), "nothing was written, so nothing moved on");
            assertEquals(2, log.append(put(3)), "and the older build carries on in its own segment");
        }
        assertEquals(Map.of(segmentName(0), OLDER), headerVersions());
    }

    @Test
    @DisplayName("an empty older segment has its header replaced, since the next one would share its name")
    void anEmptyOlderSegmentIsRestamped() throws IOException {
        write(OLDER);
        assertEquals(OLDER, headerVersion(directory.resolve(segmentName(0))));

        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(), recover(log));
            assertEquals(0, log.append(put(1)));
        }

        assertEquals(Map.of(segmentName(0), NEWER), headerVersions(),
                "one segment, and it says which build wrote the record in it");
        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(1L), recover(log));
        }
        try (WriteAheadLog log = open(OLDER)) {
            assertThrows(UnsupportedLogFormatException.class, () -> recover(log));
        }
    }

    @Test
    @DisplayName("an empty older segment numbered above zero keeps its number when it is restamped")
    void anEmptyOlderSegmentKeepsItsBase() throws IOException {
        // What a reseeded replica has: a log emptied and renumbered to its leader's base.
        try (WriteAheadLog log = open(OLDER)) {
            recover(log);
            log.append(put(1));
            log.resetTo(40);
        }

        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(), recover(log));
            assertEquals(40, log.nextSequence());
            assertEquals(40, log.append(put(2)), "the base is the one thing in that file worth having");
        }

        assertEquals(Map.of(segmentName(40), NEWER), headerVersions());
        assertEquals(40, headerBase(directory.resolve(segmentName(40))),
                "the header is rewritten whole, and the half that is not the version matters as much");
        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(2L), recover(log));
            assertEquals(41, log.nextSequence());
        }
    }

    @Test
    @DisplayName("a log truncated back into an older segment still does not append to it")
    void truncatingBackIntoAnOlderSegmentDoesNotReopenItForWriting() throws IOException {
        write(OLDER, 1, 2, 3);

        try (WriteAheadLog log = open(NEWER)) {
            recover(log);
            log.append(put(4));
            log.append(put(5));
            // A replica repairing divergence: everything from sequence 2 goes, which deletes the
            // newer segment and leaves the older one as the end of the log.
            assertEquals(3, log.truncateFrom(2));
            assertEquals(2, log.append(put(6)));
        }

        Map<String, Integer> expected = new LinkedHashMap<>();
        expected.put(segmentName(0), OLDER);
        expected.put(segmentName(2), NEWER);
        assertEquals(expected, headerVersions());
        try (WriteAheadLog log = open(NEWER)) {
            assertEquals(List.of(1L, 2L, 6L), recover(log));
        }
    }

    @Test
    @DisplayName("a format older than any this build reads is refused as a format, not as damage")
    void aFormatOlderThanAnyReadIsRefused() throws IOException {
        write(OLDER, 1);
        Path segment = directory.resolve(segmentName(0));
        byte[] bytes = Files.readAllBytes(segment);
        ByteBuffer.wrap(bytes).putInt(8, LogSegment.OLDEST_READABLE_VERSION - 1);
        Files.write(segment, bytes);

        try (WriteAheadLog log = open(OLDER)) {
            UnsupportedLogFormatException refusal =
                    assertThrows(UnsupportedLogFormatException.class, () -> recover(log));
            assertTrue(refusal.getMessage().contains("older than this release reads"),
                    refusal.getMessage());
        }
    }

    @Test
    @DisplayName("this build writes the format it says it does, and reads back to the oldest it claims")
    void theBuildWritesItsOwnVersion() throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.unsynced())) {
            recover(log);
            log.append(put(1));
        }

        assertEquals(LogSegment.FORMAT_VERSION, headerVersion(directory.resolve(segmentName(0))));
        assertTrue(LogSegment.OLDEST_READABLE_VERSION <= LogSegment.FORMAT_VERSION);
        assertEquals(1, LogSegment.OLDEST_READABLE_VERSION,
                "raising this abandons every data directory written in the formats below it. It"
                        + " goes up only in a release whose changelog says so and names the"
                        + " release to upgrade through first.");
    }
}
