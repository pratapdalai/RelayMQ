package com.relaymq.core;

import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.RecordCodec;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reads what released brokers wrote, which is the only evidence there is that an upgrade works.
 *
 * <p>Every other test of the record format encodes a record with the build under test and decodes
 * it with the same build. That finds a decoder that disagrees with its own encoder and is blind to
 * the failure an upgrade actually meets, where the two are a release apart: move a field, and the
 * encoder and decoder move together and every round trip still passes. The bytes here were written
 * by the jars in a published archive -- see {@link ReleasedRecords} for how -- and cannot move.
 *
 * <p>Each directory under {@code src/test/resources/released} is one release. It is compared with
 * the head of {@link ReleasedRecords#all()}: a later release's fixture is longer, because the list
 * is only ever appended to, and a field added to a record since a fixture was written reads back
 * from it as that field's default.
 */
class ReleasedFormatTest {

    @TempDir
    Path tempDir;

    /** One release's fixture: the format it wrote, and each record as it encoded it. */
    private record Fixture(String release, int format, List<byte[]> records, Path directory) {
    }

    private static List<Fixture> fixtures() throws IOException, URISyntaxException {
        URL root = ReleasedFormatTest.class.getResource("/released");
        assertNotNull(root, "src/test/resources/released is missing: without it nothing checks"
                + " that this build reads what a released one wrote");
        List<Path> directories;
        try (var stream = Files.list(Path.of(root.toURI()))) {
            directories = stream.filter(Files::isDirectory).sorted().toList();
        }
        List<Fixture> fixtures = new ArrayList<>();
        for (Path directory : directories) {
            int format = 0;
            List<byte[]> records = new ArrayList<>();
            for (String line : Files.readAllLines(directory.resolve("records.hex"),
                    StandardCharsets.US_ASCII)) {
                String trimmed = line.strip();
                if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                    continue;
                }
                if (trimmed.startsWith("format ")) {
                    format = Integer.parseInt(trimmed.substring("format ".length()));
                    continue;
                }
                records.add(HexFormat.of().parseHex(trimmed));
            }
            fixtures.add(new Fixture(directory.getFileName().toString(), format, records,
                    directory));
        }
        return fixtures;
    }

    @Test
    @DisplayName("every record a released broker wrote reads back as the record it was")
    void releasedRecordsStillRead() throws Exception {
        List<LogRecord> expected = ReleasedRecords.all();
        List<Fixture> fixtures = fixtures();
        assertFalse(fixtures.isEmpty(), "no released fixture at all");

        for (Fixture fixture : fixtures) {
            assertTrue(fixture.format() >= LogSegment.OLDEST_READABLE_VERSION
                            && fixture.format() <= LogSegment.FORMAT_VERSION,
                    fixture.release() + " wrote format " + fixture.format());
            assertFalse(fixture.records().isEmpty(), fixture.release() + " holds no records");
            assertTrue(fixture.records().size() <= expected.size(), fixture.release()
                    + " holds more records than ReleasedRecords.all() describes");

            for (int i = 0; i < fixture.records().size(); i++) {
                byte[] released = fixture.records().get(i);
                LogRecord want = expected.get(i);
                String which = fixture.release() + ", record " + i + " ("
                        + want.getClass().getSimpleName() + ")";

                LogRecord read = RecordCodec.decode(released, 0, released.length);

                assertEquals(want.getClass(), read.getClass(), which);
                // Compared as this build would write each, because a record holding a byte array
                // is not equal to its twin. Every field is in the encoding, so every field is
                // compared, and one this build reads wrongly comes out as different bytes.
                assertArrayEquals(RecordCodec.encode(want), RecordCodec.encode(read), which
                        + " was not read back as the record " + fixture.release() + " wrote");
            }
        }
    }

    @Test
    @DisplayName("a build writes exactly what the release that shares its format version wrote")
    void theFormatVersionMeansWhatItSays() throws Exception {
        List<LogRecord> expected = ReleasedRecords.all();

        for (Fixture fixture : fixtures()) {
            if (fixture.format() != LogSegment.FORMAT_VERSION) {
                continue;
            }
            for (int i = 0; i < fixture.records().size(); i++) {
                LogRecord want = expected.get(i);
                assertArrayEquals(fixture.records().get(i), RecordCodec.encode(want),
                        "This build encodes " + want.getClass().getSimpleName() + " differently"
                                + " from " + fixture.release() + ", and both call it log format "
                                + LogSegment.FORMAT_VERSION + ". " + fixture.release() + " will"
                                + " open a segment this build wrote and misread it. Any change to"
                                + " what is written raises LogSegment.FORMAT_VERSION, so that an"
                                + " older release refuses the segment instead; see its javadoc.");
            }
        }
    }

    @Test
    @DisplayName("the fixtures hold every record type, and every format this build claims to read")
    void theFixturesCoverWhatIsClaimed() throws Exception {
        Set<Class<?>> everyType = new LinkedHashSet<>(
                List.of(LogRecord.class.getPermittedSubclasses()));
        Set<Integer> formats = new TreeSet<>();

        for (Fixture fixture : fixtures()) {
            formats.add(fixture.format());
            Set<Class<?>> held = new LinkedHashSet<>();
            for (byte[] released : fixture.records()) {
                held.add(RecordCodec.decode(released, 0, released.length).getClass());
            }
            // Of the types that existed when it was written, which for the first fixture is all of
            // them. A type added later is missing from an earlier fixture and that is as it should
            // be; narrow this when it happens, to the types the release had.
            assertEquals(everyType, held, fixture.release() + " should hold every record type");
        }

        // A format with no fixture is a format nothing checks this build can read. The newest is
        // excused only until the first release that writes it is published.
        for (int format = LogSegment.OLDEST_READABLE_VERSION;
                format < LogSegment.FORMAT_VERSION; format++) {
            assertTrue(formats.contains(format), "LogSegment claims to read log format " + format
                    + " and no fixture under src/test/resources/released was written in it. Run"
                    + " ReleasedRecords against the last release that wrote that format.");
        }
        assertEquals(everyType.size(),
                ReleasedRecords.all().stream().map(Object::getClass).distinct().count(),
                "a record type has been added: add one to ReleasedRecords.all(), at the end");
    }

    @Test
    @DisplayName("the consensus file a released broker wrote reads back whole")
    void aReleasedConsensusFileStillReads() throws Exception {
        for (Fixture fixture : fixtures()) {
            Path copy = Files.createDirectories(tempDir.resolve(fixture.release()));
            Files.copy(fixture.directory().resolve("consensus"), copy.resolve("consensus"));

            ConsensusState state = ConsensusState.open(copy);

            // A vote forgotten is a vote that can be given twice, and a membership misread is a
            // majority miscounted. Neither is in the log, so neither is covered by the records.
            assertEquals(ReleasedRecords.VOTED_IN_EPOCH, state.epoch(), fixture.release());
            assertEquals(ReleasedRecords.VOTED_FOR, state.votedFor(), fixture.release());
            assertEquals(ReleasedRecords.FLOOR_SEQUENCE, state.epochFloorSequence(),
                    fixture.release());
            assertEquals(ReleasedRecords.FLOOR_EPOCH, state.epochFloorEpoch(), fixture.release());
            assertEquals(ReleasedRecords.consensusMembership(), state.membership(),
                    fixture.release());
        }
    }
}
