package com.relaymq.core.wal;

import com.relaymq.api.PropertyValue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the segment's framing, and above all its handling of a damaged tail.
 *
 * <p>The distinction these tests pin down is the one the whole durability story rests on: an
 * interrupted write must be recoverable by truncation, while real damage must stop the broker.
 */
class LogSegmentTest {

    @TempDir
    Path tempDir;

    private static LogRecord.Put put(long id, String body) {
        return new LogRecord.Put(LogRecord.AUTOCOMMIT, id, "ORDERS", (byte) 4,
                1_700_000_000_000L, LogRecord.AUTOCOMMIT, 0, Map.of("k", PropertyValue.of("v")), body.getBytes());
    }

    @Test
    @DisplayName("a record is read back from the offset the append reported")
    void readsARecordAtItsOffset() throws Exception {
        Path path = tempDir.resolve("log-0.seg");
        long secondOffset;
        int secondLength;
        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            segment.append(RecordCodec.encode(put(1, "first")));
            byte[] encoded = RecordCodec.encode(put(2, "second"));
            secondOffset = segment.append(encoded);
            secondLength = encoded.length;
            segment.flush();
        }

        byte[] read = LogSegment.readEncodedAt(path, secondOffset, secondLength);

        LogRecord.Put decoded = assertInstanceOf(LogRecord.Put.class,
                RecordCodec.decode(read, 0, read.length));
        assertEquals(2, decoded.messageId(), "the offset must name the record it was reported for");
        assertEquals("second", new String(decoded.body()));
    }

    @Test
    @DisplayName("an offset that does not name the expected record is refused, not decoded")
    void refusesAnOffsetThatNamesSomethingElse() throws Exception {
        Path path = tempDir.resolve("log-0.seg");
        long firstOffset;
        int firstLength;
        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            byte[] encoded = RecordCodec.encode(put(1, "first"));
            firstOffset = segment.append(encoded);
            firstLength = encoded.length;
            segment.append(RecordCodec.encode(put(2, "second")));
            segment.flush();
        }

        // The length the caller recorded is the cheap half of the check and it fires first: a
        // frame of the wrong size at this offset means the offset is not this record's, which is
        // what naming the wrong segment looks like from here. Decoding whatever is there and
        // handing back its bytes would be the quiet failure this exists to prevent.
        assertThrows(CorruptLogException.class,
                () -> LogSegment.readEncodedAt(path, firstOffset, firstLength + 1));
        assertThrows(CorruptLogException.class,
                () -> LogSegment.readEncodedAt(path, firstOffset + 1, firstLength));
    }

    @Test
    @DisplayName("an offset outside the file is refused rather than read")
    void refusesAnOffsetOutsideTheFile() throws Exception {
        Path path = tempDir.resolve("log-0.seg");
        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            segment.append(RecordCodec.encode(put(1, "only")));
            segment.flush();
        }
        long size = Files.size(path);

        assertThrows(CorruptLogException.class, () -> LogSegment.readEncodedAt(path, size, 16));
        assertThrows(CorruptLogException.class, () -> LogSegment.readEncodedAt(path, 0, 16));
    }

    private List<LogRecord> replayAll(Path path) throws IOException {
        List<LogRecord> records = new ArrayList<>();
        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            segment.replay((location, record) -> records.add(record));
        }
        return records;
    }

    private Path writeThreeRecords() throws IOException {
        Path path = tempDir.resolve("seg.seg");
        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            segment.replay((location, record) -> { });
            segment.append(RecordCodec.encode(put(1, "one")));
            segment.append(RecordCodec.encode(put(2, "two")));
            segment.append(RecordCodec.encode(put(3, "three")));
            segment.force();
        }
        return path;
    }

    @Test
    @DisplayName("records survive a write and come back in append order")
    void roundTripsRecordsInOrder() throws IOException {
        List<LogRecord> records = replayAll(writeThreeRecords());

        assertEquals(3, records.size());
        assertEquals(List.of(1L, 2L, 3L),
                records.stream().map(r -> ((LogRecord.Put) r).messageId()).toList());
        assertEquals("two", new String(((LogRecord.Put) records.get(1)).body()));
    }

    @Test
    @DisplayName("a process killed mid-append leaves a partial frame, which is truncated away")
    void truncatesTornFinalFrame() throws IOException {
        Path path = writeThreeRecords();
        long intactSize = Files.size(path);

        // A frame that announces 400 bytes of payload but carries 4. This is what a crash between
        // the length prefix reaching disk and the payload following it looks like.
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            ByteBuffer torn = ByteBuffer.allocate(12);
            torn.putInt(400).putInt(0xDEADBEEF).putInt(0x01020304).flip();
            channel.write(torn, intactSize);
        }
        assertTrue(Files.size(path) > intactSize, "test setup should have grown the file");

        List<LogRecord> records = replayAll(path);

        assertEquals(3, records.size(), "the three committed records must still be there");
        assertEquals(intactSize, Files.size(path),
                "the torn frame must be truncated back to the last intact record");
    }

    @Test
    @DisplayName("a zero-filled tail is treated as the end of the log, not as a record")
    void treatsZeroFilledTailAsEndOfLog() throws IOException {
        Path path = writeThreeRecords();
        long intactSize = Files.size(path);

        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.allocate(64), intactSize);
        }

        assertEquals(3, replayAll(path).size());
        assertEquals(intactSize, Files.size(path));
    }

    @Test
    @DisplayName("damage in the middle of a segment stops recovery instead of silently losing data")
    void refusesToRecoverFromMidSegmentCorruption() throws IOException {
        Path path = writeThreeRecords();

        // Flip a byte inside the first record's payload. There is valid log after it, so this
        // cannot be an interrupted write, and guessing at the contents is not acceptable.
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long target = LogSegment.HEADER_BYTES + LogSegment.FRAME_PREFIX_BYTES + 4;
            ByteBuffer one = ByteBuffer.allocate(1);
            channel.read(one, target);
            one.flip();
            byte flipped = (byte) (one.get(0) ^ 0xFF);
            channel.write(ByteBuffer.wrap(new byte[]{flipped}), target);
        }

        CorruptLogException failure = assertThrows(CorruptLogException.class, () -> replayAll(path));
        assertTrue(failure.getMessage().contains("checksum mismatch"),
                "the operator needs to be told it was a checksum failure, got: " + failure.getMessage());
    }

    @Test
    @DisplayName("a file that is not an RelayMQ segment is rejected by its header")
    void rejectsForeignFile() throws IOException {
        Path path = tempDir.resolve("not-ours.seg");
        Files.write(path, "this is somebody else's file entirely".getBytes());

        IOException failure = assertThrows(IOException.class, () -> replayAll(path));
        assertInstanceOf(CorruptLogException.class, failure);
    }

    @Test
    @DisplayName("appends resume after replay rather than overwriting recovered records")
    void appendsResumeAfterRecoveredRecords() throws IOException {
        Path path = writeThreeRecords();

        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            segment.replay((location, record) -> { });
            segment.append(RecordCodec.encode(put(4, "four")));
            segment.force();
        }

        List<LogRecord> records = replayAll(path);
        assertEquals(4, records.size());
        assertEquals(List.of(1L, 2L, 3L, 4L),
                records.stream().map(r -> ((LogRecord.Put) r).messageId()).toList());
    }
}
