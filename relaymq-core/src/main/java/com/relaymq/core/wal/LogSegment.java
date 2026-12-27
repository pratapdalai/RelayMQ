package com.relaymq.core.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * One append-only file in the write-ahead log.
 *
 * <p>Layout is a fixed header followed by framed records:
 *
 * <pre>
 *   header   magic "RELAYMQ\0" (8) | formatVersion (4) | baseSequence (8)       = 20 bytes
 *   frame    payloadLength (4) | crc32c (4) | type+payload (payloadLength)
 * </pre>
 *
 * <p>The checksum covers the type byte and payload, not the length prefix, so a corrupted length is
 * caught by the bounds check and a corrupted payload by the checksum.
 *
 * <p>Only this magic opens a segment. A data directory written by a pre-release build that used a
 * different one is refused outright -- every segment in it is reported as not being a log segment of
 * this broker's -- rather than read by a format reader that has to understand two magics for ever.
 * That is the intended answer and not an oversight, and it costs nothing, because nothing was ever
 * released under the earlier magic.
 *
 * <h2>Torn tails versus corruption</h2>
 *
 * <p>A broker killed mid-append leaves a partial final frame. That is normal and recoverable: the
 * segment is truncated back to the last intact record, which is exactly the point the caller was
 * last told was durable. Damage anywhere else is not recoverable by guessing, so it raises
 * {@link CorruptLogException} and the broker refuses to start. The two are told apart by position:
 * a frame that fails verification with no bytes after it is a torn tail, while one with further
 * bytes behind it means the file was damaged after it was written.
 */
public final class LogSegment implements AutoCloseable {

    /** Bumped only for an incompatible change to the framing or record encoding. */
    public static final int FORMAT_VERSION = 1;

    static final int HEADER_BYTES = 20;
    static final int FRAME_PREFIX_BYTES = 8;

    private static final byte[] MAGIC = {'R', 'E', 'L', 'A', 'Y', 'M', 'Q', 0};

    /**
     * Receives each intact record during replay, in the order it was appended.
     *
     * <p>Where the record was found comes with it, because recovery has to rebuild more than the
     * queue contents: pruning needs to know which log position each surviving message came from,
     * and a message whose body is left in the log needs the offset to read it back from. Neither is
     * knowable except while the log is being read.
     */
    @FunctionalInterface
    public interface RecordVisitor {
        void accept(WriteAheadLog.Location location, LogRecord record) throws IOException;
    }

    private final Path path;
    private final FileChannel channel;
    private final long baseSequence;

    /**
     * The logical end of this segment: what has been appended, whether or not the operating system
     * has it yet. Touched only by {@link #append}, under the log's append monitor.
     */
    private long writePosition;

    /**
     * Frames appended but not yet handed to the operating system. The offset the first of them
     * belongs at is {@code writePosition - pendingLength}, which is why both are written under
     * {@link #pendingLock}: derived rather than tracked, so that resetting one — as a replay or a
     * truncation does — cannot leave the other describing a file that has changed underneath it.
     *
     * <h2>Why a buffer at all</h2>
     *
     * <p>Because a write and a flush on the same file handle do not run concurrently. Measured on
     * this machine: a 256-byte positional write takes 11 microseconds with nothing else happening,
     * and 5.5 <em>milliseconds</em> with a {@code force} in flight on the same channel — 500 times
     * slower. Appending straight to the channel therefore made every append wait for whatever force
     * was in progress, and since the queue manager appends holding its lock, that wait became the
     * whole broker's wait. Group commit collected nothing: each producer was stalled in the append
     * rather than queueing at the force, so every force covered exactly one record.
     *
     * <p>So an append is a copy into memory and nothing else. The bytes reach the operating system
     * in {@link #flush}, which runs on the force path — one write, then one flush, for the whole
     * batch. Appends no longer touch the handle, so they no longer contend with the disk.
     *
     * <p>This is also the one place where "appended" stopped meaning "the operating system has it".
     * Nothing is ever reported durable before {@link #force} has returned, which is what the
     * durability argument actually rests on, and a clean {@link #close} flushes. What a buffered
     * record will not survive is a process kill, where previously the page cache would have held it.
     * Under the policy that forces, no caller is told about a record before it is forced, so there
     * is nothing in that window anyone was promised.
     */
    private byte[] pending = new byte[0];
    private int pendingLength;

    /** Guards {@link #pending}, {@link #pendingLength} and {@link #writePosition}. Never held across I/O. */
    private final Object pendingLock = new Object();

    private LogSegment(Path path, FileChannel channel, long baseSequence, long writePosition) {
        this.path = path;
        this.channel = channel;
        this.baseSequence = baseSequence;
        this.writePosition = writePosition;
    }

    /**
     * Opens an existing segment, or creates one with a fresh header.
     *
     * <p>The header of a newly created segment is forced before the segment is returned, so a
     * crash can never leave a file that exists but cannot be identified.
     */
    public static LogSegment createOrOpen(Path path, long baseSequence) throws IOException {
        boolean existed = Files.exists(path) && Files.size(path) > 0;
        FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        if (!existed) {
            ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
            header.put(MAGIC).putInt(FORMAT_VERSION).putLong(baseSequence).flip();
            writeFully(channel, header, 0);
            channel.force(true);
            return new LogSegment(path, channel, baseSequence, HEADER_BYTES);
        }
        long declaredBase = verifyHeader(path, channel);
        return new LogSegment(path, channel, declaredBase, HEADER_BYTES);
    }

    private static long verifyHeader(Path path, FileChannel channel) throws IOException {
        if (channel.size() < HEADER_BYTES) {
            throw new CorruptLogException(path + ": shorter than a segment header");
        }
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        readFully(channel, header, 0);
        header.flip();
        byte[] magic = new byte[MAGIC.length];
        header.get(magic);
        for (int i = 0; i < MAGIC.length; i++) {
            if (magic[i] != MAGIC[i]) {
                throw new CorruptLogException(path + ": not a RelayMQ log segment");
            }
        }
        int version = header.getInt();
        if (version != FORMAT_VERSION) {
            throw new CorruptLogException(
                    path + ": log format version " + version + ", this build understands " + FORMAT_VERSION);
        }
        return header.getLong();
    }

    /**
     * Replays every intact record, truncating a torn final frame if one is present.
     *
     * <p>Must be called before the first {@link #append}, since it establishes where writing
     * resumes.
     *
     * @return the number of records replayed
     */
    public long replay(RecordVisitor visitor) throws IOException {
        flush();
        long fileSize = channel.size();
        long position = HEADER_BYTES;
        long records = 0;
        ByteBuffer prefix = ByteBuffer.allocate(FRAME_PREFIX_BYTES);

        while (position < fileSize) {
            long remaining = fileSize - position;
            if (remaining < FRAME_PREFIX_BYTES) {
                truncateTo(position, "frame prefix cut short");
                break;
            }
            prefix.clear();
            readFully(channel, prefix, position);
            prefix.flip();
            int payloadLength = prefix.getInt();
            int expectedCrc = prefix.getInt();

            // A zero length is how a preallocated or zero-filled tail presents itself; a negative or
            // oversized one is a torn length prefix. Neither can be a record we wrote.
            if (payloadLength <= 0 || payloadLength > remaining - FRAME_PREFIX_BYTES) {
                truncateTo(position, "implausible frame length " + payloadLength);
                break;
            }

            ByteBuffer payload = ByteBuffer.allocate(payloadLength);
            readFully(channel, payload, position + FRAME_PREFIX_BYTES);
            payload.flip();
            byte[] bytes = payload.array();
            long frameOffset = position;

            CRC32C crc = new CRC32C();
            crc.update(bytes, 0, payloadLength);
            if ((int) crc.getValue() != expectedCrc) {
                long frameEnd = position + FRAME_PREFIX_BYTES + payloadLength;
                if (frameEnd < fileSize) {
                    throw new CorruptLogException(path + ": checksum mismatch at offset " + position
                            + " with " + (fileSize - frameEnd) + " bytes of valid log after it;"
                            + " this is damage, not an interrupted write");
                }
                truncateTo(position, "checksum mismatch on the final frame");
                break;
            }

            visitor.accept(
                    new WriteAheadLog.Location(
                            baseSequence + records, baseSequence, frameOffset, payloadLength),
                    RecordCodec.decode(bytes, 0, payloadLength));
            records++;
            position += FRAME_PREFIX_BYTES + payloadLength;
        }

        synchronized (pendingLock) {
            writePosition = position;
        }
        channel.position(position);
        return records;
    }

    /**
     * Reads encoded records from a closed or open segment file, without decoding them.
     *
     * <p>For replication, where records are shipped to a follower exactly as they were written.
     * Re-encoding a decoded record would almost certainly produce the same bytes, but "almost
     * certainly" is not a property a follower's log should rest on: the follower's copy has to be
     * the leader's bytes, so that a checksum computed on either side means the same thing.
     *
     * <p>Opens its own read-only channel rather than using a live {@link LogSegment}, because the
     * segments a follower needs are usually closed. Reading the active segment this way is safe:
     * the file is never preallocated, so its size is exactly what has been written, and appended
     * bytes are visible through any channel on the same machine whether or not they are forced yet.
     *
     * <p>Stops at a frame that does not verify. During replication that means the writer is partway
     * through an append, not that the file is damaged, so the records before it are returned and
     * the rest are left for the next read.
     *
     * @param fromSequence the first sequence wanted; earlier records in the segment are skipped
     * @param maxRecords   stop after this many
     * @param maxBytes     stop once the collected payloads reach this size, but always return at
     *                     least one record so a large record cannot stall replication forever
     * @return the encoded records, in order, starting at {@code fromSequence}
     */
    public static List<byte[]> readEncodedFrom(Path path, long baseSequence, long fromSequence,
                                               int maxRecords, int maxBytes) throws IOException {
        List<byte[]> records = new ArrayList<>();
        if (maxRecords <= 0) {
            return records;
        }
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            long fileSize = channel.size();
            long position = HEADER_BYTES;
            long sequence = baseSequence;
            int bytes = 0;
            ByteBuffer prefix = ByteBuffer.allocate(FRAME_PREFIX_BYTES);

            while (position < fileSize) {
                long remaining = fileSize - position;
                if (remaining < FRAME_PREFIX_BYTES) {
                    break;
                }
                prefix.clear();
                readFully(channel, prefix, position);
                prefix.flip();
                int payloadLength = prefix.getInt();
                int expectedCrc = prefix.getInt();
                if (payloadLength <= 0 || payloadLength > remaining - FRAME_PREFIX_BYTES) {
                    break;
                }

                if (sequence >= fromSequence) {
                    ByteBuffer payload = ByteBuffer.allocate(payloadLength);
                    readFully(channel, payload, position + FRAME_PREFIX_BYTES);
                    byte[] encoded = payload.array();
                    CRC32C crc = new CRC32C();
                    crc.update(encoded, 0, payloadLength);
                    if ((int) crc.getValue() != expectedCrc) {
                        break;
                    }
                    records.add(encoded);
                    bytes += payloadLength;
                    if (records.size() >= maxRecords || bytes >= maxBytes) {
                        break;
                    }
                }
                sequence++;
                position += FRAME_PREFIX_BYTES + payloadLength;
            }
        }
        return records;
    }

    /**
     * Reads the single record whose frame begins at {@code offset}.
     *
     * <p>No scanning: the caller knows where the frame is, so this reads its prefix and its payload
     * and nothing else. {@link #readEncodedFrom} walks frames because a sequence number alone does
     * not say where one is; this is the read for a caller that kept the answer.
     *
     * @param expectedLength the payload length the caller recorded, checked against the frame's own
     * @throws CorruptLogException if the frame does not match what the caller expected to find
     */
    public static byte[] readEncodedAt(Path path, long offset, int expectedLength)
            throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            long fileSize = channel.size();
            if (offset < HEADER_BYTES
                    || offset + FRAME_PREFIX_BYTES + expectedLength > fileSize) {
                throw new CorruptLogException(path + ": no frame of " + expectedLength
                        + " bytes at offset " + offset + " in a file of " + fileSize + " bytes");
            }

            ByteBuffer prefix = ByteBuffer.allocate(FRAME_PREFIX_BYTES);
            readFully(channel, prefix, offset);
            prefix.flip();
            int payloadLength = prefix.getInt();
            int expectedCrc = prefix.getInt();
            if (payloadLength != expectedLength) {
                throw new CorruptLogException(path + ": the frame at offset " + offset + " is "
                        + payloadLength + " bytes, not the " + expectedLength + " expected;"
                        + " this offset does not name the record the caller thinks it does");
            }

            ByteBuffer payload = ByteBuffer.allocate(payloadLength);
            readFully(channel, payload, offset + FRAME_PREFIX_BYTES);
            byte[] encoded = payload.array();

            CRC32C crc = new CRC32C();
            crc.update(encoded, 0, payloadLength);
            if ((int) crc.getValue() != expectedCrc) {
                // Not a torn write: a torn frame is at the end of the log and recovery truncates it.
                // Reaching here means a frame recovery read cleanly has changed since.
                throw new CorruptLogException(path + ": checksum mismatch reading the record at"
                        + " offset " + offset + "; recovery read this frame successfully, so the"
                        + " file has been damaged since the broker started");
            }
            return encoded;
        }
    }

    /**
     * Drops every record from {@code sequence} onwards, keeping those before it.
     *
     * <p>Only a follower whose log has diverged from its leader's needs this. Truncating a log is
     * destroying durable records, so it is deliberately not reachable from any path a leader takes:
     * see {@link WriteAheadLog#truncateFrom}.
     *
     * @return the number of records removed
     */
    public long truncateFromSequence(long sequence) throws IOException {
        flush();
        if (sequence <= baseSequence) {
            long removed = countRecords();
            truncateTo(HEADER_BYTES, "truncated to the segment header");
            return removed;
        }
        long position = HEADER_BYTES;
        long current = baseSequence;
        long fileSize = channel.size();
        ByteBuffer prefix = ByteBuffer.allocate(FRAME_PREFIX_BYTES);

        while (position < fileSize && current < sequence) {
            if (fileSize - position < FRAME_PREFIX_BYTES) {
                break;
            }
            prefix.clear();
            readFully(channel, prefix, position);
            prefix.flip();
            int payloadLength = prefix.getInt();
            prefix.getInt();
            if (payloadLength <= 0 || payloadLength > fileSize - position - FRAME_PREFIX_BYTES) {
                break;
            }
            position += FRAME_PREFIX_BYTES + payloadLength;
            current++;
        }
        long removed = countRecords() - (current - baseSequence);
        truncateTo(position, "truncated from sequence " + sequence);
        channel.position(writePosition);
        return Math.max(0, removed);
    }

    /** How many intact records this segment holds. */
    public long countRecords() throws IOException {
        flush();
        long fileSize = channel.size();
        long position = HEADER_BYTES;
        long records = 0;
        ByteBuffer prefix = ByteBuffer.allocate(FRAME_PREFIX_BYTES);
        while (position < fileSize) {
            if (fileSize - position < FRAME_PREFIX_BYTES) {
                break;
            }
            prefix.clear();
            readFully(channel, prefix, position);
            prefix.flip();
            int payloadLength = prefix.getInt();
            prefix.getInt();
            if (payloadLength <= 0 || payloadLength > fileSize - position - FRAME_PREFIX_BYTES) {
                break;
            }
            position += FRAME_PREFIX_BYTES + payloadLength;
            records++;
        }
        return records;
    }

    private void truncateTo(long position, String reason) throws IOException {
        synchronized (pendingLock) {
            // Whatever was buffered sat above the truncation point or is about to be rewritten;
            // either way it must not be written out after the file has been cut back.
            pendingLength = 0;
        }
        if (channel.size() > position) {
            channel.truncate(position);
            channel.force(true);
        }
        synchronized (pendingLock) {
            writePosition = position;
        }
    }

    /**
     * Appends one encoded record into this segment's buffer. The operating system does not have the
     * bytes on return, and they are not durable until {@link #force()}; see {@link #pending}.
     *
     * @return the offset the frame will be written at
     */
    public long append(byte[] typeAndPayload) throws IOException {
        CRC32C crc = new CRC32C();
        crc.update(typeAndPayload, 0, typeAndPayload.length);

        ByteBuffer frame = ByteBuffer.allocate(FRAME_PREFIX_BYTES + typeAndPayload.length);
        frame.putInt(typeAndPayload.length).putInt((int) crc.getValue()).put(typeAndPayload).flip();

        int frameBytes = frame.limit();
        synchronized (pendingLock) {
            long offset = writePosition;
            if (pendingLength + frameBytes > pending.length) {
                int wanted = Math.max(pendingLength + frameBytes, Math.max(8192, pending.length * 2));
                pending = java.util.Arrays.copyOf(pending, wanted);
            }
            frame.get(pending, pendingLength, frameBytes);
            pendingLength += frameBytes;
            writePosition = offset + frameBytes;
            return offset;
        }
    }

    /**
     * Hands every buffered frame to the operating system. Not durable until {@link #force()}.
     *
     * <p>One write for the whole batch, which is the point: the cost of a write is dominated by the
     * call, not by the bytes. Callers serialise this against itself — {@link WriteAheadLog} does so
     * with its force lock — because two concurrent drains would write the same region twice.
     */
    public void flush() throws IOException {
        byte[] bytes;
        int length;
        long offset;
        synchronized (pendingLock) {
            if (pendingLength == 0) {
                return;
            }
            bytes = pending;
            length = pendingLength;
            offset = writePosition - pendingLength;
            pending = new byte[Math.max(8192, Math.min(bytes.length, 1 << 20))];
            pendingLength = 0;
        }
        // Outside the buffer lock on purpose: a producer appending the next record must not wait on
        // the disk, which is the whole reason this class buffers at all.
        writeFully(channel, ByteBuffer.wrap(bytes, 0, length), offset);
    }

    /** Whether anything is appended but not yet handed to the operating system. */
    public boolean hasBufferedBytes() {
        synchronized (pendingLock) {
            return pendingLength > 0;
        }
    }

    /** Forces this segment's data and metadata to stable storage, buffered frames included. */
    public void force() throws IOException {
        flush();
        channel.force(true);
    }

    public long sizeBytes() {
        synchronized (pendingLock) {
            return writePosition;
        }
    }

    /** Whether this segment holds no records: a header and nothing else. */
    public boolean isEmpty() {
        synchronized (pendingLock) {
            return writePosition == HEADER_BYTES;
        }
    }

    public long baseSequence() {
        return baseSequence;
    }

    public Path path() {
        return path;
    }

    /**
     * Flushes anything buffered, then closes. A segment is closed when it is rolled away or the
     * broker is stopping cleanly, and neither is a reason to drop records.
     */
    @Override
    public void close() throws IOException {
        try {
            flush();
        } finally {
            channel.close();
        }
    }

    /**
     * Closes without flushing, dropping whatever is buffered: what a process kill would leave.
     *
     * <p>Used only by {@link WriteAheadLog#closeAbruptly()}, which exists to imitate a crash. A
     * buffered record is by definition one no caller has been told is durable.
     */
    public void closeDiscardingBuffer() throws IOException {
        synchronized (pendingLock) {
            pendingLength = 0;
        }
        channel.close();
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position)
            throws IOException {
        long at = position;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, at);
            if (written <= 0) {
                throw new IOException("write made no progress at offset " + at);
            }
            at += written;
        }
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer, long position)
            throws IOException {
        long at = position;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, at);
            if (read < 0) {
                throw new CorruptLogException("unexpected end of segment at offset " + at);
            }
            at += read;
        }
    }
}
