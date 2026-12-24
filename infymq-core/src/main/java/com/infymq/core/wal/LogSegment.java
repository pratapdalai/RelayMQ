package com.infymq.core.wal;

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
 *   header   magic "INFYMQ\0\0" (8) | formatVersion (4) | baseSequence (8)       = 20 bytes
 *   frame    payloadLength (4) | crc32c (4) | type+payload (payloadLength)
 * </pre>
 *
 * <p>The checksum covers the type byte and payload, not the length prefix, so a corrupted length is
 * caught by the bounds check and a corrupted payload by the checksum.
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

    private static final byte[] MAGIC = {'I', 'N', 'F', 'Y', 'M', 'Q', 0, 0};

    /**
     * Receives each intact record during replay, in the order it was appended.
     *
     * <p>The sequence number comes with it because recovery has to rebuild more than the queue
     * contents: pruning needs to know which log position each surviving message came from, and that
     * is only knowable while the log is being read.
     */
    @FunctionalInterface
    public interface RecordVisitor {
        void accept(long sequence, LogRecord record) throws IOException;
    }

    private final Path path;
    private final FileChannel channel;
    private final long baseSequence;
    private long writePosition;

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
                throw new CorruptLogException(path + ": not an INFYMQ log segment");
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

            visitor.accept(baseSequence + records, RecordCodec.decode(bytes, 0, payloadLength));
            records++;
            position += FRAME_PREFIX_BYTES + payloadLength;
        }

        writePosition = position;
        channel.position(writePosition);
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
     * Drops every record from {@code sequence} onwards, keeping those before it.
     *
     * <p>Only a follower whose log has diverged from its leader's needs this. Truncating a log is
     * destroying durable records, so it is deliberately not reachable from any path a leader takes:
     * see {@link WriteAheadLog#truncateFrom}.
     *
     * @return the number of records removed
     */
    public long truncateFromSequence(long sequence) throws IOException {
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
        if (channel.size() > position) {
            channel.truncate(position);
            channel.force(true);
        }
        writePosition = position;
    }

    /**
     * Appends one encoded record. The bytes are in the page cache on return but are not durable
     * until {@link #force()}; {@link WriteAheadLog} decides when that happens.
     *
     * @return the offset the frame was written at
     */
    public long append(byte[] typeAndPayload) throws IOException {
        CRC32C crc = new CRC32C();
        crc.update(typeAndPayload, 0, typeAndPayload.length);

        ByteBuffer frame = ByteBuffer.allocate(FRAME_PREFIX_BYTES + typeAndPayload.length);
        frame.putInt(typeAndPayload.length).putInt((int) crc.getValue()).put(typeAndPayload).flip();

        long offset = writePosition;
        writeFully(channel, frame, offset);
        writePosition += frame.limit();
        return offset;
    }

    /** Forces this segment's data and metadata to stable storage. */
    public void force() throws IOException {
        channel.force(true);
    }

    public long sizeBytes() {
        return writePosition;
    }

    /** Whether this segment holds no records: a header and nothing else. */
    public boolean isEmpty() {
        return writePosition == HEADER_BYTES;
    }

    public long baseSequence() {
        return baseSequence;
    }

    public Path path() {
        return path;
    }

    @Override
    public void close() throws IOException {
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
