package com.relaymq.core.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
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

    /**
     * The format this build writes, stamped into the header of every segment it creates.
     *
     * <p>Bumped for <em>any</em> change to what a broker writes beneath its data directory: a new
     * record type, a field appended to an existing one, a new property type, a change to the
     * framing, a change to the consensus file. Not only for a change an older build could not
     * parse. An older build parses a record with a field appended to it perfectly well -- it reads
     * the fields it knows and stops -- and that is the case the number exists for: the field it
     * skipped meant something, and nothing told it so. With the version raised, the older build
     * refuses the segment at its header and says which release to start instead.
     *
     * <p>Raising it costs an upgrade nothing, because a build reads every version from
     * {@link #OLDEST_READABLE_VERSION} up to its own, in place. Nothing is migrated and nothing is
     * rewritten: an older segment is read as it stands for as long as it lives, and is never
     * appended to again -- see {@code WriteAheadLog.startNewSegmentIfNeeded}. So a header's version
     * says what the newest record in that segment may contain, and a directory becomes unreadable to
     * an older release at the first record a newer one writes, not before.
     *
     * <p>That works with one decoder, and no table of them, because record changes are additive. A
     * discriminator is never renumbered or reused; a field is only ever appended, and read with a
     * default where an older record ends (see {@code RecordCodec.readTrailingInt}); and a record
     * whose shape has to change in any other way gets a new discriminator, with the old one decoded
     * for ever. The fixtures written by the released brokers themselves -- a data directory under
     * {@code relaymq-client/src/test/resources/golden} and every record type in
     * {@code ReleasedFormatTest} -- are read by every build, which is what holds this to its word.
     *
     * <p>Version 1 is what 0.1.0 and 0.1.1 write. A replica says which format it can read each time
     * it asks for records, those two releases are taken to read format 1, and a leader that writes a
     * later one sends an older replica nothing. So raising this does not oblige anybody to raise
     * {@code Protocol.VERSION}; {@code LogFormatInterlockTest} in the server module holds the rule.
     */
    public static final int FORMAT_VERSION = 1;

    /**
     * The oldest format this build reads. Raising it abandons data directories, so it is raised only
     * with a release that says so and names the release to upgrade through first.
     */
    public static final int OLDEST_READABLE_VERSION = 1;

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

    /** The version in this segment's header: what wrote it, not necessarily what is reading it. */
    private final int formatVersion;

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

    /**
     * Held from taking the buffer until what was in it is written, so that a flush that finds the
     * buffer empty knows the file has everything appended before it. Without that a force could find
     * nothing to write, force a file that did not have the records yet, and have them confirmed.
     * Taken before {@link #pendingLock}, and never waited for by an append.
     */
    private final Object drainLock = new Object();

    /**
     * What the disk first refused this segment, or null. Nothing is written after it: the frames
     * that were refused have a place in the file and are not in it. Written holding
     * {@link #drainLock}, so whoever finds the buffer empty because of that failure finds this too.
     */
    private volatile Throwable refused;

    /** Over every frame {@link #replay} accepted, so that the same bytes can be known again. */
    private CRC32C replayed = new CRC32C();

    /** How bytes reach the disk. Replaced only by a test, to have the disk refuse some. */
    private volatile Disk disk;

    /** The two things this class asks of a disk that a disk may fail at. */
    interface Disk {

        Disk REAL = new Disk() {
        };

        default void write(FileChannel channel, ByteBuffer frames, long offset) throws IOException {
            writeFully(channel, frames, offset);
        }

        default void force(FileChannel channel) throws IOException {
            channel.force(true);
        }
    }

    /** Puts {@code replacement} between this segment and the disk. For tests. */
    void writeThrough(Disk replacement) {
        this.disk = replacement;
    }

    /** Guards {@link #pending}, {@link #pendingLength} and {@link #writePosition}. Never held across I/O. */
    private final Object pendingLock = new Object();

    private LogSegment(Path path, FileChannel channel, long baseSequence, int formatVersion,
                       long writePosition, Disk disk) {
        this.disk = disk;
        this.path = path;
        this.channel = channel;
        this.baseSequence = baseSequence;
        this.formatVersion = formatVersion;
        this.writePosition = writePosition;
    }

    /**
     * Opens an existing segment, or creates one with a fresh header.
     *
     * <p>The header of a newly created segment is forced before the segment is returned, so a
     * crash can never leave a file that exists but cannot be identified.
     *
     * @throws UnsupportedLogFormatException if the segment exists and was written in a format this
     *                                       build does not read
     */
    public static LogSegment createOrOpen(Path path, long baseSequence) throws IOException {
        return createOrOpen(path, baseSequence, FORMAT_VERSION);
    }

    /**
     * Opens or creates a segment as a build writing {@code writeVersion} would.
     *
     * <p>The version is a parameter so that the behaviour of two releases towards each other's
     * segments can be tested with one build: a test opens a directory as version 2 and then as
     * version 1, and sees what a downgrade would see. Outside tests it is always
     * {@link #FORMAT_VERSION}.
     *
     * @param writeVersion the version stamped into a segment this call creates, and the newest one
     *                     it will open
     */
    static LogSegment createOrOpen(Path path, long baseSequence, int writeVersion)
            throws IOException {
        return createOrOpen(path, baseSequence, writeVersion, Disk.REAL);
    }

    /**
     * The same, with {@code disk} between the segment and the disk from its header onwards.
     *
     * @throws LogWriteFailedException if the header of a new segment could not be written
     */
    static LogSegment createOrOpen(Path path, long baseSequence, int writeVersion, Disk disk)
            throws IOException {
        boolean existed = Files.exists(path) && Files.size(path) > 0;
        FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            if (!existed) {
                try {
                    disk.write(channel, header(writeVersion, baseSequence), 0);
                    disk.force(channel);
                } catch (IOException e) {
                    // Part of a header is a file no build will open, and the broker would not start.
                    channel.close();
                    Files.deleteIfExists(path);
                    throw new LogWriteFailedException(e);
                }
                return new LogSegment(path, channel, baseSequence, writeVersion, HEADER_BYTES, disk);
            }
            Header header = verifyHeader(path, channel, writeVersion);
            return new LogSegment(path, channel, header.baseSequence(), header.formatVersion(),
                    HEADER_BYTES, disk);
        } catch (IOException | RuntimeException e) {
            // A segment that is refused must not be left open: on Windows an open handle stops the
            // file being moved or deleted, and a refused data directory is exactly the one somebody
            // is about to copy elsewhere.
            channel.close();
            throw e;
        }
    }

    /**
     * Replaces a segment that holds no records with one stamped {@code writeVersion}.
     *
     * <p>For the one case in which rolling to a new segment is not possible: the active segment was
     * written by an older build and is empty, so the segment that would follow it has the same
     * first sequence and therefore the same name. Its header is replaced instead.
     *
     * <p>Written whole and moved into place, not overwritten where it lies. The file is twenty
     * bytes and only four of them change, but a header caught half written is a segment that cannot
     * be identified, and if it is the only segment the log has, the sequence the log is numbered
     * from goes with it. Deleting the file and creating another has the same hole in it.
     */
    static void replaceEmpty(Path path, long baseSequence, int writeVersion) throws IOException {
        Path temp = path.resolveSibling(path.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeFully(channel, header(writeVersion, baseSequence), 0);
            channel.force(true);
        }
        Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static ByteBuffer header(int version, long baseSequence) {
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        header.put(MAGIC).putInt(version).putLong(baseSequence).flip();
        return header;
    }

    private record Header(int formatVersion, long baseSequence) {
    }

    /**
     * Throws if the segment's header names a format that a build writing {@code writeVersion} does not
     * read. Opened for reading, so a segment is not created or changed by asking.
     */
    static void refuseUnreadableFormat(Path path, int writeVersion) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            verifyHeader(path, channel, writeVersion);
        } catch (CorruptLogException e) {
            // No format to speak of. Whether that is damage is a question for whoever replays it.
        }
    }

    private static Header verifyHeader(Path path, FileChannel channel, int writeVersion)
            throws IOException {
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
        if (version > writeVersion) {
            // The message an operator who has just rolled a release back will read, so it says what
            // happened and what to do, and does not use the word "corrupt": nothing is.
            throw new UnsupportedLogFormatException(path + ": written in log format " + version
                    + " by a newer release of RelayMQ than this one, which reads "
                    + describeReadable(writeVersion) + ". Nothing is wrong with the data"
                    + " directory and this release has not changed it; start it with the release"
                    + " that last wrote to it, or a later one.");
        }
        if (version < OLDEST_READABLE_VERSION) {
            throw new UnsupportedLogFormatException(path + ": written in log format " + version
                    + ", which is older than this release reads (" + describeReadable(writeVersion)
                    + "). This release has not changed the data directory; see the changelog for"
                    + " the release to upgrade through first.");
        }
        return new Header(version, header.getLong());
    }

    private static String describeReadable(int writeVersion) {
        return OLDEST_READABLE_VERSION == writeVersion
                ? "format " + writeVersion
                : "formats " + OLDEST_READABLE_VERSION + " to " + writeVersion;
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
        replayed = new CRC32C();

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
            replayed.update(prefix.rewind());
            replayed.update(bytes, 0, payloadLength);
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
     * segments a follower needs are usually closed, and the caller holds nothing that would stop
     * this one being closed. Appended bytes are visible through any channel on the same machine.
     *
     * <p>The file is read {@link #READ_WINDOW_BYTES} at a time and the frames found in memory. One
     * read a frame prefix is what made counting past small records slow: each is a call into the
     * operating system for eight bytes.
     *
     * @param start        a record in this segment at or before the first one wanted
     * @param fromSequence the first sequence wanted
     * @param endSequence  the sequence to stop before. Every record below it is wholly in the file
     * @param maxRecords   stop after this many
     * @param maxBytes     stop before the record that would take the collected payloads past this
     * @param atLeastOne   return the first record whatever its size, so that a large one cannot
     *                     stall replication for ever
     * @return the encoded records, in order, starting at {@code fromSequence}
     * @throws CorruptLogException if a frame does not verify and there is nothing before it to
     *                             return. The caller has said it is there, so this is damage; and
     *                             an answer of no records would be taken for the end of the log
     */
    static List<byte[]> readEncodedFrom(Path path, RecordIndex.Position start, long fromSequence,
                                        long endSequence, int maxRecords, int maxBytes,
                                        boolean atLeastOne) throws IOException {
        List<byte[]> records = new ArrayList<>();
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            long fileSize = channel.size();
            Window window = new Window(channel, fileSize);
            long position = start.offset();
            long bytes = 0;
            for (long sequence = start.sequence();
                    sequence < endSequence && records.size() < maxRecords; sequence++) {
                String damage = null;
                int payloadLength = 0;
                int expectedCrc = 0;
                if (fileSize - position < FRAME_PREFIX_BYTES) {
                    damage = "the file ends";
                } else {
                    ByteBuffer prefix = window.at(position, FRAME_PREFIX_BYTES);
                    payloadLength = prefix.getInt();
                    expectedCrc = prefix.getInt();
                    if (payloadLength <= 0
                            || payloadLength > fileSize - position - FRAME_PREFIX_BYTES) {
                        damage = "there is an implausible frame length, " + payloadLength + ",";
                    }
                }
                if (damage == null && sequence >= fromSequence) {
                    // Before it is read, not after it is added. The caller's limit is what fits in
                    // one answer, and an answer one record too long is not sent late or in part: it
                    // is not sent, and asking again gets the same one.
                    if (bytes + payloadLength > maxBytes && !(atLeastOne && records.isEmpty())) {
                        break;
                    }
                    byte[] encoded = new byte[payloadLength];
                    window.copy(position + FRAME_PREFIX_BYTES, encoded);
                    CRC32C crc = new CRC32C();
                    crc.update(encoded, 0, payloadLength);
                    if ((int) crc.getValue() == expectedCrc) {
                        records.add(encoded);
                        bytes += payloadLength;
                    } else {
                        damage = "there is a checksum mismatch";
                    }
                }
                if (damage != null) {
                    if (records.isEmpty()) {
                        throw new CorruptLogException(path + ": " + damage + " at offset " + position
                                + ", where record " + sequence + " was written; the file has been"
                                + " damaged since");
                    }
                    break;
                }
                position += FRAME_PREFIX_BYTES + payloadLength;
            }
        }
        return records;
    }

    /** How much of a segment is read at a time when frames are being looked for. */
    private static final int READ_WINDOW_BYTES = RecordIndex.SPACING;

    /** A piece of the file in memory, moved along as it is read. */
    private static final class Window {

        private final FileChannel channel;
        private final long fileSize;
        private final ByteBuffer held = ByteBuffer.allocate(READ_WINDOW_BYTES).limit(0);
        private long heldFrom;

        Window(FileChannel channel, long fileSize) {
            this.channel = channel;
            this.fileSize = fileSize;
        }

        /** The held bytes, positioned at {@code offset}, with at least {@code length} to read. */
        ByteBuffer at(long offset, int length) throws IOException {
            if (offset < heldFrom || offset + length > heldFrom + held.limit()) {
                held.clear().limit((int) Math.min(READ_WINDOW_BYTES, fileSize - offset));
                readFully(channel, held, offset);
                held.flip();
                heldFrom = offset;
            }
            return held.position((int) (offset - heldFrom));
        }

        /** Fills {@code into} from {@code offset}, by way of the window only if it would fit there. */
        void copy(long offset, byte[] into) throws IOException {
            if (into.length <= READ_WINDOW_BYTES) {
                at(offset, into.length).get(into);
            } else {
                readFully(channel, ByteBuffer.wrap(into), offset);
            }
        }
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
        try {
            if (channel.size() > position) {
                channel.truncate(position);
                disk.force(channel);
            }
        } catch (IOException | RuntimeException | Error e) {
            refusedBy(e);
            throw e;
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
     * call, not by the bytes. On return everything appended before the call is with the operating
     * system, whichever thread took it there.
     *
     * <p>If the write fails the frames are gone: the buffer has been given up and the next append's
     * offset is past them. So this segment takes no more, now or later; {@link WriteAheadLog} sees
     * to the same for the whole log.
     */
    public void flush() throws IOException {
        synchronized (drainLock) {
            if (refused != null) {
                throw new IOException("an earlier write to " + path + " failed", refused);
            }
            try {
                drain();
            } catch (IOException | RuntimeException | Error e) {
                refused = e;
                throw e;
            }
        }
    }

    private void drain() throws IOException {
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
        disk.write(channel, ByteBuffer.wrap(bytes, 0, length), offset);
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
        try {
            disk.force(channel);
        } catch (IOException | RuntimeException | Error e) {
            refusedBy(e);
            throw e;
        }
    }

    private void refusedBy(Throwable thrown) {
        synchronized (drainLock) {
            refused = thrown;
        }
    }

    /** Whether the disk has refused this segment something, as opposed to its holding something bad. */
    boolean wasRefused() {
        return refused != null;
    }

    /**
     * Writes a segment that has just been replayed out again as it stands, and forces it.
     *
     * <p>For records read back at a start that nobody can say were ever forced. Forcing alone is not
     * enough for those. A system that has failed to write a page may go on showing it to whoever
     * reads and yet no longer count it as waiting to be written, and then a force has nothing to do
     * and reports success. Written again, it has.
     *
     * <p>Over itself, with the same bytes, so there is no moment at which a power cut would find
     * anything else there. That they <em>are</em> the same is checked: a page like that is shown
     * from memory, and memory can be taken back at any time, so what is read here may be the older
     * bytes of the disk and not what was replayed. Then this fails, and the next start replays what
     * is really there.
     */
    void rewriteAndForce() throws IOException {
        try {
            rewrite();
        } catch (IOException | RuntimeException | Error e) {
            refusedBy(e);
            throw e;
        }
        force();
    }

    private void rewrite() throws IOException {
        long end = sizeBytes();
        CRC32C written = new CRC32C();
        ByteBuffer piece = ByteBuffer.allocate(REWRITE_BYTES);
        for (long at = 0; at < end; at += piece.limit()) {
            piece.clear().limit((int) Math.min(REWRITE_BYTES, end - at));
            readFully(channel, piece, at);
            piece.flip();
            disk.write(channel, piece.duplicate(), at);
            written.update(at == 0 ? piece.position(HEADER_BYTES) : piece);
        }
        if (written.getValue() != replayed.getValue()) {
            throw new IOException(path + " no longer holds what was read from it a moment ago");
        }
    }

    private static final int REWRITE_BYTES = 1 << 20;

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

    /** The format version in this segment's header. */
    public int formatVersion() {
        return formatVersion;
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
