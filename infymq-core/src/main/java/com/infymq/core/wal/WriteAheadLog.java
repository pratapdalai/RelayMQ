package com.infymq.core.wal;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

/**
 * The durable record of every change to every persistent queue.
 *
 * <p>A log is a directory of {@link LogSegment} files named by the sequence number of their first
 * record, so lexical order is append order. Writing goes to the newest segment; once it passes
 * {@link Config#maxSegmentBytes} it is forced, closed, and a new one is started. Keeping segments
 * bounded is what makes the log prunable later, since a segment all of whose messages have been
 * acknowledged can be deleted outright.
 *
 * <h2>Ordering contract</h2>
 *
 * <p>{@link #recover} must be called exactly once, before the first {@link #append}, because
 * recovery is what establishes where writing resumes. Appending to a log that has not been
 * recovered would overwrite records that were already reported durable, so it is rejected rather
 * than tolerated.
 *
 * <p>This class is safe for use by one writer thread at a time; the queue manager above it
 * serialises appends. Concurrent appends from several threads are not supported, and would
 * interleave frames.
 */
public final class WriteAheadLog implements AutoCloseable {

    /**
     * @param syncPolicy          how hard to push data to stable storage
     * @param maxSegmentBytes     size at which the active segment is rolled
     * @param flushIntervalMillis flush period for {@link SyncPolicy#INTERVAL}, otherwise ignored
     */
    public record Config(SyncPolicy syncPolicy, long maxSegmentBytes, long flushIntervalMillis) {

        public Config {
            if (maxSegmentBytes <= LogSegment.HEADER_BYTES) {
                throw new IllegalArgumentException(
                        "maxSegmentBytes must leave room for records, got " + maxSegmentBytes);
            }
            if (syncPolicy == SyncPolicy.INTERVAL && flushIntervalMillis <= 0) {
                throw new IllegalArgumentException(
                        "INTERVAL sync needs a positive flush interval, got " + flushIntervalMillis);
            }
        }

        /** Assured delivery: force on every commit, 64 MiB segments. */
        public static Config durable() {
            return new Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 0);
        }

        /** For tests and non-persistent workloads: never force. */
        public static Config unsynced() {
            return new Config(SyncPolicy.NEVER, 64L * 1024 * 1024, 0);
        }
    }

    private static final Logger LOG = System.getLogger(WriteAheadLog.class.getName());

    private static final String SEGMENT_PREFIX = "log-";
    private static final String SEGMENT_SUFFIX = ".seg";

    private final Path directory;
    private final Config config;
    private final ScheduledExecutorService flusher;
    private final AtomicReference<IOException> flusherFailure = new AtomicReference<>();

    /**
     * Told when the log grows, so a parked replica can be woken instead of asking again.
     *
     * <p>Here rather than in the queue manager because this is the one place every append passes
     * through. A notification hung off each of the queue manager's write methods would be a list to
     * keep in step with, and the failure of forgetting one is silent: replication would simply be
     * slower for whichever operation was missed.
     *
     * <p>A listener is called holding this log's monitor, so it must do no more than hand the news
     * to another thread.
     */
    private volatile LongConsumer appendListener = sequence -> { };

    private LogSegment active;
    private long nextSequence;
    private boolean recovered;
    private boolean dirtySinceForce;

    private WriteAheadLog(Path directory, Config config, ScheduledExecutorService flusher) {
        this.directory = directory;
        this.config = config;
        this.flusher = flusher;
    }

    /** Registers the listener told when the log grows; see {@link #appendListener}. */
    public void onAppend(LongConsumer listener) {
        this.appendListener = Objects.requireNonNull(listener, "listener");
    }

    /** Opens, or creates, a log directory. The caller must then call {@link #recover}. */
    public static WriteAheadLog open(Path directory, Config config) throws IOException {
        Files.createDirectories(directory);
        ScheduledExecutorService flusher = null;
        if (config.syncPolicy() == SyncPolicy.INTERVAL) {
            flusher = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "infymq-wal-flush");
                thread.setDaemon(true);
                return thread;
            });
        }
        WriteAheadLog log = new WriteAheadLog(directory, config, flusher);
        if (flusher != null) {
            long period = config.flushIntervalMillis();
            flusher.scheduleAtFixedRate(log::flushQuietly, period, period, TimeUnit.MILLISECONDS);
        }
        return log;
    }

    /**
     * Replays the whole log in append order, then opens the newest segment for writing.
     *
     * <p>A torn final frame in the newest segment is truncated away as part of this; see
     * {@link LogSegment}.
     *
     * @return the number of records replayed
     */
    public synchronized long recover(LogSegment.RecordVisitor visitor) throws IOException {
        if (recovered) {
            throw new IllegalStateException("recover() has already run on this log");
        }
        List<Path> segments = listSegments();
        long records = 0;

        if (segments.isEmpty()) {
            active = LogSegment.createOrOpen(segmentPath(0), 0);
            nextSequence = 0;
        } else {
            // Every segment but the last is replayed and closed; the last stays open for appends.
            for (int i = 0; i < segments.size(); i++) {
                Path path = segments.get(i);
                long base = sequenceOf(path);
                LogSegment segment = LogSegment.createOrOpen(path, base);
                long count = segment.replay(visitor);
                records += count;
                if (i == segments.size() - 1) {
                    active = segment;
                    nextSequence = base + count;
                } else {
                    segment.close();
                }
            }
        }
        recovered = true;
        return records;
    }

    /**
     * Appends one record. It is in the page cache on return, and durable only once {@link #sync}
     * has been called under a policy that forces.
     *
     * @return the sequence number assigned to the record
     */
    public synchronized long append(LogRecord record) throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        rollIfFull();
        active.append(RecordCodec.encode(record));
        dirtySinceForce = true;
        long assigned = nextSequence++;
        appendListener.accept(nextSequence);
        return assigned;
    }

    /**
     * Makes every preceding {@link #append} durable, according to the configured policy.
     *
     * <p>Under {@link SyncPolicy#ALWAYS} this forces and does not return until the data is on
     * stable storage. Under {@link SyncPolicy#INTERVAL} the background flusher is relied on, so
     * this returns without forcing. Under {@link SyncPolicy#NEVER} it does nothing.
     */
    public synchronized void sync() throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        if (config.syncPolicy() == SyncPolicy.ALWAYS && dirtySinceForce) {
            active.force();
            dirtySinceForce = false;
        }
    }

    /**
     * Appends a record already in its encoded form, as a follower does with a leader's bytes.
     *
     * <p>Takes the bytes rather than a {@link LogRecord} so that a follower's log is byte-identical
     * to its leader's. Decoding and re-encoding would almost certainly round-trip, but a replica
     * that is only almost a copy is not a replica: a checksum has to mean the same thing on both
     * machines.
     *
     * @return the sequence number assigned, which must match the leader's for the same record
     */
    public synchronized long appendEncoded(byte[] encoded) throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        if (encoded.length == 0) {
            throw new IllegalArgumentException("an encoded record cannot be empty");
        }
        rollIfFull();
        active.append(encoded);
        dirtySinceForce = true;
        long assigned = nextSequence++;
        appendListener.accept(nextSequence);
        return assigned;
    }

    /**
     * Reads encoded records from {@code fromSequence} onwards, for shipping to a replica.
     *
     * <p>Returns fewer than asked for, or none at all, when the log has no more; that is how a
     * caught-up replica finds out it is caught up, rather than by being told separately.
     *
     * @param maxRecords the most records to return
     * @param maxBytes   a soft cap on the payload bytes returned
     */
    public synchronized List<byte[]> readEncodedFrom(long fromSequence, int maxRecords, int maxBytes)
            throws IOException {
        requireRecovered();
        if (fromSequence >= nextSequence) {
            return List.of();
        }
        if (fromSequence < 0) {
            throw new IllegalArgumentException("fromSequence must not be negative, got " + fromSequence);
        }

        List<Path> segments = listSegments();
        List<byte[]> records = new ArrayList<>(Math.min(maxRecords, 256));
        int bytes = 0;

        for (int i = 0; i < segments.size() && records.size() < maxRecords && bytes < maxBytes; i++) {
            Path path = segments.get(i);
            long base = sequenceOf(path);
            // Skip segments that end before what was asked for. The next segment's base is one past
            // this one's last record, so a later base at or below fromSequence means skip.
            if (i + 1 < segments.size() && sequenceOf(segments.get(i + 1)) <= fromSequence) {
                continue;
            }
            // Flushed first so a reader on another channel sees what this log has appended. Under
            // NEVER the data is still only in the page cache, which a read on the same machine sees;
            // this matters for INTERVAL, where a force may be pending.
            if (base == active.baseSequence()) {
                active.force();
                dirtySinceForce = false;
            }
            List<byte[]> fromSegment = LogSegment.readEncodedFrom(path, base,
                    Math.max(fromSequence, base), maxRecords - records.size(), maxBytes - bytes);
            for (byte[] record : fromSegment) {
                records.add(record);
                bytes += record.length;
            }
            if (fromSegment.isEmpty()) {
                // Nothing more to be had from here or anywhere after it in this pass.
                break;
            }
        }
        return records;
    }

    /**
     * Drops every record from {@code sequence} onwards.
     *
     * <p>The one operation in this class that destroys records a caller was told were durable, and
     * it exists for exactly one situation: a follower whose log has diverged from its leader's,
     * because it was promoted from behind or accepted records from a leader that was later
     * superseded. Repairing that means discarding the records only this machine has.
     *
     * <p>Newest segment first, the reverse of {@link #pruneBefore}, and for the same reason: an
     * interrupted truncation must leave a prefix of the log with no holes. Removing an older
     * segment first would leave a gap with live records beyond it.
     *
     * @return how many records were removed
     */
    public synchronized long truncateFrom(long sequence) throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        if (sequence >= nextSequence) {
            return 0;
        }
        if (sequence < 0) {
            throw new IllegalArgumentException("cannot truncate from a negative sequence: " + sequence);
        }

        List<Path> segments = listSegments();
        long oldestBase = sequenceOf(segments.get(0));
        if (sequence < oldestBase) {
            // Pruning already removed the records that would have to survive the cut, so what is
            // left is not a prefix of the leader's log and no amount of truncating makes it one.
            // Said outright: this replica needs its data directory emptied and a fresh copy.
            throw new DivergedBeyondRepairException(
                    "cannot truncate to sequence " + sequence + ": this log starts at " + oldestBase
                            + " because everything before that was pruned. What remains is not a "
                            + "prefix of the leader's log, so this replica cannot be repaired in "
                            + "place and has to be rebuilt from an empty data directory.");
        }

        // Closed first so that every file is touched the same way, and reopened at the end.
        active.force();
        active.close();
        active = null;

        long removed = 0;
        Path survivor = segments.get(0);
        long survivorBase = oldestBase;

        // Newest first, so an interrupted truncation leaves a prefix with no holes in it. Removing
        // an older segment first would leave a gap with live records beyond it, and recovery would
        // replay what came after the gap as though nothing were missing.
        for (int i = segments.size() - 1; i >= 0; i--) {
            Path path = segments.get(i);
            long base = sequenceOf(path);
            if (base >= sequence && i > 0) {
                try (LogSegment doomed = LogSegment.createOrOpen(path, base)) {
                    removed += doomed.countRecords();
                }
                Files.delete(path);
                continue;
            }
            survivor = path;
            survivorBase = base;
            try (LogSegment segment = LogSegment.createOrOpen(path, base)) {
                removed += segment.truncateFromSequence(sequence);
                segment.force();
            }
            break;
        }

        active = LogSegment.createOrOpen(survivor, survivorBase);
        // Counted from the file rather than assumed, so that nextSequence describes what is actually
        // on disk even if the truncation did not land where it was asked to.
        long surviving = active.replay((ignoredSequence, ignoredRecord) -> { });
        nextSequence = survivorBase + surviving;
        dirtySinceForce = false;

        LOG.log(Level.WARNING, "truncated {0} record(s); this log now ends at sequence {1}",
                removed, nextSequence);
        return removed;
    }

    /**
     * Deletes whole segments that end before {@code horizonSequence}.
     *
     * <p>The caller decides the horizon; this only knows how to carry it out. A segment goes only if
     * <em>every</em> record in it is below the horizon, because a segment is the unit a log can drop
     * without rewriting anything.
     *
     * <h2>The order, which is the whole safety argument</h2>
     *
     * <p>Oldest first, and each file is closed and deleted before the next is considered. Deleting
     * a prefix of the log can therefore be interrupted at any point — by a crash, or by a failure to
     * delete one file — and what is left is still a prefix of the log with no holes in it. Deleting
     * out of order, or unlinking several at once, could leave a gap: recovery would replay what came
     * after the gap as though nothing were missing, and silently resurrect acknowledged messages.
     *
     * <p>The active segment is never deleted, whatever the horizon, since it is the one being
     * appended to.
     *
     * @param horizonSequence the lowest sequence number that must still be replayable
     * @return what was removed
     */
    public synchronized PruneResult pruneBefore(long horizonSequence) throws IOException {
        return pruneBefore(horizonSequence, oldest -> { });
    }

    /**
     * Prunes, telling {@code beforeDeleting} the sequence the log will begin at.
     *
     * <p>The hook runs after the decision and before the first deletion, which is the only moment at
     * which both facts are available: what will survive, and what the records about to be deleted
     * said. The caller uses it to write down the epoch covering the new oldest record, because the
     * records that would otherwise have said are the ones being deleted. Running it afterwards would
     * leave a window in which a crash loses that answer for good.
     *
     * <p>If the hook throws, nothing is deleted. That is the right way round: a prune that did not
     * happen costs disk, and a prune whose floor was never written costs a replica.
     */
    public synchronized PruneResult pruneBefore(long horizonSequence,
                                                PruneHook beforeDeleting) throws IOException {
        requireRecovered();
        propagateFlusherFailure();

        List<Path> segments = listSegments();
        long activeBase = active.baseSequence();
        int removed = 0;
        long bytes = 0;

        List<Path> doomed = new ArrayList<>();
        for (Path path : segments) {
            long base = sequenceOf(path);
            if (base == activeBase) {
                break;
            }
            // The next segment's base is the sequence after this one's last record, so a segment is
            // entirely below the horizon when the following segment starts at or below it.
            long nextBase = nextBaseAfter(segments, base, activeBase);
            if (nextBase > horizonSequence) {
                break;
            }
            doomed.add(path);
        }

        if (!doomed.isEmpty()) {
            Path firstSurvivor = segments.get(doomed.size());
            beforeDeleting.aboutToPruneTo(sequenceOf(firstSurvivor));
            for (Path path : doomed) {
                long size = Files.size(path);
                Files.delete(path);
                removed++;
                bytes += size;
            }
        }

        if (removed > 0) {
            LOG.log(Level.INFO, "pruned {0} log segment(s), {1} byte(s), below sequence {2}",
                    removed, bytes, horizonSequence);
        }
        return new PruneResult(removed, bytes);
    }

    /** What {@link #pruneBefore} removed. */
    public record PruneResult(int segmentsRemoved, long bytesReclaimed) {

        public boolean removedNothing() {
            return segmentsRemoved == 0;
        }
    }

    private static long nextBaseAfter(List<Path> segments, long base, long activeBase) {
        long next = activeBase;
        for (Path candidate : segments) {
            long candidateBase = sequenceOf(candidate);
            if (candidateBase > base && candidateBase < next) {
                next = candidateBase;
            }
        }
        return next;
    }

    /** How many segment files the log currently has, the active one included. */
    public synchronized int segmentCount() throws IOException {
        return listSegments().size();
    }

    /** How much disk the log is using, across every segment. */
    public synchronized long totalBytes() throws IOException {
        long total = 0;
        for (Path path : listSegments()) {
            total += Files.size(path);
        }
        return total;
    }

    /** The sequence the next appended record will be given. */
    public synchronized long nextSequence() {
        return nextSequence;
    }

    /**
     * The earliest sequence still on disk.
     *
     * <p>Not zero once the log has been pruned, which is why anything that walks the whole log has
     * to start here rather than at zero: reading from zero would return the oldest records that do
     * exist while the caller counted them as the ones that do not.
     */
    /** Told the sequence a prune is about to leave the log beginning at. */
    @FunctionalInterface
    public interface PruneHook {
        void aboutToPruneTo(long newOldestSequence) throws IOException;
    }

    public synchronized long oldestSequence() throws IOException {
        List<Path> segments = listSegments();
        return segments.isEmpty() ? 0 : sequenceOf(segments.get(0));
    }

    /**
     * Closes the active segment and starts a new one.
     *
     * <p>Pruning can only drop whole segments, so a log that has written everything into one
     * segment has nothing it can drop however much of that segment is dead. Rolling first gives the
     * dead records a file of their own to be removed with.
     */
    public synchronized void roll() throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        if (active.isEmpty()) {
            // Already at the start of an empty segment; rolling again would just leave a stray file.
            return;
        }
        startNewSegment();
    }

    private void rollIfFull() throws IOException {
        if (active.sizeBytes() < config.maxSegmentBytes()) {
            return;
        }
        startNewSegment();
    }

    /**
     * Forces and closes the active segment, then opens a fresh one at the current sequence.
     *
     * <p>Forced before it is closed so that the records in it are durable before anything stops
     * writing to it: a segment nobody is appending to any more is also a segment nobody will force.
     */
    private void startNewSegment() throws IOException {
        active.force();
        active.close();
        active = LogSegment.createOrOpen(segmentPath(nextSequence), nextSequence);
        dirtySinceForce = false;
    }

    private void flushQuietly() {
        try {
            synchronized (this) {
                if (recovered && dirtySinceForce) {
                    active.force();
                    dirtySinceForce = false;
                }
            }
        } catch (IOException e) {
            // Surfaced on the next append or sync; a background thread has nobody to throw to, and
            // a log that cannot be flushed must not keep silently accepting writes.
            flusherFailure.compareAndSet(null, e);
        }
    }

    private void propagateFlusherFailure() throws IOException {
        IOException failure = flusherFailure.get();
        if (failure != null) {
            throw new IOException("background log flush failed; this log is no longer durable", failure);
        }
    }

    private void requireRecovered() {
        if (!recovered) {
            throw new IllegalStateException(
                    "recover() must run before the log is written to, or replayed records would be overwritten");
        }
    }

    private List<Path> listSegments() throws IOException {
        List<Path> segments = new ArrayList<>();
        try (var stream = Files.newDirectoryStream(directory, SEGMENT_PREFIX + "*" + SEGMENT_SUFFIX)) {
            for (Path path : stream) {
                segments.add(path);
            }
        }
        segments.sort(Comparator.comparingLong(WriteAheadLog::sequenceOf));
        return segments;
    }

    private Path segmentPath(long baseSequence) {
        return directory.resolve(String.format("%s%020d%s", SEGMENT_PREFIX, baseSequence, SEGMENT_SUFFIX));
    }

    private static long sequenceOf(Path path) {
        String name = path.getFileName().toString();
        String digits = name.substring(SEGMENT_PREFIX.length(), name.length() - SEGMENT_SUFFIX.length());
        return Long.parseLong(digits);
    }

    /** Segment files in append order. Exposed for tests and for administrative inspection. */
    public synchronized List<Path> segmentFiles() throws IOException {
        return listSegments();
    }

    /**
     * Releases the log's file handle without forcing and without writing anything further, leaving
     * on disk exactly what a process kill would leave.
     *
     * <p>Exists so that recovery can be tested against a log that was never shut down cleanly,
     * which is the only case where recovery actually has work to do. It is not part of the normal
     * lifecycle: use {@link #close()} to stop a log properly.
     */
    public synchronized void closeAbruptly() throws IOException {
        if (flusher != null) {
            flusher.shutdownNow();
        }
        if (active != null) {
            active.close();
            active = null;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (flusher != null) {
            flusher.shutdownNow();
        }
        if (active != null) {
            // Always force on a clean shutdown, whatever the policy: an orderly stop should never
            // be the reason a message goes missing.
            active.force();
            active.close();
            active = null;
        }
    }
}
