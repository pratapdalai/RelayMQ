package com.infymq.core.wal;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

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

    private LogSegment active;
    private long nextSequence;
    private boolean recovered;
    private boolean dirtySinceForce;

    private WriteAheadLog(Path directory, Config config, ScheduledExecutorService flusher) {
        this.directory = directory;
        this.config = config;
        this.flusher = flusher;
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
        return nextSequence++;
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
        requireRecovered();
        propagateFlusherFailure();

        List<Path> segments = listSegments();
        long activeBase = active.baseSequence();
        int removed = 0;
        long bytes = 0;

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
            long size = Files.size(path);
            Files.delete(path);
            removed++;
            bytes += size;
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
