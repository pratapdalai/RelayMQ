package com.relaymq.core.wal;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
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

    /** How long {@link #close} waits for the committer to finish its last force. */
    private static final long COMMITTER_STOP_MILLIS = 5_000;

    private static final String SEGMENT_PREFIX = "log-";
    private static final String SEGMENT_SUFFIX = ".seg";

    private final Path directory;
    private final Config config;
    private final int formatVersion;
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

    /**
     * Held across an {@code fsync}, and by anything that replaces or closes {@link #active}.
     *
     * <p>Separate from this object's own monitor on purpose, and it is what makes group commit
     * possible: a thread forcing the disk holds <em>this</em>, not the append monitor, so other
     * producers go on appending while it waits. One force then covers every record they added, and
     * they find on arrival that there is nothing left to do.
     *
     * <p>The order is always append monitor first, then this one. {@link #startNewSegment},
     * {@link #truncateFrom} and {@link #close} take both, in that order; {@link #syncThrough} takes
     * only this one, reading what it needs from volatile fields. Nothing takes the append monitor
     * while holding this, so the two cannot deadlock.
     */
    private final Object forceLock = new Object();

    /**
     * Upper bounds of the fsync-latency histogram, in nanoseconds.
     *
     * <p>Chosen to straddle the three disks this is likely to meet: an NVMe device forces in tens of
     * microseconds, a consumer SSD in a few hundred, and a spinning disk or a network volume in
     * milliseconds to tens of milliseconds. Buckets above that exist to make a stall visible rather
     * than to measure it precisely -- past a second the useful question is no longer "how slow" but
     * "how many".
     */
    private static final long[] FORCE_BUCKET_UPPER_NANOS = {
            100_000L, 250_000L, 500_000L, 1_000_000L, 2_500_000L, 5_000_000L, 10_000_000L,
            25_000_000L, 50_000_000L, 100_000_000L, 250_000_000L, 500_000_000L, 1_000_000_000L,
    };

    private final java.util.concurrent.atomic.AtomicLong forceNanos =
            new java.util.concurrent.atomic.AtomicLong();

    private final java.util.concurrent.atomic.AtomicLongArray forceBuckets =
            new java.util.concurrent.atomic.AtomicLongArray(FORCE_BUCKET_UPPER_NANOS.length + 1);

    private final java.util.concurrent.atomic.AtomicLong forceCount =
            new java.util.concurrent.atomic.AtomicLong();

    /**
     * The first sequence <em>not</em> known to be on stable storage: every record below this has
     * been forced. Read without a lock, so that a producer whose record is already covered by
     * somebody else's force returns without taking anything at all.
     */
    private volatile long forcedBefore;

    /**
     * Whether a thread is at the disk right now. Guarded by {@link #forceLock}, which that thread
     * releases while it forces, so this is what keeps a second forcer -- or a roll, or a close --
     * out of the way in the meantime.
     */
    private boolean forcing;

    /**
     * Producers waiting to be told their record is on the disk, by the sequence each is waiting for.
     *
     * <p>The alternative to {@link #syncThrough}, which waits by blocking. A put that blocks holds
     * a broker thread for the whole of its force, so write concurrency is the size of the broker
     * pool rather than the number of clients; a put that registers here holds nothing, and is called
     * back when the force that covers it lands. See {@link #awaitDurable}.
     *
     * <p>Guarded by {@link #waiterLock}, which is taken <em>after</em> {@link #forceLock} where both
     * are needed, and never while holding the append monitor. Callbacks run with it released,
     * because a callback that took it again -- by registering another wait, say -- would deadlock,
     * and because what a callback does is the caller's business and may be slow.
     */
    private final NavigableMap<Long, List<Consumer<Throwable>>> durabilityWaiters = new TreeMap<>();

    /** Guards {@link #durabilityWaiters} and {@link #committerRunning}; see the field above. */
    private final Object waiterLock = new Object();

    /**
     * The thread that forces on behalf of registered waiters, or null when nothing registers.
     *
     * <p>It exists because a registered waiter has, by definition, no thread of its own at the disk:
     * if every producer registered and returned, nobody would be left to force. It does not replace
     * {@link #syncThrough} -- a blocking producer still forces for itself, and both paths serialise
     * through {@link #forceLock}, so whichever arrives first forces and the other finds the work
     * done. The committer calls {@code syncThrough} too, rather than forcing directly, so there is
     * exactly one piece of code that decides when and what to force.
     */
    private Thread committer;

    /**
     * Cleared to stop {@link #committer}. It is stopped by this flag and a notify, never by an
     * interrupt: a Java {@code FileChannel} is interruptible, and interrupting a thread inside a
     * force would close the log's channel for good.
     */
    private boolean committerRunning;

    // Volatile because syncThrough reads both without the append monitor; see the ordering note
    // there for why it must read nextSequence before active, and never the other way round.
    private volatile LogSegment active;
    private volatile long nextSequence;
    private boolean recovered;

    private WriteAheadLog(Path directory, Config config, int formatVersion,
                          ScheduledExecutorService flusher) {
        this.directory = directory;
        this.config = config;
        this.formatVersion = formatVersion;
        this.flusher = flusher;
    }

    /** Registers the listener told when the log grows; see {@link #appendListener}. */
    public void onAppend(LongConsumer listener) {
        this.appendListener = Objects.requireNonNull(listener, "listener");
    }

    /** The format this log writes, which is also the newest it can read. */
    public int formatVersion() {
        return formatVersion;
    }

    /** Opens, or creates, a log directory. The caller must then call {@link #recover}. */
    public static WriteAheadLog open(Path directory, Config config) throws IOException {
        return open(directory, config, LogSegment.FORMAT_VERSION);
    }

    /**
     * Opens a log as a build writing {@code formatVersion} would.
     *
     * <p>A parameter for the reason {@link LogSegment#createOrOpen(Path, long, int)} has one: so
     * that a test can be two releases in turn over the same directory. Outside tests it is always
     * {@link LogSegment#FORMAT_VERSION}.
     */
    public static WriteAheadLog open(Path directory, Config config, int formatVersion)
            throws IOException {
        Files.createDirectories(directory);
        ScheduledExecutorService flusher = null;
        if (config.syncPolicy() == SyncPolicy.INTERVAL) {
            flusher = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "relaymq-wal-flush");
                thread.setDaemon(true);
                return thread;
            });
        }
        WriteAheadLog log = new WriteAheadLog(directory, config, formatVersion, flusher);
        if (flusher != null) {
            long period = config.flushIntervalMillis();
            flusher.scheduleAtFixedRate(log::flushQuietly, period, period, TimeUnit.MILLISECONDS);
        }
        if (config.syncPolicy() == SyncPolicy.ALWAYS) {
            // Only under ALWAYS: it is the only policy that forces on the write path, so under the
            // others there is nothing for this thread to do and no reason to have it.
            log.startCommitter();
        }
        return log;
    }

    /** Starts the thread that forces for registered waiters; see {@link #committer}. */
    private void startCommitter() {
        synchronized (waiterLock) {
            committerRunning = true;
            committer = new Thread(this::commitLoop, "relaymq-wal-commit");
            committer.setDaemon(true);
            committer.start();
        }
    }

    /**
     * Stops the committer and tells every waiter still registered that it cannot be confirmed.
     *
     * <p>By flag and notify, never by interrupt. The thread may be inside a force, and a Java
     * {@code FileChannel} is interruptible: interrupting it there would close the log's channel and
     * turn an orderly shutdown into a corrupt one. Joined with a bound rather than forever, so a
     * force that will not come back cannot hang a shutdown.
     */
    private void stopCommitter() {
        Thread thread;
        synchronized (waiterLock) {
            committerRunning = false;
            waiterLock.notifyAll();
            thread = committer;
            committer = null;
        }
        if (thread != null && thread != Thread.currentThread()) {
            try {
                thread.join(COMMITTER_STOP_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        // For a waiter that registered before this close and had not been released when the
        // committer stopped. No test reaches it: a registered waiter is forced for within
        // microseconds, and QueueManager.close drains its writes before closing the log, so in the
        // ordinary path there is nothing here to fail. It is kept for the paths that do not drain --
        // closeAbruptly, and a force that failed -- where the alternative is a producer whose future
        // is never completed at all.
        failAllWaiters(new IOException("the log was closed before this record could be confirmed "
                + "durable; it may or may not be on the disk"));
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

        // Every header before any record. Replaying a segment can change it -- a torn final frame
        // is truncated away -- and a directory this build is about to refuse, because a newer
        // release has written to it, has to be refused exactly as it was found. The newer segments
        // are the last ones, so without this pass the refusal would come after every older segment
        // had already been replayed.
        for (Path path : segments) {
            LogSegment.createOrOpen(path, sequenceOf(path), formatVersion).close();
        }

        if (segments.isEmpty()) {
            active = LogSegment.createOrOpen(segmentPath(0), 0, formatVersion);
            nextSequence = 0;
        } else {
            // Every segment but the last is replayed and closed; the last stays open for appends.
            for (int i = 0; i < segments.size(); i++) {
                Path path = segments.get(i);
                long base = sequenceOf(path);
                LogSegment segment = LogSegment.createOrOpen(path, base, formatVersion);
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
        // Everything replayed came off the disk, so it is on the disk. A force before the first
        // append would otherwise be issued for records that never needed one.
        forcedBefore = nextSequence;
        recovered = true;
        return records;
    }

    /**
     * Where a record sits in the log, which is enough to read it back without scanning for it.
     *
     * <p>The sequence alone is not. Finding a record by sequence means walking a segment's frames
     * from its header, counting, which is the right way to ship a run of records to a replica and
     * the wrong way to fetch one message's body on a delivery. With the offset the read is one
     * positional read of a known length.
     *
     * <p>The segment is named rather than looked up. Mapping a sequence to a segment means listing
     * the directory, which is a reasonable price once per replica fetch and an unreasonable one per
     * delivery. The writer knows which segment it wrote to, so it says.
     *
     * <p>An offset stays valid for as long as the record does. A segment is pruned whole and is
     * truncated only from its tail, so nothing ever moves a surviving record: the only way to
     * invalidate one of these is to delete the segment under it, which is what the queue manager's
     * pins exist to prevent.
     *
     * @param sequence    the sequence number assigned to the record
     * @param segmentBase the first sequence number in the segment holding it, which names the file
     * @param offset      the byte offset of the record's frame within that segment
     * @param length      the length of the record's payload, excluding the frame prefix
     */
    public record Location(long sequence, long segmentBase, long offset, int length) {

        public Location {
            if (sequence < 0) {
                throw new IllegalArgumentException("sequence must not be negative, got " + sequence);
            }
            if (segmentBase < 0 || segmentBase > sequence) {
                throw new IllegalArgumentException("a segment based at " + segmentBase
                        + " cannot hold sequence " + sequence);
            }
            if (offset < 0) {
                throw new IllegalArgumentException("offset must not be negative, got " + offset);
            }
            if (length <= 0) {
                throw new IllegalArgumentException("length must be positive, got " + length);
            }
        }
    }

    /**
     * Appends one record. It is in the page cache on return, and durable only once {@link #sync}
     * has been called under a policy that forces.
     *
     * @return the sequence number assigned to the record
     */
    public synchronized long append(LogRecord record) throws IOException {
        return appendLocating(record).sequence();
    }

    /**
     * Appends one record and says where it went, for a caller that will read it back.
     *
     * <p>The same append; only the answer is fuller. {@link #append} is the whole story for a record
     * nobody will fetch again, which is most of them.
     */
    public synchronized Location appendLocating(LogRecord record) throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        startNewSegmentIfNeeded();
        byte[] encoded = RecordCodec.encode(record);
        // The buffer first, the sequence second, and not the other way round. A forcing thread reads
        // nextSequence to decide what its force will have made durable, without holding this
        // monitor; raising it before the bytes are in the buffer would let that thread credit a
        // record it had not written. The reverse order is merely conservative: a record already
        // buffered but not yet counted is written and forced, just not yet reported as such.
        long segmentBase = active.baseSequence();
        long offset = active.append(encoded);
        flushIfNotForcing();
        long assigned = nextSequence++;
        appendListener.accept(nextSequence);
        return new Location(assigned, segmentBase, offset, encoded.length);
    }

    /**
     * Makes every preceding {@link #append} durable, according to the configured policy.
     *
     * <p>Under {@link SyncPolicy#ALWAYS} this forces and does not return until the data is on
     * stable storage. Under {@link SyncPolicy#INTERVAL} the background flusher is relied on, so
     * this returns without forcing. Under {@link SyncPolicy#NEVER} it does nothing.
     *
     * <p>Prefer {@link #syncThrough} on the write path: this one must be called holding nothing
     * that a concurrent producer needs, or there is no group to commit.
     */
    public void sync() throws IOException {
        syncThrough(nextSequence - 1);
    }

    /**
     * Makes the record at {@code sequence}, and everything before it, durable.
     *
     * <h2>Group commit</h2>
     *
     * <p>An {@code fsync} is per file, not per record: one force makes every preceding append
     * durable, so a hundred producers need one force between them rather than a hundred. This is
     * where that is collected. The caller must hold no lock a concurrent producer needs — the
     * queue manager releases its own before calling — because the group being committed is exactly
     * the records appended <em>while this thread is inside the force</em>.
     *
     * <p>Three steps, in this order:
     *
     * <ol>
     *   <li>An unsynchronised read of {@link #forcedBefore}. A producer whose record somebody else
     *       has already forced returns here, having taken no lock and done no I/O. Under load this
     *       is the common case, and it is the whole win.
     *   <li>The same check again under {@link #forceLock}, since the force it was waiting behind
     *       has by then finished and may well have covered it.
     *   <li>Otherwise force, and credit every record appended before the force began.
     * </ol>
     *
     * <p><strong>Read {@code nextSequence} before {@code active}, never the other way round.</strong>
     * Both are read without the append monitor, so a segment roll can land between the two reads.
     * Taking the sequence first means the target is at worst stale: a roll after that read has
     * already forced and closed the segment holding every record up to it, so the target is durable
     * whichever segment is then forced. Taking the segment first would allow the opposite — an old
     * segment paired with a target that includes records in the new one — and would credit records
     * that are not on disk. That is the kind of bug whose symptom is a message missing after a power
     * cut, months later, on the one restart that mattered.
     */
    public void syncThrough(long sequence) throws IOException {
        propagateFlusherFailure();
        if (config.syncPolicy() != SyncPolicy.ALWAYS) {
            // INTERVAL leaves it to the background flusher, NEVER to the operating system. Both are
            // the operator's stated choice, made at start-up, and neither forces here.
            return;
        }
        if (forcedBefore > sequence) {
            return;
        }

        long target;
        LogSegment segment;
        synchronized (forceLock) {
            while (true) {
                if (forcedBefore > sequence) {
                    // Somebody else's force covered this record while this thread was waiting for it.
                    // This is the common case under load, and the one that makes the whole thing pay.
                    return;
                }
                if (!forcing) {
                    break;
                }
                try {
                    forceLock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted while waiting for the log to be forced", e);
                }
            }
            target = nextSequence;
            segment = active;
            if (segment == null) {
                throw new IOException("the log is closed");
            }
            forcing = true;
        }

        boolean forced = false;
        try {
            // Outside the monitor, and that is the point. Holding it across the fsync put every
            // other producer on the monitor's entry queue, where a thread cannot re-read
            // forcedBefore and cannot be overtaken by the force that would cover it -- so each force
            // collected exactly one record while seven threads waited behind it for a millisecond
            // each. Measured, before and after: a group of 1.2 records became a group of dozens.
            forceAndRecord(segment);
            forced = true;
        } finally {
            synchronized (forceLock) {
                if (forced && target > forcedBefore) {
                    forcedBefore = target;
                }
                forcing = false;
                forceLock.notifyAll();
            }
        }
    }

    /**
     * Asks to be told when the record at {@code sequence} is on stable storage, without waiting.
     *
     * <p>The non-blocking counterpart to {@link #syncThrough}. A producer calls this and returns its
     * thread; {@code onSettled} is invoked later with {@code null} if the record is durable, or with
     * the failure if the force did not succeed. Exactly one of those happens, exactly once.
     *
     * <p>The callback may run <em>on the calling thread, before this method returns</em>: that is
     * what happens when the record is already durable, which under load is the common case and the
     * whole point of group commit. A caller that cannot cope with being called back inline must say
     * so by handing the work to an executor itself. The callback must not block: it runs either on
     * the caller's thread or on the committer, and a committer stuck in a callback is a broker whose
     * writes have stopped going to the disk.
     *
     * <p>Under any policy but {@link SyncPolicy#ALWAYS} this settles immediately, exactly as
     * {@code syncThrough} returns immediately: the operator chose at start-up to let the background
     * flusher or the operating system decide, and this method does not override that choice.
     */
    /**
     * Whether the record at {@code sequence} needs no force before it may be acted on.
     *
     * <p>True when a force has already covered it -- under load, the common case -- and true under
     * every policy but {@link SyncPolicy#ALWAYS}, which do not force on the write path at all. It
     * lets a caller skip handing its work to another thread when there is nothing to wait for.
     *
     * <p>A false answer can be stale the instant it is given, which costs a registration that is
     * then satisfied at once. A true answer cannot: records do not become undurable.
     */
    public boolean isDurable(long sequence) {
        return config.syncPolicy() != SyncPolicy.ALWAYS || forcedBefore > sequence;
    }

    public void awaitDurable(long sequence, Consumer<Throwable> onSettled) {
        Objects.requireNonNull(onSettled, "onSettled");
        IOException failed = flusherFailure.get();
        if (failed != null) {
            onSettled.accept(failed);
            return;
        }
        if (config.syncPolicy() != SyncPolicy.ALWAYS || forcedBefore > sequence) {
            onSettled.accept(null);
            return;
        }

        synchronized (waiterLock) {
            if (!committerRunning) {
                // Closed, or closing. Reported rather than registered: a waiter added now would
                // never be called back, and a producer waiting forever is worse than one told no.
                onSettled.accept(new IOException("the log is closed, so this record cannot be "
                        + "confirmed durable; it may or may not be on the disk"));
                return;
            }
            // Re-checked under the monitor, because a force may have landed since the
            // unsynchronised read above. This is a saved force rather than a correctness check: a
            // waiter registered just after the force that already covered it would be released by
            // the committer's next pass anyway, having cost a force nobody needed. No test catches
            // its removal, and none should -- the behaviour is identical and only the disk notices.
            if (forcedBefore > sequence) {
                onSettled.accept(null);
                return;
            }
            durabilityWaiters.computeIfAbsent(sequence, ignored -> new ArrayList<>(4)).add(onSettled);
            waiterLock.notifyAll();
        }
    }

    /** How many producers are waiting to be told their record is durable. */
    public int durabilityWaiterCount() {
        synchronized (waiterLock) {
            int count = 0;
            for (List<Consumer<Throwable>> waiters : durabilityWaiters.values()) {
                count += waiters.size();
            }
            return count;
        }
    }

    /**
     * Forces on behalf of registered waiters until the log is closed.
     *
     * <p>One force per pass, through the highest sequence anybody is waiting for, so a pass that
     * takes a millisecond covers every record appended during it. The thread then releases what the
     * force covered and looks again; records appended while it was at the disk are already waiting,
     * so they go out in the next pass without anybody asking twice.
     */
    private void commitLoop() {
        while (true) {
            long target;
            synchronized (waiterLock) {
                while (committerRunning && durabilityWaiters.isEmpty()) {
                    try {
                        waiterLock.wait();
                    } catch (InterruptedException e) {
                        // Never interrupted on purpose; see the committerRunning field. Swallowed
                        // rather than acted on, because this thread may be inside a force and
                        // letting the interrupt stand would close the channel.
                        Thread.interrupted();
                    }
                }
                if (!committerRunning) {
                    return;
                }
                target = durabilityWaiters.lastKey();
            }

            try {
                syncThrough(target);
                releaseDurable();
            } catch (IOException | RuntimeException e) {
                // The force failed, so what is on the disk is unknown. Every waiter is told, not
                // just the ones this pass was aiming at: a producer that is not told cannot undo
                // its write, and a message left pinned in memory that recovery will not produce is
                // the one outcome worse than a refused put.
                failAllWaiters(e);
            }
        }
    }

    /** Calls back every waiter the log has now forced past. */
    private void releaseDurable() {
        List<Consumer<Throwable>> settled = new ArrayList<>();
        synchronized (waiterLock) {
            long durableBefore = forcedBefore;
            // headMap is exclusive of durableBefore, and forcedBefore is the first sequence NOT
            // known to be on the disk, so this is exactly the set that is durable: a waiter for
            // forcedBefore itself is still waiting.
            NavigableMap<Long, List<Consumer<Throwable>>> covered =
                    durabilityWaiters.headMap(durableBefore, false);
            for (List<Consumer<Throwable>> waiters : covered.values()) {
                settled.addAll(waiters);
            }
            covered.clear();
        }
        // Outside the monitor: a callback is the caller's code, and holding the lock across it
        // would let it stall every other producer trying to register.
        for (Consumer<Throwable> waiter : settled) {
            notifyQuietly(waiter, null);
        }
    }

    /** Tells every waiter the force failed, so each can undo its own write. */
    private void failAllWaiters(Throwable failure) {
        List<Consumer<Throwable>> settled = new ArrayList<>();
        synchronized (waiterLock) {
            for (List<Consumer<Throwable>> waiters : durabilityWaiters.values()) {
                settled.addAll(waiters);
            }
            durabilityWaiters.clear();
        }
        for (Consumer<Throwable> waiter : settled) {
            notifyQuietly(waiter, failure);
        }
    }

    /**
     * Calls one waiter back, absorbing anything it throws.
     *
     * <p>A callback that fails must not take the committer down with it, or one broken producer
     * would stop every other producer's writes reaching the disk.
     */
    private void notifyQuietly(Consumer<Throwable> waiter, Throwable outcome) {
        try {
            waiter.accept(outcome);
        } catch (RuntimeException | Error e) {
            LOG.log(Level.ERROR, "a durability callback threw; the log is unaffected", e);
        }
    }

    /**
     * Waits for any force in flight to finish. Must be called holding {@link #forceLock}, which it
     * keeps on return, so that no new force can begin until the caller is done.
     *
     * <p>For the operations that replace or close the segment being forced: a roll, a truncation, a
     * close. {@link #syncThrough} forces with the monitor released, so holding it is not by itself
     * enough to know the disk is idle.
     */
    private void awaitNoForce() throws IOException {
        while (forcing) {
            try {
                forceLock.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while waiting for the log to be forced", e);
            }
        }
    }

    /**
     * Reads every record still in the log, with where each one sits, without re-opening anything.
     *
     * <p>For a caller that has to rebuild its state from the log after the log has already been
     * recovered: a follower repairing divergence has truncated records away and has to start again
     * from what is left. {@link #recover} cannot serve that, deliberately -- it runs once, because
     * running it twice would mean replaying records into a log that has been written to since.
     *
     * <p>The locations are the real ones, so a caller that leaves message bodies in the log can
     * rebuild its index from this as it would from recovery.
     *
     * @return the number of records replayed
     */
    public synchronized long replayAll(LogSegment.RecordVisitor visitor) throws IOException {
        requireRecovered();
        active.flush();
        long records = 0;
        for (Path path : listSegments()) {
            long base = sequenceOf(path);
            if (base == active.baseSequence()) {
                records += active.replay(visitor);
            } else {
                try (LogSegment segment = LogSegment.createOrOpen(path, base, formatVersion)) {
                    records += segment.replay(visitor);
                }
            }
        }
        return records;
    }

    /**
     * Hands buffered records to the operating system without forcing the disk.
     *
     * <p>For a record whose caller will not force it: a put or an acknowledgement inside a
     * transaction, which is logged now and made durable by the commit. Before this log buffered,
     * every append reached the operating system, and {@link LogSegment#pending} would otherwise have
     * changed that — a transaction killed before it committed would leave no trace on the disk at
     * all, so recovery could not report having discarded it. The transaction is discarded either
     * way, which is the guarantee; being able to say so afterwards is worth one write.
     *
     * <p>It also bounds the buffer. Without it a transaction holding ten thousand puts would hold
     * ten thousand frames in the heap until it committed.
     */
    public void flush() throws IOException {
        propagateFlusherFailure();
        synchronized (forceLock) {
            awaitNoForce();
            LogSegment segment = active;
            if (segment != null) {
                segment.flush();
            }
        }
    }

    /**
     * How many times this log has forced the disk. Divided into the number of records appended, it
     * is the group-commit batch size -- the one number that says whether the collecting is working.
     */
    public long forceCount() {
        return forceCount.get();
    }

    /**
     * Forces one segment, timing it and counting it.
     *
     * <p>The single place a durability force happens, so the count and the latency cannot disagree
     * about what was measured. Every caller already holds {@code forceLock}, or has claimed the
     * force with the {@code forcing} flag, so the segment cannot be swapped underneath this.
     *
     * <p>Housekeeping forces -- rolling a segment, truncating, closing -- go straight to
     * {@code LogSegment.force()} and are deliberately not counted here. They are not latency any
     * writer waits on, and folding them in would spoil the one ratio {@code forceCount} exists for:
     * records appended per force, which is the group-commit batch size.
     */
    private void forceAndRecord(LogSegment segment) throws IOException {
        long started = System.nanoTime();
        segment.force();
        long elapsed = System.nanoTime() - started;
        if (elapsed < 0) {
            // nanoTime is monotonic per the specification, but a zero reading costs nothing to
            // tolerate and a negative one would corrupt the sum for the life of the process.
            elapsed = 0;
        }
        forceCount.incrementAndGet();
        forceNanos.addAndGet(elapsed);
        int bucket = FORCE_BUCKET_UPPER_NANOS.length;
        for (int i = 0; i < FORCE_BUCKET_UPPER_NANOS.length; i++) {
            if (elapsed <= FORCE_BUCKET_UPPER_NANOS[i]) {
                bucket = i;
                break;
            }
        }
        forceBuckets.incrementAndGet(bucket);
    }

    /**
     * How long this log has spent inside {@code fsync}, as a count, a total and a histogram.
     *
     * <p>A histogram rather than an average, because an average fsync time is close to useless: the
     * number that wakes somebody is the tail, and a disk that answers in 200 microseconds nine
     * hundred times and in two seconds once has an excellent average and a serious problem.
     *
     * @param count       how many durability forces have happened
     * @param totalNanos  how long they took in total
     * @param bucketUpperNanos the inclusive upper bound of each finite bucket
     * @param bucketCounts how many forces fell in each bucket, the last being everything above the
     *                     highest bound; not cumulative
     */
    public record ForceStats(long count, long totalNanos, long[] bucketUpperNanos,
                             long[] bucketCounts) {

        public ForceStats {
            bucketUpperNanos = bucketUpperNanos.clone();
            bucketCounts = bucketCounts.clone();
        }

        @Override
        public long[] bucketUpperNanos() {
            return bucketUpperNanos.clone();
        }

        @Override
        public long[] bucketCounts() {
            return bucketCounts.clone();
        }
    }

    /** A snapshot of the fsync timings; see {@link ForceStats}. */
    public ForceStats forceStats() {
        long[] counts = new long[forceBuckets.length()];
        for (int i = 0; i < counts.length; i++) {
            counts[i] = forceBuckets.get(i);
        }
        return new ForceStats(forceCount.get(), forceNanos.get(), FORCE_BUCKET_UPPER_NANOS, counts);
    }

    /** Whether every record appended so far is on stable storage. Visible for tests. */
    public boolean isFullyForced() {
        return forcedBefore >= nextSequence;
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
        return appendEncodedLocating(encoded).sequence();
    }

    /**
     * Appends an already-encoded record and says where it went.
     *
     * <p>The follower's counterpart to {@link #appendLocating}: a replica's messages live in its
     * own log at its own offsets, so it has to learn them as it writes rather than be told them by
     * the leader.
     */
    public synchronized Location appendEncodedLocating(byte[] encoded) throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        if (encoded.length == 0) {
            throw new IllegalArgumentException("an encoded record cannot be empty");
        }
        startNewSegmentIfNeeded();
        long segmentBase = active.baseSequence();
        // Buffer before sequence; see append(LogRecord) for why that order matters.
        long offset = active.append(encoded);
        flushIfNotForcing();
        long assigned = nextSequence++;
        appendListener.accept(nextSequence);
        return new Location(assigned, segmentBase, offset, encoded.length);
    }

    /**
     * Reads back the one record at {@code location}.
     *
     * <p>One positional read of a known length, which is what lets a message's body live in the log
     * rather than in the heap: the record is already there, written once and pinned for as long as
     * the message is undelivered, so a second copy in memory buys nothing but a bound on how deep a
     * queue may get.
     *
     * <p>The checksum is verified, as it is on every other path that reads this file. A body fetched
     * on delivery is exactly where bit rot would otherwise go unnoticed -- recovery read this frame
     * once, at startup, and would not look at it again.
     *
     * @throws CorruptLogException if the frame at that offset is not the record that was written
     *                             there, which means the file has been damaged or the location is
     *                             not one this log issued
     */
    public byte[] readEncodedAt(Location location) throws IOException {
        Objects.requireNonNull(location, "location");
        Path path;
        synchronized (this) {
            requireRecovered();
            // The record may still be in the active segment's buffer, which a reader on another
            // channel cannot see. Flushed rather than forced: this is a read for the broker's own
            // use on the same machine, and the page cache serves it. Durability is sync's business.
            if (location.segmentBase() == active.baseSequence()) {
                active.flush();
            }
            path = segmentPath(location.segmentBase());
        }
        // Outside the monitor: the read is a file operation on a segment that cannot move, and
        // holding the log's lock across it would put every delivery behind every append.
        return LogSegment.readEncodedAt(path, location.offset(), location.length());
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
        if (sequenceOf(segments.get(0)) > fromSequence) {
            // Pruned away since the caller looked. Nothing, and not the oldest records there are: a
            // replica files what it is sent under the sequence it asked for.
            return List.of();
        }
        List<byte[]> records = new ArrayList<>(Math.min(maxRecords, 256));
        int bytes = 0;
        long next = fromSequence;

        for (int i = 0; i < segments.size() && records.size() < maxRecords && bytes < maxBytes; i++) {
            Path path = segments.get(i);
            long base = sequenceOf(path);
            // Skip segments that end before what was asked for. The next segment's base is one past
            // this one's last record, so a later base at or below fromSequence means skip.
            if (i + 1 < segments.size() && sequenceOf(segments.get(i + 1)) <= fromSequence) {
                continue;
            }
            if (base == active.baseSequence()) {
                forceForReading();
            }
            List<byte[]> fromSegment = LogSegment.readEncodedFrom(path, base, next,
                    maxRecords - records.size(), maxBytes - bytes, records.isEmpty());
            for (byte[] record : fromSegment) {
                records.add(record);
                bytes += record.length;
            }
            next += fromSegment.size();
            if (i + 1 < segments.size() && sequenceOf(segments.get(i + 1)) != next) {
                // Stopped short of this segment's end, by a record too large for the room left. The
                // next segment may begin with one that would fit, and it must not go: a replica
                // numbers what it is sent by counting, so a batch with a gap in it is filed under
                // the wrong sequences.
                break;
            }
        }
        return records;
    }

    /**
     * Makes everything appended so far durable before a replica is shown it, whatever the policy.
     *
     * <p>A leader that shipped a record and then lost it in a crash would come back and give its
     * sequence number to a different one, and the replica would hold a history nobody else has.
     *
     * <p>Under the force lock, and after any force in flight. That one has taken what was in the
     * segment's buffer and may still be writing it, so a force from here would find the buffer empty,
     * cover nothing, and credit records that are in neither the file nor the buffer. Their producers
     * would be told that a message was safe before it had been written down.
     */
    private void forceForReading() throws IOException {
        if (forcedBefore >= nextSequence) {
            return;
        }
        synchronized (forceLock) {
            awaitNoForce();
            if (forcedBefore < nextSequence) {
                forceAndRecord(active);
                forcedBefore = nextSequence;
            }
        }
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

        // Closed first so that every file is touched the same way, and reopened at the end. Under
        // the force lock because a producer may be inside an fsync on the segment being replaced.
        long removed = 0;
        synchronized (forceLock) {
            awaitNoForce();
            active.force();
            active.close();
            active = null;

            Path survivor = segments.get(0);
            long survivorBase = oldestBase;

            // Newest first, so an interrupted truncation leaves a prefix with no holes in it. Removing
            // an older segment first would leave a gap with live records beyond it, and recovery would
            // replay what came after the gap as though nothing were missing.
            for (int i = segments.size() - 1; i >= 0; i--) {
                Path path = segments.get(i);
                long base = sequenceOf(path);
                if (base >= sequence && i > 0) {
                    try (LogSegment doomed = LogSegment.createOrOpen(path, base, formatVersion)) {
                        removed += doomed.countRecords();
                    }
                    Files.delete(path);
                    continue;
                }
                survivor = path;
                survivorBase = base;
                try (LogSegment segment = LogSegment.createOrOpen(path, base, formatVersion)) {
                    removed += segment.truncateFromSequence(sequence);
                    segment.force();
                }
                break;
            }

            active = LogSegment.createOrOpen(survivor, survivorBase, formatVersion);
            // Counted from the file rather than assumed, so that nextSequence describes what is actually
            // on disk even if the truncation did not land where it was asked to.
            long surviving = active.replay((ignoredLocation, ignoredRecord) -> { });
            nextSequence = survivorBase + surviving;
            // The surviving records were read back off the disk and the truncation was forced, so the
            // whole of what is left is durable. Lowered as well as raised: a truncation moves the end of
            // the log backwards, and a forced mark above it would claim records that no longer exist.
            forcedBefore = nextSequence;
        }

        LOG.log(Level.WARNING, "truncated {0} record(s); this log now ends at sequence {1}",
                removed, nextSequence);
        return removed;
    }

    /**
     * Throws the whole log away and starts a fresh, empty one numbered from {@code baseSequence}.
     *
     * <p>The last resort, and the one thing {@link #truncateFrom} cannot do. Truncation repairs a
     * log that is still a prefix of the leader's; this is for a log that is not, and cannot be made
     * into one, because the records that would have to survive the cut were pruned away on one side
     * or the other. There is nothing to salvage, so nothing is salvaged.
     *
     * <p>Numbered from {@code baseSequence} rather than from zero, which is the whole trick: the
     * caller then fetches the leader's surviving records into it and they land under the sequence
     * numbers the leader filed them under. A log that begins above zero is not a new idea here --
     * pruning already produces one -- so recovery, replay and the agreement check all handle it
     * already.
     *
     * <p>Not a prune and not a truncation: both of those keep a prefix of the log, and both are
     * ordered oldest-first or newest-first to guarantee that an interruption still leaves a prefix
     * with no holes. That guarantee is meaningless here, because the whole point is that nothing is
     * being kept. An interrupted reset leaves some subset of the old segments on disk, which is why
     * the fresh segment is created last and every old file is removed first: a crash part-way
     * through leaves a log that still recovers, and the caller resets it again.
     *
     * @param baseSequence the sequence the first record appended afterwards will be given
     * @return how many records were discarded
     */
    public synchronized long resetTo(long baseSequence) throws IOException {
        requireRecovered();
        propagateFlusherFailure();
        if (baseSequence < 0) {
            throw new IllegalArgumentException("cannot reset to a negative sequence: " + baseSequence);
        }

        long discarded = 0;
        synchronized (forceLock) {
            awaitNoForce();
            // Not forced. Every record here is being deleted, and forcing them to the disk first
            // would be writing data down in order to unlink it.
            active.close();
            active = null;

            for (Path path : listSegments()) {
                long base = sequenceOf(path);
                try (LogSegment doomed = LogSegment.createOrOpen(path, base, formatVersion)) {
                    discarded += doomed.countRecords();
                } catch (IOException e) {
                    // A segment too damaged to count is still a segment to delete. The count is for
                    // the log message; the deletion is the operation.
                    LOG.log(Level.WARNING, () -> "could not count the records in " + path
                            + " while resetting the log: " + e.getMessage());
                }
                Files.delete(path);
            }

            active = LogSegment.createOrOpen(
                    segmentPath(baseSequence), baseSequence, formatVersion);
            nextSequence = baseSequence;
            // The log is empty, so everything in it is durable, and the mark has to come back down:
            // left above the new base it would claim records that were just deleted.
            forcedBefore = baseSequence;
        }

        long finalDiscarded = discarded;
        LOG.log(Level.WARNING, () -> "reset the log: discarded " + finalDiscarded
                + " record(s); it now begins at sequence " + baseSequence);
        return discarded;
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

    /**
     * Hands the buffer to the operating system when nothing else will.
     *
     * <p>Under {@link SyncPolicy#ALWAYS} the force path flushes, and buffering until then is the
     * whole point. Under the other two there is no force to collect behind and no concurrent flush
     * to contend with, so an append writes through exactly as it did before the buffer existed —
     * which keeps what a process kill leaves behind the same as it was under those policies.
     */
    private void flushIfNotForcing() throws IOException {
        if (config.syncPolicy() != SyncPolicy.ALWAYS) {
            active.flush();
        }
    }

    /**
     * Called before every append: moves to a new segment if the active one is full, or if it was
     * written by an older build.
     *
     * <p>The second is what lets a newer build read an older log in place. A segment's header says
     * what format its records are in, and an older build decides from the header alone whether it
     * may open the file; a record of this build's appended beneath an older header would be one it
     * opened and then misread. So an older segment is closed as it stands and never grows again.
     *
     * <p>Here, on the way into an append, and not once when the log is recovered, for two reasons.
     * It is the one place every write passes through, so a segment that becomes active later -- a
     * replica truncating its log back into an older segment is how -- is covered without anybody
     * remembering to. And it means a build that opens an older directory and writes nothing leaves
     * it as it found it, still readable by the release that wrote it.
     */
    private void startNewSegmentIfNeeded() throws IOException {
        if (active.sizeBytes() < config.maxSegmentBytes()
                && active.formatVersion() == formatVersion) {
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
        // Under the force lock as well as the append monitor: a producer may be part-way through an
        // fsync on the segment about to be closed, and closing a channel out from under it would
        // fail that force -- or worse, fail it in a way that looked like the disk refusing a write.
        // Taken in this order, append monitor then force lock, which is the order everywhere.
        synchronized (forceLock) {
            awaitNoForce();
            active.force();
            // An empty segment is only ever left behind for its format: one that is merely full
            // holds records, and roll() declines an empty one. The segment that would follow it
            // begins at the same sequence, so it is the same file, and its header is replaced.
            boolean empty = active.isEmpty();
            active.close();
            Path next = segmentPath(nextSequence);
            if (empty) {
                LogSegment.replaceEmpty(next, nextSequence, formatVersion);
            }
            active = LogSegment.createOrOpen(next, nextSequence, formatVersion);
            // Forced immediately above, so everything written so far is on stable storage.
            forcedBefore = nextSequence;
        }
    }

    private void flushQuietly() {
        try {
            synchronized (forceLock) {
                long target = nextSequence;
                LogSegment segment = active;
                if (recovered && segment != null && target > forcedBefore) {
                    // Counted, which it was not before metrics existed. Under INTERVAL this is the
                    // only thing that forces, so a log whose flusher did the work while forceCount
                    // stayed at zero reported a broker doing no fsyncs at all -- and the ratio
                    // forceCount exists for, records per force, read as a division by zero.
                    forceAndRecord(segment);
                    forcedBefore = target;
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
        stopCommitter();
        if (flusher != null) {
            flusher.shutdownNow();
        }
        synchronized (forceLock) {
            // Not awaitNoForce: this is imitating a kill, and a kill interrupts whatever was in
            // flight. A producer inside a force finds the channel shut, which is what it would find.
            if (active != null) {
                // Discarding whatever is buffered: this imitates a process kill, and a kill does not
                // get to write anything out on its way down.
                active.closeDiscardingBuffer();
                active = null;
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        // Before the segment is touched, and before forceLock is taken: the committer must not be
        // at the disk when the channel it is forcing goes away.
        stopCommitter();
        if (flusher != null) {
            flusher.shutdownNow();
        }
        synchronized (forceLock) {
            awaitNoForce();
            if (active != null) {
                // Always force on a clean shutdown, whatever the policy: an orderly stop should
                // never be the reason a message goes missing.
                active.force();
                active.close();
                active = null;
                forcedBefore = nextSequence;
            }
        }
    }
}
