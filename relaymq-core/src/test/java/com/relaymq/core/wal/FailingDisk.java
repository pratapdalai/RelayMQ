package com.relaymq.core.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A disk that refuses the next thing it is asked and then works perfectly.
 *
 * <p>Working afterwards is the point. A disk that stays broken cannot lose anything: every write
 * after the first is refused as well, and nobody is told otherwise. It is the one that recovers --
 * a full disk somebody makes room on, a network volume that comes back -- that invites a broker to
 * carry on over the top of what it lost.
 */
public final class FailingDisk implements LogSegment.Disk {

    /** What the refusal says, for an assertion on where a message came from. */
    public static final String REASON = "There is not enough space on the disk";

    private static final long PATIENCE_SECONDS = 20;

    private final boolean failsWrite;
    private final Throwable refusal;
    private final int keptBytes;
    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch released;
    private boolean failed;
    private volatile FileChannel file;

    /** @param refusal what is thrown, or null to hold the disk up and then let it succeed */
    private FailingDisk(boolean failsWrite, int keptBytes, boolean held, Throwable refusal) {
        this.failsWrite = failsWrite;
        this.refusal = refusal;
        this.keptBytes = keptBytes;
        this.released = new CountDownLatch(held ? 1 : 0);
    }

    /** Refuses the next write, having put {@code keptBytes} of it down, as a full disk does. */
    public static FailingDisk refusingAWrite(WriteAheadLog log, int keptBytes) {
        return into(log, new FailingDisk(true, keptBytes, false, new IOException(REASON)));
    }

    /** Takes the next write and fails the force behind it. */
    public static FailingDisk refusingAForce(WriteAheadLog log) {
        return into(log, new FailingDisk(false, 0, false, new IOException(REASON)));
    }

    /** Fails the next force, but not until {@link #release}. */
    public static FailingDisk holdingAForceItWillRefuse(WriteAheadLog log) {
        return into(log, new FailingDisk(false, 0, true, new IOException(REASON)));
    }

    /** Fails the next write, but not until {@link #release}. */
    public static FailingDisk holdingAWriteItWillRefuse(WriteAheadLog log) {
        return into(log, new FailingDisk(true, 0, true, new IOException(REASON)));
    }

    /** Holds the next force until {@link #release}, and then lets it succeed. */
    public static FailingDisk holdingAForce(WriteAheadLog log) {
        return into(log, new FailingDisk(false, 0, true, null));
    }

    /** Has the next write fail as one does when there is no memory to copy it into. */
    public static FailingDisk runningOutOfMemory(WriteAheadLog log) {
        return into(log, new FailingDisk(true, 0, false,
                new OutOfMemoryError("Cannot reserve bytes of direct buffer memory")));
    }

    /** Refuses the first thing recovery writes, when {@code log} comes to it. */
    public static FailingDisk refusingAWriteInRecovery(WriteAheadLog log) {
        FailingDisk disk = new FailingDisk(true, 0, false, new IOException(REASON));
        log.recoverThrough(disk);
        return disk;
    }

    /** Refuses the first force recovery asks for. */
    public static FailingDisk refusingAForceInRecovery(WriteAheadLog log) {
        FailingDisk disk = new FailingDisk(false, 0, false, new IOException(REASON));
        log.recoverThrough(disk);
        return disk;
    }

    /** Whether the file this was last asked to write to or force is still open. */
    public boolean fileIsOpen() {
        return file.isOpen();
    }

    private static FailingDisk into(WriteAheadLog log, FailingDisk disk) {
        log.activeSegment().writeThrough(disk);
        return disk;
    }

    /** Waits until the force to be refused has begun. */
    public void awaitReached() throws InterruptedException {
        assertTrue(reached.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "the disk was never asked");
    }

    public void release() {
        released.countDown();
    }

    @Override
    public void write(FileChannel channel, ByteBuffer frames, long offset) throws IOException {
        file = channel;
        if (failsWrite && failNow()) {
            ByteBuffer kept = frames.duplicate();
            kept.limit(kept.position() + Math.min(keptBytes, kept.remaining()));
            LogSegment.Disk.super.write(channel, kept, offset);
            holdAndRefuse();
        }
        LogSegment.Disk.super.write(channel, frames, offset);
    }

    @Override
    public void force(FileChannel channel) throws IOException {
        file = channel;
        if (!failsWrite && failNow()) {
            holdAndRefuse();
        }
        LogSegment.Disk.super.force(channel);
    }

    private void holdAndRefuse() throws IOException {
        reached.countDown();
        try {
            assertTrue(released.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "never released");
        } catch (InterruptedException e) {
            // Left standing, so that the disk is as unforgiving about it as a real one.
            Thread.currentThread().interrupt();
        }
        if (refusal instanceof IOException e) {
            throw e;
        }
        if (refusal instanceof Error e) {
            throw e;
        }
    }

    private synchronized boolean failNow() {
        if (failed) {
            return false;
        }
        failed = true;
        return true;
    }
}
