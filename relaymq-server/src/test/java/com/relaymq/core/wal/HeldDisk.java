package com.relaymq.core.wal;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A disk that keeps the next force waiting until it is told to go on.
 *
 * <p>For what blocks on its own force, a prepare above all, which
 * {@code com.relaymq.server.HeldCommitter} cannot hold. Close it, so that a test which fails in between
 * still lets the broker stop.
 */
public final class HeldDisk implements LogSegment.Disk, AutoCloseable {

    private static final long PATIENCE_SECONDS = 20;

    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    private HeldDisk() {
    }

    public static HeldDisk under(WriteAheadLog log) {
        HeldDisk disk = new HeldDisk();
        log.activeSegment().writeThrough(disk);
        return disk;
    }

    /** Waits until a force has begun, and so is being held. */
    public void awaitReached() throws InterruptedException {
        assertTrue(reached.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "the disk was never asked");
    }

    @Override
    public void force(FileChannel channel) throws IOException {
        reached.countDown();
        try {
            assertTrue(released.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "never released");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        LogSegment.Disk.super.force(channel);
    }

    @Override
    public void close() {
        released.countDown();
    }
}
