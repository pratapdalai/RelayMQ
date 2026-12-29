package com.relaymq.core.wal;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link WriteAheadLog#awaitDurable}, which is how a producer is told its record is on the disk
 * without holding a thread while it gets there.
 *
 * <p>The contract has exactly one dangerous edge, and it is one comparison wide. A force makes
 * durable everything appended <em>before it started</em>; a record appended while it runs is not
 * covered by it. So the waiters a force may release are those strictly below the sequence the force
 * aimed at, and releasing the one <em>at</em> that sequence would tell a producer its bytes were on
 * the disk while they were still in a buffer.
 *
 * <p>Nothing in memory can tell those two apart afterwards, and the window is microseconds wide, so
 * this does not try to catch it with a crash. It checks the invariant itself, on every callback,
 * while several threads append: correct code can never fail this, and code that released a waiter
 * early fails it as soon as the window is hit.
 */
@Timeout(60)
class DurabilityWaitTest {

    @TempDir
    Path directory;

    private WriteAheadLog durableLog() throws IOException {
        WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable());
        log.recover((location, record) -> { });
        return log;
    }

    private static LogRecord.Put record(int i) {
        return new LogRecord.Put(LogRecord.AUTOCOMMIT, i, "ORDERS", (byte) 4, 0, 0, 0,
                Map.of(), ("m" + i).getBytes(StandardCharsets.UTF_8), null, 0);
    }

    @Test
    @DisplayName("a waiter is never told its record is durable before the log says it is")
    void aWaiterIsOnlyToldOnceItIsReallyDurable() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            int threads = 6;
            int each = 400;
            ConcurrentLinkedQueue<String> violations = new ConcurrentLinkedQueue<>();
            AtomicInteger settled = new AtomicInteger();
            CountDownLatch done = new CountDownLatch(threads * each);
            CountDownLatch go = new CountDownLatch(1);
            List<Thread> appenders = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                Thread thread = new Thread(() -> {
                    try {
                        go.await();
                        for (int i = 0; i < each; i++) {
                            long sequence = log.append(record(i));
                            log.awaitDurable(sequence, failure -> {
                                if (failure == null && !log.isDurable(sequence)) {
                                    // The whole test. Being told "durable" while the log itself does
                                    // not consider this record forced is the bug, and it is silent.
                                    violations.add("record " + sequence
                                            + " was reported durable before the log had forced it");
                                }
                                settled.incrementAndGet();
                                done.countDown();
                            });
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }, "appender-" + t);
                thread.start();
                appenders.add(thread);
            }

            go.countDown();
            assertTrue(done.await(45, TimeUnit.SECONDS),
                    "only " + settled.get() + " of " + (threads * each) + " waiters were settled");
            for (Thread thread : appenders) {
                thread.join();
            }

            assertEquals(threads * each, settled.get(), "every waiter must be settled exactly once");
            assertTrue(violations.isEmpty(), () -> violations.size() + " waiter(s) were told too "
                    + "early, first: " + violations.peek());
        }
    }

    @Test
    @DisplayName("a replica reading the log does not make a record durable that is still being written")
    void aReplicaReadDoesNotOvertakeAForce() throws Exception {
        // Large records, so that writing one out takes milliseconds and not microseconds. While it is
        // being written the buffer it came from is already empty, which is all a reader that did not
        // wait for the force in flight had to go on.
        WriteAheadLog.Config config =
                new WriteAheadLog.Config(SyncPolicy.ALWAYS, 1024L * 1024 * 1024, 50);
        try (WriteAheadLog log = WriteAheadLog.open(directory, config)) {
            log.recover((location, record) -> { });
            log.append(record(0));
            log.sync();
            Path segment = log.segmentFiles().get(0);
            byte[] large = new byte[4 * 1024 * 1024];
            large[0] = 1;

            AtomicBoolean reading = new AtomicBoolean(true);
            AtomicReference<Throwable> readerFailure = new AtomicReference<>();
            Thread replica = new Thread(() -> {
                try {
                    while (reading.get()) {
                        log.readEncodedFrom(0, 1, 1024);
                    }
                } catch (IOException | RuntimeException e) {
                    readerFailure.set(e);
                }
            }, "replica");
            replica.start();
            try {
                for (int i = 0; i < 40; i++) {
                    WriteAheadLog.Location written = log.appendEncodedLocating(large);
                    CountDownLatch settled = new CountDownLatch(1);
                    log.awaitDurable(written.sequence(), failure -> settled.countDown());
                    while (!log.isDurable(written.sequence())) {
                        Thread.onSpinWait();
                    }
                    // What a producer is told on the strength of that answer is that its message is
                    // safe. The least it can mean is that the file has the bytes.
                    long inTheFile = Files.size(segment);
                    long end = written.offset() + LogSegment.FRAME_PREFIX_BYTES + written.length();
                    assertTrue(inTheFile >= end, "record " + written.sequence()
                            + " was called durable with " + (end - inTheFile)
                            + " of its bytes not yet written to the file");
                    assertTrue(settled.await(30, TimeUnit.SECONDS), "and its producer is told");
                }
            } finally {
                reading.set(false);
                replica.join();
            }
            assertNull(readerFailure.get(), "the reader must not fail either");
        }
    }

    @Test
    @DisplayName("a replica reading what is already on the disk does not force it again")
    void aReplicaReadForcesOnlyWhatNeedsIt() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            log.append(record(0));
            assertFalse(log.isFullyForced());

            assertEquals(1, log.readEncodedFrom(0, 10, 1 << 20).size());
            assertTrue(log.isFullyForced(), "nothing is shipped that this broker could still lose");
            long forces = log.forceCount();

            for (int i = 0; i < 20; i++) {
                assertEquals(1, log.readEncodedFrom(0, 10, 1 << 20).size());
            }
            assertEquals(forces, log.forceCount(), "and nothing is forced twice");
        }
    }

    @Test
    @DisplayName("a record already forced settles on the calling thread, taking no committer")
    void anAlreadyDurableRecordSettlesInline() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            long first = log.append(record(1));
            log.syncThrough(first);

            Thread caller = Thread.currentThread();
            List<Thread> settledOn = new ArrayList<>();
            log.awaitDurable(first, failure -> settledOn.add(Thread.currentThread()));

            assertEquals(List.of(caller), settledOn,
                    "a record that needed no force must not cost a thread hand-off");
            assertEquals(0, log.durabilityWaiterCount());
        }
    }

    @Test
    @DisplayName("a waiter registered before the force is called back after it")
    void aWaiterIsReleasedByTheForceThatCoversIt() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            long sequence = log.append(record(1));
            assertFalse(log.isDurable(sequence), "nothing has forced this record yet");

            CountDownLatch settled = new CountDownLatch(1);
            log.awaitDurable(sequence, failure -> {
                if (failure == null) {
                    settled.countDown();
                }
            });

            assertTrue(settled.await(10, TimeUnit.SECONDS),
                    "a registered waiter must be forced for, with no second producer to ride along "
                            + "with: that is what the committer thread is for");
            assertTrue(log.isDurable(sequence));
            assertEquals(0, log.durabilityWaiterCount());
        }
    }

    @Test
    @DisplayName("a closed log answers its waiters rather than leaving them")
    void closingSettlesEveryWaiter() throws Exception {
        WriteAheadLog log = durableLog();
        long sequence = log.append(record(1));
        log.syncThrough(sequence);
        log.close();

        // After close there is no committer to force, so a registration that was simply dropped
        // would be a producer waiting for ever. It is refused instead.
        List<Throwable> outcomes = new ArrayList<>();
        log.awaitDurable(sequence + 1, outcomes::add);

        assertEquals(1, outcomes.size(), "the waiter must be answered, not forgotten");
        assertTrue(outcomes.get(0) instanceof IOException,
                "and told why: " + outcomes.get(0));
    }

    @Test
    @DisplayName("under a policy that does not force, nothing is ever registered")
    void otherPoliciesSettleImmediately() throws Exception {
        for (SyncPolicy policy : new SyncPolicy[] {SyncPolicy.INTERVAL, SyncPolicy.NEVER}) {
            Path dir = directory.resolve("policy-" + policy);
            WriteAheadLog.Config config = new WriteAheadLog.Config(policy, 64L * 1024 * 1024, 50);
            try (WriteAheadLog log = WriteAheadLog.open(dir, config)) {
                log.recover((location, record) -> { });
                long sequence = log.append(record(1));

                List<Throwable> outcomes = new ArrayList<>();
                log.awaitDurable(sequence, outcomes::add);

                assertEquals(1, outcomes.size(), policy + " must settle at once");
                assertEquals(null, outcomes.get(0), policy + " must not report a failure");
                assertEquals(0, log.durabilityWaiterCount(),
                        policy + " does not force on the write path, so it registers nothing");
            }
        }
    }
}
