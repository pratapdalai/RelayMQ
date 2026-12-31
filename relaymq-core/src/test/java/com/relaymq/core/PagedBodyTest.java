package com.relaymq.core;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.CorruptLogException;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The log as the message store.
 *
 * <p>A persistent message's body is in the log before the producer is told anything, so the broker
 * does not keep a second copy on the heap: a queued message costs a fixed amount of memory whatever
 * its size, and the body is read back when it is delivered. These are the tests that say the log
 * really is where the message lives -- most of them run with the body cache switched off, because a
 * cache that happened to be holding everything would let a broken read path pass.
 */
class PagedBodyTest {

    private static final String ORDERS = "ORDERS";
    private static final String DLQ = "ORDERS.DLQ";

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    /** A manager that caches nothing, so every body a consumer sees came off the disk. */
    private QueueManager openWithNoCache() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.LEADER, 0);
    }

    private QueueManager openWithCache(long bytes) throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.LEADER, bytes);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** A body big enough to matter and distinctive enough that a mixed-up read is obvious. */
    private static byte[] payload(int messageNumber, int size) {
        byte[] body = new byte[size];
        for (int i = 0; i < size; i++) {
            body[i] = (byte) (messageNumber * 31 + i);
        }
        return body;
    }

    @Test
    @DisplayName("a body survives a round trip through the log and nothing else")
    void theLogIsTheMessageStore() throws Exception {
        try (QueueManager manager = openWithNoCache()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            byte[] sent = payload(1, 4096);
            manager.put(ORDERS, sent);

            Message delivered = manager.get(ORDERS).orElseThrow();

            assertArrayEquals(sent, delivered.body(),
                    "with no cache this body can only have come from the log record");
            assertEquals(1, manager.bodyCacheStats().misses(), "so the read happened");
            assertEquals(0, manager.bodyCacheStats().hits());
        }
    }

    @Test
    @DisplayName("a backlog far larger than the cache drains with every body intact")
    void aDeepBacklogDrainsCorrectly() throws Exception {
        int messages = 200;
        int size = 64 * 1024;
        // A megabyte of cache against thirteen of backlog: most of these bodies cannot be in memory
        // at once, which is the condition this whole design exists for.
        try (QueueManager manager = openWithCache(1024 * 1024)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 1; i <= messages; i++) {
                manager.put(ORDERS, payload(i, size));
            }

            QueueManager.BodyCacheStats afterPuts = manager.bodyCacheStats();
            assertTrue(afterPuts.bytes() <= afterPuts.maxBytes(),
                    "the cache must stay inside its budget: " + afterPuts);
            assertTrue(afterPuts.evictions() > 0,
                    "a backlog this size must have pushed bodies out: " + afterPuts);

            for (int i = 1; i <= messages; i++) {
                Message delivered = manager.get(ORDERS).orElseThrow();
                assertArrayEquals(payload(i, size), delivered.body(),
                        "message " + i + " came back with the wrong body");
                manager.acknowledge(ORDERS, delivered.id());
            }
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("bodies spread across many segments are each read from the right file")
    void bodiesAreFoundAcrossSegments() throws Exception {
        int messages = 100;
        int size = 4096;
        // Segments small enough that this fills dozens of them. A body is found by segment and
        // offset, and an offset means nothing without the right file: naming the wrong one reads
        // whatever happens to sit at that offset in it, which is the quiet way this could go wrong.
        WriteAheadLog.Config smallSegments =
                new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64 * 1024, 0);
        try (QueueManager manager = QueueManager.open(tempDir, smallSegments, clock,
                ReplicationRole.LEADER, 0)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 1; i <= messages; i++) {
                manager.put(ORDERS, payload(i, size));
            }
            assertTrue(manager.logStats().segments() > 1,
                    "this test is pointless unless the log rolled: "
                            + manager.logStats().segments() + " segment(s)");

            for (int i = 1; i <= messages; i++) {
                Message delivered = manager.get(ORDERS).orElseThrow();
                assertArrayEquals(payload(i, size), delivered.body(),
                        "message " + i + " read back the wrong bytes");
                manager.acknowledge(ORDERS, delivered.id());
            }
            assertEquals(messages, manager.bodyCacheStats().misses(),
                    "with no cache, every one of these came off the disk");
        }
    }

    @Test
    @DisplayName("recovery rebuilds an index, not a heap full of payloads")
    void recoveryDoesNotLoadBodies() throws Exception {
        int messages = 50;
        try (QueueManager manager = openWithCache(64 * 1024 * 1024)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 1; i <= messages; i++) {
                manager.put(ORDERS, payload(i, 8192));
            }
        }

        try (QueueManager reopened = openWithCache(64 * 1024 * 1024)) {
            // Nothing cached and nothing resident: a restart over a backlog reads the records to
            // learn what is there and leaves the payloads on the disk. A broker that loaded them
            // would be one that cannot start over a backlog bigger than its heap.
            QueueManager.BodyCacheStats justRecovered = reopened.bodyCacheStats();
            assertEquals(0, justRecovered.bytes(), "recovery must not have cached a thing");
            assertEquals(0, justRecovered.count());
            assertEquals(messages, reopened.queueStats(ORDERS).orElseThrow().depth());

            for (int i = 1; i <= messages; i++) {
                Message delivered = reopened.get(ORDERS).orElseThrow();
                assertArrayEquals(payload(i, 8192), delivered.body(),
                        "message " + i + " did not survive the restart intact");
            }
            // Every delivery went to the log for its body, which is the proof that recovery left
            // them there. A recovery that loaded the payloads would answer all of these for free.
            assertEquals(messages, reopened.bodyCacheStats().misses(),
                    "a recovered message must be holding an index entry, not a payload");
        }
    }

    @Test
    @DisplayName("a queue that drains does not go to the disk for its bodies")
    void theOrdinaryCaseStaysInMemory() throws Exception {
        try (QueueManager manager = openWithCache(64 * 1024 * 1024)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 1; i <= 100; i++) {
                manager.put(ORDERS, payload(i, 1024));
                Message delivered = manager.get(ORDERS).orElseThrow();
                assertArrayEquals(payload(i, 1024), delivered.body());
                manager.acknowledge(ORDERS, delivered.id());
            }

            QueueManager.BodyCacheStats stats = manager.bodyCacheStats();
            assertEquals(0, stats.misses(),
                    "a put taken moments later must not cost a read: " + stats);
            assertEquals(100, stats.hits());
            // And the bodies of acknowledged messages are not still sitting in the budget.
            assertEquals(0, stats.bytes(), "acknowledged bodies must be let go: " + stats);
        }
    }

    @Test
    @DisplayName("a body read for a message that has gone meanwhile is not kept")
    void aBodyReadTooLateIsNotCached() throws Exception {
        byte[] sent = payload(4, 2048);
        long id;
        try (QueueManager manager = openWithCache(1024 * 1024)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            id = manager.put(ORDERS, sent);
        }

        // Opened again, so that the cache is empty and the delivery has to go to the log.
        WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable());
        try (QueueManager manager = QueueManager.open(tempDir, log, clock,
                ReplicationRole.LEADER, 1024 * 1024)) {
            CompletableFuture<Message> reading;
            // A read begins by asking the log where the record is, and needs this monitor for it. So
            // the consumer has the message and not its body for as long as this is held.
            synchronized (log) {
                reading = CompletableFuture.supplyAsync(() -> {
                    try {
                        return manager.get(ORDERS).orElseThrow();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (manager.queueStats(ORDERS).orElseThrow().inFlight() == 0) {
                    assertTrue(System.nanoTime() < deadline, "the message was never taken");
                    Thread.onSpinWait();
                }
                assertTrue(manager.acknowledge(ORDERS, id));
            }
            assertArrayEquals(sent, reading.get(10, TimeUnit.SECONDS).body());
            assertEquals(1, manager.bodyCacheStats().misses(), "so the read happened");
            assertEquals(0, manager.bodyCacheStats().count(),
                    "nobody will ask for it again, and its id may come to be another message's");
        }
    }

    @Test
    @DisplayName("a body the log no longer vouches for is refused, not guessed at")
    void damageIsReportedRatherThanDelivered() throws Exception {
        try (QueueManager manager = openWithNoCache()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, payload(1, 2048));

            // Damaged under a running broker, which is the case this read has to catch and the one
            // nothing else would. Recovery checksums every frame at startup and then never looks
            // again; leaving the body in the log means reading it long afterwards, so the check has
            // to happen again at that point. Handing over bytes that do not match their checksum
            // would be the one outcome worse than failing.
            flipAByteInsideTheBody();

            CorruptLogException refused =
                    assertThrows(CorruptLogException.class, () -> manager.get(ORDERS));
            assertTrue(refused.getMessage().contains("checksum mismatch"), refused.getMessage());
        }
    }

    @Test
    @DisplayName("a paged message can still be dead-lettered, and reads back after a restart")
    void deadLetteringAPagedMessageKeepsItsBody() throws Exception {
        byte[] sent = payload(7, 16384);
        try (QueueManager manager = openWithNoCache()) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 1, DLQ, Duration.ofSeconds(30)));
            manager.defineQueue(QueueConfig.persistent(DLQ));
            manager.put(ORDERS, sent);

            // Twice round a limit of one, so the second return dead-letters it. The body has to be
            // read back out of the log to be written again under the dead letter queue's name.
            for (int attempt = 0; attempt < 2; attempt++) {
                Message delivered = manager.get(ORDERS).orElseThrow();
                manager.negativeAcknowledge(ORDERS, delivered.id());
            }
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth());
        }

        try (QueueManager reopened = openWithNoCache()) {
            Message dead = reopened.get(DLQ).orElseThrow();
            assertArrayEquals(sent, dead.body(),
                    "the dead letter copy must point at its own record, not the one acknowledged away");
            assertEquals(PropertyValue.of(ORDERS), dead.properties().get("RELAYMQ_SourceQueue"));
        }
    }

    @Test
    @DisplayName("a dead-lettered body survives the pruning of the record it arrived in")
    void deadLetteringRepointsTheBodyAtItsNewRecord() throws Exception {
        byte[] sent = payload(9, 4096);
        // Small segments, so that pruning can actually drop the early part of the log rather than
        // merely being asked to.
        WriteAheadLog.Config smallSegments =
                new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64 * 1024, 0);
        try (QueueManager manager = QueueManager.open(tempDir, smallSegments, clock,
                ReplicationRole.LEADER, 0)) {
            manager.defineQueue(new QueueConfig(ORDERS, true, 1, DLQ, Duration.ofSeconds(30)));
            manager.defineQueue(QueueConfig.persistent(DLQ));
            // At the lowest priority, so the filler below is always delivered ahead of it and the
            // loop cannot acknowledge away the message this test is about.
            manager.put(ORDERS, sent, QueueManager.PutOptions.defaults().withPriority((byte) 0));

            // Pushed well back in the log before it is dead-lettered, so that the record it arrived
            // in and the record it is moved into are in different segments. Dead-lettering a message
            // moments after it arrives puts both in the same segment, and then the new record pins
            // the old one and this test proves nothing.
            for (int i = 0; i < 300; i++) {
                manager.put(ORDERS, payload(i, 1024));
                manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id());
            }
            for (int attempt = 0; attempt < 2; attempt++) {
                Message delivered = manager.get(ORDERS).orElseThrow();
                assertEquals(1, delivered.id(), "the filler should all have gone by now");
                manager.negativeAcknowledge(ORDERS, delivered.id());
            }
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth());

            // The original put was acknowledged away as part of the move, so nothing pins it any
            // more. Enough traffic to roll past it, then a prune, and the segment it was in is
            // gone -- which is fine for the message on the dead letter queue only if that message
            // is pointing at the record written under the new queue's name rather than the old one.
            for (int i = 0; i < 300; i++) {
                manager.put(ORDERS, payload(i, 1024));
                manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id());
            }
            int segmentsBefore = manager.logStats().segments();
            manager.pruneLog();
            assertTrue(manager.logStats().segments() < segmentsBefore,
                    "the prune must actually have dropped segments for this to prove anything: "
                            + segmentsBefore + " -> " + manager.logStats().segments());

            Message dead = manager.get(DLQ).orElseThrow();
            assertArrayEquals(sent, dead.body(),
                    "the dead letter copy must point at its own record, not the one pruned away");
        }
    }

    @Test
    @DisplayName("a body committed in a transaction reads back like any other")
    void aTransactionalPutIsPagedToo() throws Exception {
        byte[] sent = payload(3, 8192);
        try (QueueManager manager = openWithNoCache()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            long txn = manager.beginTransaction();
            manager.put(ORDERS, sent, QueueManager.PutOptions.defaults().inTransaction(txn));
            manager.commit(txn);

            assertArrayEquals(sent, manager.get(ORDERS).orElseThrow().body());
        }
    }

    @Test
    @DisplayName("a non-persistent queue keeps its bodies, having nowhere to put them")
    void anUnloggedQueueHoldsItsOwnBodies() throws Exception {
        try (QueueManager manager = openWithNoCache()) {
            manager.defineQueue(QueueConfig.nonPersistent(ORDERS));
            byte[] sent = payload(5, 4096);
            manager.put(ORDERS, sent);

            Message delivered = manager.get(ORDERS).orElseThrow();

            assertArrayEquals(sent, delivered.body());
            // Nothing was written down, so there is nothing to read back and nothing to miss: the
            // body was in hand the whole time.
            assertEquals(0, manager.bodyCacheStats().misses(),
                    "an unlogged message must not pretend to have a record to read");
        }
    }

    @Test
    @DisplayName("pruning cannot take the segment a waiting message's body is in")
    void aWaitingBodyPinsItsSegment() throws Exception {
        byte[] sent = payload(2, 4096);
        try (QueueManager manager = openWithNoCache()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, sent);
            // Plenty of traffic afterwards, all of it acknowledged, so pruning has every reason to
            // want the early part of the log -- except the one message still waiting in it.
            for (int i = 0; i < 200; i++) {
                manager.put(ORDERS, bytes("filler-" + i));
                Message filler = manager.get(ORDERS).orElseThrow();
                if (filler.id() != 1) {
                    manager.acknowledge(ORDERS, filler.id());
                } else {
                    manager.release(ORDERS, filler.id());
                }
            }
            manager.pruneLog();

            Message waiting = awaitMessageOne(manager);
            assertArrayEquals(sent, waiting.body(),
                    "the record holding this body must have outlived the prune");
        }
    }

    private static Message awaitMessageOne(QueueManager manager) throws IOException {
        List<Message> drained = new ArrayList<>();
        try {
            for (Optional<Message> next = manager.get(ORDERS);
                 next.isPresent(); next = manager.get(ORDERS)) {
                if (next.get().id() == 1) {
                    return next.get();
                }
                drained.add(next.get());
            }
        } finally {
            for (Message message : drained) {
                manager.release(ORDERS, message.id());
            }
        }
        throw new AssertionError("message 1 was no longer on the queue");
    }

    /**
     * Flips one byte in the middle of the only segment, which lands inside the put record's body.
     *
     * <p>The middle rather than the end deliberately: a damaged final byte is a torn tail, which
     * recovery is right to truncate away, and testing that would say nothing about reading a body
     * back.
     */
    private void flipAByteInsideTheBody() throws IOException {
        try (var segments = Files.newDirectoryStream(tempDir.resolve("wal"), "*.seg")) {
            for (Path segment : segments) {
                try (FileChannel channel = FileChannel.open(
                        segment, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                    long at = channel.size() / 2;
                    ByteBuffer one = ByteBuffer.allocate(1);
                    channel.read(one, at);
                    one.flip();
                    channel.write(ByteBuffer.wrap(new byte[] {(byte) (one.get(0) ^ 0xFF)}), at);
                }
            }
        }
    }
}
