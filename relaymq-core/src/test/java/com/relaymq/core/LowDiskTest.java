package com.relaymq.core;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A broker whose disk is nearly full.
 *
 * <p>The point of the floor is not that producers are refused -- a full disk would do that by
 * itself. It is that consumers are <em>not</em>: an acknowledgement is a log record, and a broker
 * that has spent its last byte on a message cannot record that another one was finished with, so
 * nothing can drain it. Every test here is one half or the other of that: what is turned away
 * below the floor, and what must go on working.
 *
 * <p>No disk is filled. The store's answer is a number the test sets, and the clock is one the test
 * moves, because the floor trusts a reading for a second.
 */
@Timeout(30)
class LowDiskTest {

    private static final String ORDERS = "ORDERS";
    private static final long MIB = 1024 * 1024;
    private static final long FLOOR = 512 * MIB;
    private static final long PLENTY = 100_000 * MIB;
    private static final long SCARCE = 300 * MIB;

    @TempDir
    Path directory;

    private final MutableClock clock = MutableClock.startingAt(1_000_000);
    private final AtomicLong free = new AtomicLong(PLENTY);

    private QueueManager open() throws IOException {
        QueueManager manager = QueueManager.open(directory, WriteAheadLog.Config.durable(), clock);
        manager.requireFreeSpace(FLOOR, free::get);
        return manager;
    }

    /** Sets what the store will report, and moves past the reading the floor is still trusting. */
    private void diskNowHas(long bytes) {
        free.set(bytes);
        clock.advance(Duration.ofMillis(FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static ResourceLimitException assertShortOfDisk(
            org.junit.jupiter.api.function.Executable write) {
        ResourceLimitException refusal = assertThrows(ResourceLimitException.class, write);
        assertEquals(ResourceLimitException.Limit.FREE_SPACE, refusal.limit());
        return refusal;
    }

    @Test
    @DisplayName("below the floor a put is refused, and told how little is left and what frees it")
    void aPutIsRefusedBelowTheFloor() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, bytes("while there was room"));

            diskNowHas(SCARCE);
            ResourceLimitException refusal =
                    assertShortOfDisk(() -> manager.put(ORDERS, bytes("too late")));

            assertTrue(refusal.getMessage().contains("short of disk"), refusal.getMessage());
            assertTrue(refusal.getMessage().contains("300 MiB is free"), refusal.getMessage());
            assertTrue(refusal.getMessage().contains("below 512 MiB"), refusal.getMessage());
            assertTrue(refusal.getMessage().contains("Acknowledgements are still accepted"),
                    refusal.getMessage());

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            QueueManager.LimitStats stats = manager.limitStats();
            assertEquals(1, stats.refusedLowSpace());
            assertEquals(FLOOR, stats.freeSpaceFloor());
            assertEquals(SCARCE, stats.freeSpaceSeen());
            assertEquals(0, stats.refusedQueueFull(), "and it is not mistaken for a full queue");
        }
    }

    @Test
    @DisplayName("everything that finishes work already held is still accepted below the floor")
    void consumingStillWorksBelowTheFloor() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 5; i++) {
                manager.put(ORDERS, bytes("m" + i));
            }
            long openBefore = manager.beginTransaction();
            manager.put(ORDERS, bytes("put while there was room"),
                    QueueManager.PutOptions.defaults().inTransaction(openBefore));

            diskNowHas(SCARCE);
            assertShortOfDisk(() -> manager.put(ORDERS, bytes("refused")));

            // This is the whole reason there is a floor rather than a full disk. Each of these
            // writes a log record, and each is how the broker gets smaller.
            Message one = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.acknowledge(ORDERS, one.id()), "an acknowledgement");

            Message two = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.negativeAcknowledge(ORDERS, two.id()), "a message handed back");

            long txn = manager.beginTransaction();
            Message three = manager.get(ORDERS).orElseThrow();
            manager.acknowledge(ORDERS, three.id(), txn);
            manager.commit(txn);

            long abandoned = manager.beginTransaction();
            Message four = manager.get(ORDERS).orElseThrow();
            manager.acknowledge(ORDERS, four.id(), abandoned);
            manager.rollback(abandoned);

            // A transaction that put its message before the disk ran short still commits: the body
            // is already in the log, and a commit record is what makes it worth having.
            manager.commit(openBefore);

            manager.defineQueue(QueueConfig.persistent("ANOTHER"));
            assertEquals(1, manager.limitStats().refusedLowSpace(),
                    "only the put was turned away");
        }
    }

    @Test
    @DisplayName("a put inside a transaction is refused below the floor too")
    void aTransactionalPutIsRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            diskNowHas(SCARCE);

            long txn = manager.beginTransaction();
            assertShortOfDisk(() -> manager.put(ORDERS, bytes("in a transaction"),
                    QueueManager.PutOptions.defaults().inTransaction(txn)));

            manager.commit(txn);
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a message for a non-persistent queue costs no disk and is not refused for want of it")
    void aNonPersistentPutIsNotRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.nonPersistent(ORDERS));
            diskNowHas(SCARCE);

            manager.put(ORDERS, bytes("in memory only"));

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.limitStats().refusedLowSpace());
        }
    }

    @Test
    @DisplayName("a publication to a durable subscription is refused below the floor and leaves no trace")
    void aDurablePublicationIsRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.createSubscription(
                    new Subscription("audit", TopicFilter.parse("orders/#"), "", true));
            manager.publish("orders/created", bytes("while there was room"));
            long publications = manager.publications();
            long copies = manager.publicationCopies();

            diskNowHas(SCARCE);
            assertShortOfDisk(() -> manager.publish("orders/created", bytes("too late")));

            assertEquals(publications, manager.publications(),
                    "a refused publication was not a publication");
            assertEquals(copies, manager.publicationCopies());
            assertEquals(1, manager.queueStats(Subscription.queueNameOf("audit"))
                    .orElseThrow().depth());

            // Proof that nothing was half done: the next publication, once there is room, gets the
            // id directly after the first one's rather than skipping the ones a refusal burned.
            diskNowHas(PLENTY);
            long first = manager.get(Subscription.queueNameOf("audit")).orElseThrow().id();
            long next = manager.publish("orders/created", bytes("room again")).messageIds().get(0);
            assertEquals(first + 1, next);
        }
    }

    @Test
    @DisplayName("a publication that writes nothing is not refused: no subscriber, or only non-durable ones")
    void aPublicationThatCostsNoDiskGoesThrough() throws IOException {
        try (QueueManager manager = open()) {
            diskNowHas(SCARCE);

            assertEquals(0, manager.publish("orders/created", bytes("nobody is listening"))
                    .messageIds().size());

            manager.createSubscription(
                    new Subscription("live", TopicFilter.parse("orders/#"), "", false));
            assertEquals(1, manager.publish("orders/created", bytes("in memory only"))
                    .messageIds().size());

            assertEquals(0, manager.limitStats().refusedLowSpace());
        }
    }

    @Test
    @DisplayName("when the space comes back, so do the producers")
    void itRecoversWhenTheDiskDoes() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            diskNowHas(SCARCE);
            assertShortOfDisk(() -> manager.put(ORDERS, bytes("refused")));

            diskNowHas(PLENTY);
            manager.put(ORDERS, bytes("accepted"));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a message bigger than the room above the floor is refused though the disk is not yet low")
    void theMessageItselfIsCounted() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            diskNowHas(FLOOR + 1_000);

            manager.put(ORDERS, new byte[600]);
            // 400 bytes of room left above the floor, by this broker's own count: the store has
            // not been asked again and would still say what it said.
            assertShortOfDisk(() -> manager.put(ORDERS, new byte[600]));
            manager.put(ORDERS, new byte[400]);
        }
    }

    @Test
    @DisplayName("zero removes the floor")
    void theFloorCanBeRemoved() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            diskNowHas(SCARCE);
            assertShortOfDisk(() -> manager.put(ORDERS, bytes("refused")));

            manager.requireFreeSpace(0);
            manager.put(ORDERS, bytes("accepted"));
            assertEquals(0, manager.limitStats().freeSpaceFloor());
            assertEquals(-1, manager.limitStats().freeSpaceSeen());

            assertThrows(IllegalArgumentException.class, () -> manager.requireFreeSpace(-1));
        }
    }

    @Test
    @DisplayName("asked of the real file system, the floor can tell a byte from more than any disk holds")
    void theRealStoreIsRead() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));

            // Whatever this machine's disk is, it has a byte free and it has not got eight
            // exabytes free. That is enough to show the data directory's store is really asked,
            // which is the one line no injected number can cover.
            manager.requireFreeSpace(1);
            manager.put(ORDERS, bytes("there is a byte"));
            assertTrue(manager.limitStats().freeSpaceSeen() > 0);

            manager.requireFreeSpace(Long.MAX_VALUE);
            assertShortOfDisk(() -> manager.put(ORDERS, bytes("there are not eight exabytes")));
        }
    }
}
