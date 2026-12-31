package com.relaymq.core;

import com.relaymq.core.queue.Deadline;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** "Keep it for ever", said with the largest number there is, must not mean "it is over already". */
class LongTimeToLiveTest {

    private static final String ORDERS = "ORDERS";

    /** What the wire can say, the first that wraps round, and one that is no number of milliseconds. */
    private static final List<Duration> TOO_LONG = List.of(Duration.ofMillis(Long.MAX_VALUE),
            Duration.ofMillis(Long.MAX_VALUE - 1_699_999_999_999L), Duration.ofSeconds(Long.MAX_VALUE));

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open(Path directory, ReplicationRole role) throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), clock, role);
    }

    private static byte[] body(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static QueueManager.PutOptions livingFor(Duration timeToLive) {
        return new QueueManager.PutOptions(Message.DEFAULT_PRIORITY, java.util.Map.of(), timeToLive,
                com.relaymq.core.wal.LogRecord.AUTOCOMMIT, null);
    }

    /** Every message there, none of which may have expired, and all of which end at the same moment. */
    private static void assertAllAlive(QueueManager manager, String queue) throws IOException {
        manager.runHousekeeping();
        for (Duration ignored : TOO_LONG) {
            Message message = manager.get(queue).orElseThrow();
            assertEquals(Long.MAX_VALUE, message.expiryTime());
        }
        assertTrue(manager.get(queue).isEmpty());
    }

    @Test
    @DisplayName("a message put or published to live too long to count is kept, here and on a replica")
    void aVeryLongLifeIsNotOverAtOnce() throws IOException {
        Path one = tempDir.resolve("leader");
        Path two = tempDir.resolve("follower");
        String subscribed = Subscription.queueNameOf("all-orders");
        try (QueueManager leader = open(one, ReplicationRole.LEADER);
             QueueManager follower = open(two, ReplicationRole.FOLLOWER)) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.createSubscription(new Subscription("all-orders",
                    TopicFilter.parse("orders/new"), null, true));
            for (Duration timeToLive : TOO_LONG) {
                leader.put(ORDERS, body("kept"), livingFor(timeToLive));
                leader.publish("orders/new", body("kept"), livingFor(timeToLive));
            }
            assertAllAlive(leader, ORDERS);
            assertAllAlive(leader, subscribed);

            while (follower.nextSequence() < leader.nextSequence()) {
                long from = follower.nextSequence();
                follower.applyReplicated(leader.epoch(), from,
                        leader.readReplicationRecords(from, 64, 1 << 20));
            }
            follower.promote("follower-1");
            assertAllAlive(follower, ORDERS);
            assertAllAlive(follower, subscribed);
            leader.stopAbruptly();
        }
        try (QueueManager again = open(one, ReplicationRole.LEADER)) {
            assertAllAlive(again, ORDERS);
            assertAllAlive(again, subscribed);
        }
    }

    @Test
    @DisplayName("a lease too long to count has not lapsed as it is given")
    void aVeryLongLeaseIsHeld() throws IOException {
        for (Duration timeout : TOO_LONG) {
            Path directory = tempDir.resolve("lease-" + TOO_LONG.indexOf(timeout));
            for (int start = 0; start < 2; start++) {
                try (QueueManager manager = open(directory, ReplicationRole.LEADER)) {
                    if (start == 0) {
                        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, timeout));
                        manager.put(ORDERS, body("held"));
                    }
                    long id = manager.get(ORDERS).orElseThrow().id();
                    clock.advance(Duration.ofDays(365));
                    assertEquals(0, manager.runHousekeeping());
                    assertTrue(manager.get(ORDERS).isEmpty(), "a consumer has it");

                    // The same again for a delivery that is held, and for one that is handed back.
                    assertTrue(manager.holdDelivery(ORDERS, id, timeout));
                    assertEquals(0, manager.runHousekeeping());
                    assertTrue(manager.resumeDelivery(ORDERS, id).isPresent());
                    assertEquals(0, manager.runHousekeeping());
                }
            }
        }
    }

    @Test
    @DisplayName("a time that fits is counted as it always was")
    void anOrdinaryTimeIsExact() {
        assertEquals(1_500, Deadline.after(1_000, 500));
        assertEquals(1_500, Deadline.after(1_000, Duration.ofMillis(500)));
        assertEquals(Long.MAX_VALUE, Deadline.after(1_000, Long.MAX_VALUE - 1_000));
        assertEquals(Long.MAX_VALUE - 1, Deadline.after(1_000, Long.MAX_VALUE - 1_001));
        assertEquals(Long.MAX_VALUE, Deadline.after(1_000, Long.MAX_VALUE - 999));
    }
}
