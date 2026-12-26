package com.relaymq.core;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Leases, redelivery, and what becomes of a message no consumer can handle.
 *
 * <p>These are the cases that separate a queue from a list. A consumer may die holding a message,
 * and a message may be one the consumer simply cannot process; neither may be allowed to lose work
 * or to block the queue forever.
 */
class RedeliveryTest {

    private static final String ORDERS = "ORDERS";
    private static final String DLQ = "ORDERS.DLQ";

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** A queue that dead-letters after {@code maxRedelivery} reported failures, with a 30s lease. */
    private static QueueConfig queueWith(int maxRedelivery, String deadLetterQueue) {
        return new QueueConfig(ORDERS, true, maxRedelivery, deadLetterQueue, Duration.ofSeconds(30));
    }

    /** A queue that dead-letters after {@code maxAbandoned} deliveries nobody answered for. */
    private static QueueConfig abandoningAfter(int maxAbandoned, String deadLetterQueue) {
        return new QueueConfig(ORDERS, true, QueueConfig.DEFAULT_MAX_REDELIVERY, maxAbandoned,
                deadLetterQueue, Duration.ofSeconds(30));
    }

    @Test
    @DisplayName("a release returns the message without counting a redelivery")
    void releaseDoesNotCountAsARedelivery() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(2, DLQ));
            manager.put(ORDERS, bytes("work"));

            // Released many more times than the queue's redelivery limit. A release is a consumer
            // saying it did not take the message, not that it tried and failed, so none of these
            // counts towards the limit and the message never reaches the dead letter queue.
            for (int i = 0; i < 10; i++) {
                Message delivered = manager.get(ORDERS).orElseThrow();
                assertEquals(0, delivered.redeliveryCount(),
                        "a release must leave the redelivery count where it was");
                assertTrue(manager.release(ORDERS, delivered.id()));
            }

            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertTrue(manager.queueStats(DLQ).isEmpty(),
                    "nothing should have been dead-lettered, so the queue should not even exist");
        }
    }

    @Test
    @DisplayName("releasing a message nobody holds is refused, not silently accepted")
    void releasingAnUnheldMessageIsRefused() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, DLQ));
            long id = manager.put(ORDERS, bytes("work"));
            // Still on the queue, not leased to anyone: there is no lease to return.
            assertFalse(manager.release(ORDERS, id));
        }
    }

    @Test
    @DisplayName("a released message survives a restart with its count intact")
    void releaseIsConsistentWithRecovery() throws IOException {
        long id;
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(2, DLQ));
            id = manager.put(ORDERS, bytes("work"));
            manager.get(ORDERS).orElseThrow();
            manager.release(ORDERS, id);
        }
        try (QueueManager manager = open()) {
            // A release writes nothing to the log, which is only correct if recovery already puts
            // an unacknowledged message back as ready with the count it had.
            Message recovered = manager.get(ORDERS).orElseThrow();
            assertEquals(id, recovered.id());
            assertEquals(0, recovered.redeliveryCount());
        }
    }

    @Test
    @DisplayName("an abandonment count survives a restart, and so does the limit it is measured against")
    void abandonmentSurvivesARestart() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(abandoningAfter(3, DLQ));
            manager.put(ORDERS, bytes("work"));
            for (int lapse = 0; lapse < 3; lapse++) {
                manager.get(ORDERS).orElseThrow();
                clock.advance(Duration.ofSeconds(31));
                manager.runHousekeeping();
            }
            assertEquals(3, manager.get(ORDERS).orElseThrow().abandonedCount());
        }

        try (QueueManager manager = open()) {
            // Both halves have to come back. The count, or a consumer that never succeeds would get
            // a fresh start at every broker restart and could keep its queue stopped indefinitely.
            // And the limit, because a queue recovers with the behaviour it was created with --
            // reading it back as the current default would quietly give this message four more
            // chances than its queue was configured for.
            Message recovered = manager.get(ORDERS).orElseThrow();
            assertEquals(3, recovered.abandonedCount(), "the count was logged, so it is still here");
            assertEquals(0, recovered.redeliveryCount());

            clock.advance(Duration.ofSeconds(31));
            manager.runHousekeeping();

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth(),
                    "the fourth abandonment passes the limit of three this queue was defined with");
        }
    }

    @Test
    @DisplayName("a consumer that dies holding a message loses its lease, and the message returns")
    void lapsedLeaseReturnsTheMessage() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, DLQ));
            manager.put(ORDERS, bytes("work"));
            manager.get(ORDERS).orElseThrow();

            assertEquals(Optional.empty(), manager.get(ORDERS), "still leased, so not yet available");

            clock.advance(Duration.ofSeconds(31));
            assertEquals(1, manager.runHousekeeping());

            Message returned = manager.get(ORDERS).orElseThrow();
            assertEquals("work", new String(returned.body()));
            // Not a failure. A lease that ran out is the broker hearing nothing, and it cannot tell
            // a delivery that failed from one that sat untouched in a consumer's prefetch buffer
            // while the consumer worked through what was in front of it. Counting it as a failure is
            // how a queue under a large prefetch used to dead-letter work nobody had looked at.
            assertEquals(0, returned.redeliveryCount(),
                    "nobody reported a failure, so none may be counted against the message");
            assertEquals(1, returned.abandonedCount(), "the delivery did happen, and is counted");
            assertTrue(returned.isRedelivered(),
                    "and the consumer is still told this may be a message it has seen");
        }
    }

    @Test
    @DisplayName("a lease that has not run out is left alone")
    void liveLeaseIsNotReclaimed() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, DLQ));
            manager.put(ORDERS, bytes("work"));
            manager.get(ORDERS).orElseThrow();

            clock.advance(Duration.ofSeconds(29));

            assertEquals(0, manager.runHousekeeping());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("acknowledging after the lease has lapsed has no effect")
    void acknowledgeAfterLeaseLapsedIsRejected() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, DLQ));
            long id = manager.put(ORDERS, bytes("slow"));
            manager.get(ORDERS).orElseThrow();

            clock.advance(Duration.ofSeconds(31));
            manager.runHousekeeping();

            assertFalse(manager.acknowledge(ORDERS, id),
                    "a consumer whose lease lapsed must not be able to acknowledge work that was "
                            + "already handed to somebody else");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a message that keeps failing is dead-lettered rather than retried forever")
    void poisonMessageIsDeadLettered() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(2, DLQ));
            long id = manager.put(ORDERS, bytes("poison"));

            // Two tolerated failures, then the third sends it aside.
            for (int attempt = 1; attempt <= 3; attempt++) {
                Message message = manager.get(ORDERS).orElseThrow();
                assertEquals(attempt - 1, message.redeliveryCount());
                manager.negativeAcknowledge(ORDERS, id);
            }

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "the poison message must be off the working queue");
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a dead-lettered message records where it came from and how often it failed")
    void deadLetteredMessageIsAnnotated() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(0, DLQ));
            long id = manager.put(ORDERS, bytes("poison"));
            manager.get(ORDERS).orElseThrow();
            manager.negativeAcknowledge(ORDERS, id);

            Message dead = manager.get(DLQ).orElseThrow();

            assertEquals(id, dead.id(), "the id must be stable so the message can be traced");
            assertEquals("poison", new String(dead.body()));
            assertEquals(PropertyValue.of(ORDERS), dead.properties().get("RELAYMQ_SourceQueue"));
            // An int, not the text "1": a dead letter queue is exactly where an operator wants to
            // select on "RELAYMQ_RedeliveryCount > 3", and that needs the count to be a number.
            assertEquals(PropertyValue.of(1), dead.properties().get("RELAYMQ_RedeliveryCount"));
        }
    }

    @Test
    @DisplayName("with no dead letter queue configured, a poison message is discarded")
    void poisonMessageIsDiscardedWhenNoDeadLetterQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(0, null));
            long id = manager.put(ORDERS, bytes("poison"));
            manager.get(ORDERS).orElseThrow();
            manager.negativeAcknowledge(ORDERS, id);

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertTrue(manager.queueNames().stream().noneMatch(name -> name.endsWith("DLQ")));
        }
    }

    @Test
    @DisplayName("repeatedly lapsed leases eventually dead-letter the message")
    void repeatedlyLapsedLeasesDeadLetter() throws IOException {
        try (QueueManager manager = open()) {
            // Against the abandonment limit, not the redelivery one: a lease that runs out is a
            // consumer that said nothing. The limit is still a limit, which is the point of this
            // test -- a consumer that crashes on the same message every time it starts must not be
            // able to keep its queue stopped for good.
            manager.defineQueue(abandoningAfter(2, DLQ));
            manager.put(ORDERS, bytes("nobody-finishes-this"));

            for (int attempt = 0; attempt < 3; attempt++) {
                manager.get(ORDERS).orElseThrow();
                clock.advance(Duration.ofSeconds(31));
                manager.runHousekeeping();
            }

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a lapsed lease does not count towards the redelivery limit")
    void lapsedLeasesDoNotReachTheRedeliveryLimit() throws IOException {
        try (QueueManager manager = open()) {
            // The case this split exists for. A consumer holding a thousand-message prefetch loses
            // the lot every time its socket drops, and none of those messages has been tried; at the
            // redelivery limit a handful of reconnections would dead-letter a queue's worth of
            // untouched work. Here: ten times more lapses than the redelivery limit allows.
            manager.defineQueue(queueWith(2, DLQ));
            manager.put(ORDERS, bytes("never-actually-processed"));

            for (int attempt = 0; attempt < 20; attempt++) {
                manager.get(ORDERS).orElseThrow();
                clock.advance(Duration.ofSeconds(31));
                assertEquals(1, manager.runHousekeeping());
            }

            Message still = manager.get(ORDERS).orElseThrow();
            assertEquals("never-actually-processed", new String(still.body()));
            assertEquals(0, still.redeliveryCount());
            assertEquals(20, still.abandonedCount());
            assertTrue(manager.queueStats(DLQ).isEmpty(),
                    "no consumer ever said it could not process this message");
        }
    }

    @Test
    @DisplayName("the two counts are kept apart, and either one can dead-letter")
    void bothLimitsApply() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(abandoningAfter(3, DLQ));
            manager.put(ORDERS, bytes("work"));

            // Two lapses and two reported failures, interleaved: neither limit is reached, and each
            // count has followed only its own kind of event.
            for (int round = 0; round < 2; round++) {
                manager.get(ORDERS).orElseThrow();
                clock.advance(Duration.ofSeconds(31));
                manager.runHousekeeping();
                Message taken = manager.get(ORDERS).orElseThrow();
                manager.negativeAcknowledge(ORDERS, taken.id());
            }

            Message message = manager.get(ORDERS).orElseThrow();
            assertEquals(2, message.redeliveryCount());
            assertEquals(2, message.abandonedCount());
            assertEquals(4, message.deliveryAttempts(), "four deliveries, two of each kind");
            assertTrue(manager.queueStats(DLQ).isEmpty());

            // This queue tolerates three abandonments and the default five reported failures, so
            // the abandonment limit is the one within reach: two more lapses pass it.
            manager.release(ORDERS, message.id());
            for (int round = 0; round < 2; round++) {
                manager.get(ORDERS).orElseThrow();
                clock.advance(Duration.ofSeconds(31));
                manager.runHousekeeping();
            }

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth(),
                    "the abandonment limit dead-letters just as the redelivery limit does");
        }
    }

    @Test
    @DisplayName("a dead letter move survives a crash, on exactly one queue")
    void deadLetterMoveIsAtomicAcrossACrash() throws IOException {
        QueueManager first = open();
        first.defineQueue(queueWith(0, DLQ));
        long id = first.put(ORDERS, bytes("poison"));
        first.get(ORDERS).orElseThrow();
        first.negativeAcknowledge(ORDERS, id);
        first.stopAbruptly();

        try (QueueManager second = open()) {
            assertEquals(0, second.queueStats(ORDERS).orElseThrow().depth(),
                    "the message must not reappear on the queue it was moved off");
            assertEquals(1, second.queueStats(DLQ).orElseThrow().depth(),
                    "and it must not have vanished either");
        }
    }

    @Test
    @DisplayName("housekeeping across many queues reclaims all of their lapsed leases")
    void housekeepingCoversEveryQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, DLQ));
            manager.defineQueue(new QueueConfig("PAYMENTS", true, 5, null, Duration.ofSeconds(30)));

            manager.put(ORDERS, bytes("a"));
            manager.put("PAYMENTS", bytes("b"));
            manager.get(ORDERS).orElseThrow();
            manager.get("PAYMENTS").orElseThrow();

            clock.advance(Duration.ofSeconds(31));

            assertEquals(2, manager.runHousekeeping());
        }
    }

    @Test
    @DisplayName("a redelivery is not counted as a second arrival")
    void redeliveryDoesNotInflateTheArrivalCount() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, null));
            long id = manager.put(ORDERS, bytes("one"));

            Message first = manager.get(ORDERS).orElseThrow();
            manager.negativeAcknowledge(ORDERS, first.id());
            Message again = manager.get(ORDERS).orElseThrow();
            assertEquals(1, again.redeliveryCount());
            assertTrue(manager.acknowledge(ORDERS, again.id()));

            QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
            assertEquals(1, stats.totalEnqueued(),
                    "one message arrived once, however many times it was delivered");
            assertEquals(1, stats.totalAcknowledged());
            assertEquals(0, stats.depth());
            assertEquals(0, stats.inFlight());
            assertEquals(id, again.id());
        }
    }

    @Test
    @DisplayName("the arrival count survives a restart unchanged by a redelivery")
    void arrivalCountIsStableAcrossRestart() throws IOException {
        long enqueuedBefore;
        try (QueueManager manager = open()) {
            manager.defineQueue(queueWith(5, null));
            manager.put(ORDERS, bytes("one"));
            Message delivered = manager.get(ORDERS).orElseThrow();
            manager.negativeAcknowledge(ORDERS, delivered.id());
            enqueuedBefore = manager.queueStats(ORDERS).orElseThrow().totalEnqueued();
        }

        // The log now holds a put and a redeliver; replaying them must reach the same count.
        try (QueueManager manager = open()) {
            assertEquals(enqueuedBefore, manager.queueStats(ORDERS).orElseThrow().totalEnqueued(),
                    "statistics must not change just because the broker was restarted");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.get(ORDERS).orElseThrow().redeliveryCount(),
                    "and the backout count must still be remembered");
        }
    }
}
