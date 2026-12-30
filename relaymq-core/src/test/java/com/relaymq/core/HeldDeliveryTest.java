package com.relaymq.core;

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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Holding a delivery for the consumer that had it, rather than offering it to somebody else.
 *
 * <h2>What is being tested</h2>
 *
 * <p>The core half of link recovery in the consuming direction. A delivery that is held stays
 * exactly where it was -- in flight, out of the ready set, nobody else's -- and can be handed back
 * to the same consumer with the message unchanged. What the core deliberately does <em>not</em>
 * know is who it is being held for; that is {@code AmqpLinkRegistry}'s job, and the asymmetry is
 * why these tests talk about message ids and not about links.
 *
 * <p>The case that matters most is the last one: a hold that runs out is not a special kind of
 * expiry. It is a consumer that never came back, and it takes the same path a lapsed lease has
 * always taken.
 */
class HeldDeliveryTest {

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

    /** A 30-second lease, so a hold can be made plainly longer or shorter than one. */
    private static QueueConfig queue() {
        return new QueueConfig(ORDERS, true, 2, DLQ, Duration.ofSeconds(30));
    }

    /** The same, but dead-lettering after {@code maxAbandoned} deliveries nobody answered for. */
    private static QueueConfig abandoningAfter(int maxAbandoned) {
        return new QueueConfig(ORDERS, true, 2, maxAbandoned, DLQ, Duration.ofSeconds(30));
    }

    @Test
    @DisplayName("a held delivery is offered to nobody else")
    void aHeldDeliveryIsNotRedelivered() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();

            assertTrue(manager.holdDelivery(ORDERS, taken.id(), Duration.ofMinutes(5)));
            assertEquals(1, manager.heldDeliveryCount());

            // Well past the lease that would have lapsed, and past any housekeeping sweep.
            clock.advance(Duration.ofMinutes(2));
            assertEquals(0, manager.runHousekeeping(),
                    "a hold still running must not be reclaimed as a lapsed lease");
            assertTrue(manager.get(ORDERS).isEmpty(),
                    "a held delivery must not be handed to another consumer");

            QueueStats stats = stats(manager);
            assertEquals(0, stats.depth());
            assertEquals(1, stats.inFlight(), "it is still in flight, for nobody");
            assertEquals(1, stats.held(),
                    "and the queue says so, because in flight with nobody holding it is exactly "
                            + "what a leaked lease looks like");
        }
    }

    @Test
    @DisplayName("a resumed delivery comes back as the very same message")
    void resumingHandsBackTheSameMessage() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("invoice-1"));
            Message first = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.holdDelivery(ORDERS, first.id(), Duration.ofMinutes(5)));

            clock.advance(Duration.ofSeconds(10));
            Message resumed = manager.resumeDelivery(ORDERS, first.id()).orElseThrow();

            assertEquals(first.id(), resumed.id());
            assertArrayEquals(bytes("invoice-1"), resumed.body());
            assertEquals(first.redeliveryCount(), resumed.redeliveryCount(),
                    "resuming is not a redelivery: the consumer is being given back what it had");
            assertEquals(0, manager.heldDeliveryCount(), "it is being worked on again");
            assertEquals(1, stats(manager).inFlight());
            assertEquals(0, stats(manager).held(), "somebody is holding it now");
            assertEquals(0, stats(manager).totalAcknowledged());
        }
    }

    @Test
    @DisplayName("a resumed delivery gets a fresh lease")
    void resumingRestartsTheLease() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();
            manager.holdDelivery(ORDERS, taken.id(), Duration.ofMinutes(5));

            // Resumed after longer than a lease. If the old lease were kept, the message would be
            // reclaimed out from under the consumer that has only just been handed it back.
            clock.advance(Duration.ofMinutes(1));
            assertTrue(manager.resumeDelivery(ORDERS, taken.id()).isPresent());

            clock.advance(Duration.ofSeconds(20));
            assertEquals(0, manager.runHousekeeping(),
                    "the resumed delivery's lease should still be running");
            assertEquals(1, stats(manager).inFlight());

            clock.advance(Duration.ofSeconds(11));
            assertEquals(1, manager.runHousekeeping(),
                    "and should lapse 30s after the resume, like any other lease");
        }
    }

    @Test
    @DisplayName("acknowledging a held delivery finishes it")
    void aHeldDeliveryCanStillBeAcknowledged() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();
            manager.holdDelivery(ORDERS, taken.id(), Duration.ofMinutes(5));

            // The consumer's acknowledgement was in flight when its connection went. The work was
            // done; refusing it because the delivery is held would make the broker redo it.
            assertTrue(manager.acknowledge(ORDERS, taken.id()));
            assertEquals(0, manager.heldDeliveryCount());
            assertEquals(0, stats(manager).inFlight());
            assertEquals(1, stats(manager).totalAcknowledged());
        }
    }

    @Test
    @DisplayName("nothing can be held that is not in flight")
    void onlyAnInFlightDeliveryCanBeHeld() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            long id = manager.put(ORDERS, bytes("work"));

            assertFalse(manager.holdDelivery(ORDERS, id, Duration.ofMinutes(5)),
                    "a message sitting on the queue is nobody's to hold");

            Message taken = manager.get(ORDERS).orElseThrow();
            manager.acknowledge(ORDERS, taken.id());
            assertFalse(manager.holdDelivery(ORDERS, taken.id(), Duration.ofMinutes(5)),
                    "and neither is one that is already finished");
            assertEquals(0, manager.heldDeliveryCount());
        }
    }

    @Test
    @DisplayName("nothing can be resumed that is not being held")
    void onlyAHeldDeliveryCanBeResumed() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();

            assertTrue(manager.resumeDelivery(ORDERS, taken.id()).isEmpty(),
                    "an ordinary in-flight delivery belongs to the consumer that has it");
            assertTrue(manager.resumeDelivery(ORDERS, 9_999).isEmpty());
            assertTrue(manager.resumeDelivery("NO.SUCH.QUEUE", taken.id()).isEmpty(),
                    "a queue that does not exist is not an error here, just nothing to resume");
        }
    }

    @Test
    @DisplayName("a hold that runs out backs the message out like a lapsed lease")
    void aLapsedHoldTakesTheOrdinaryPath() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();
            assertEquals(0, taken.redeliveryCount());
            manager.holdDelivery(ORDERS, taken.id(), Duration.ofSeconds(60));

            clock.advance(Duration.ofSeconds(59));
            assertEquals(0, manager.runHousekeeping());
            assertEquals(1, manager.heldDeliveryCount());

            clock.advance(Duration.ofSeconds(2));
            assertEquals(1, manager.runHousekeeping(),
                    "the consumer did not come back inside the window it asked for");

            assertEquals(0, manager.heldDeliveryCount());
            assertEquals(1, stats(manager).depth());
            assertEquals(0, stats(manager).inFlight());

            Message again = manager.get(ORDERS).orElseThrow();
            assertEquals(taken.id(), again.id());
            // Counted as an abandonment, not a failure. The consumer asked to be waited for and then
            // was not there inside its own window, which says nothing about whether the message can
            // be processed -- and under a large prefetch most of what it was holding was never
            // looked at.
            assertEquals(0, again.redeliveryCount(),
                    "nobody reported failing at this message");
            assertEquals(1, again.abandonedCount(),
                    "a hold that ran out is a delivery that ended with nothing said");
            assertTrue(manager.resumeDelivery(ORDERS, taken.id()).isEmpty(),
                    "it is somebody else's delivery now");
        }
    }

    @Test
    @DisplayName("a hold that keeps running out dead-letters in the end")
    void repeatedLapsedHoldsReachTheDeadLetterQueue() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(abandoningAfter(2));
            manager.put(ORDERS, bytes("poison"));

            // Two abandonments are allowed, so the third dead-letters. Nothing about this is
            // specific to holding -- that is the point of making a lapsed hold take the same path --
            // but a consumer that reconnects forever must not keep a queue blocked forever.
            for (int attempt = 0; attempt < 3; attempt++) {
                Message taken = manager.get(ORDERS).orElseThrow();
                assertTrue(manager.holdDelivery(ORDERS, taken.id(), Duration.ofSeconds(10)));
                clock.advance(Duration.ofSeconds(11));
                assertEquals(1, manager.runHousekeeping());
            }

            assertEquals(0, stats(manager).depth());
            assertEquals(0, manager.heldDeliveryCount());
            assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("the held count is right however a held delivery leaves")
    void theHeldCountFollowsEveryExit() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());

            // The count is kept rather than recounted on demand, because it is read under the lock
            // the whole broker shares. A kept count can drift where a scan cannot, so every way a
            // held delivery can stop being one is exercised here.
            long acknowledged = hold(manager, "a");
            long released = hold(manager, "b");
            long backedOut = hold(manager, "c");
            long resumed = hold(manager, "d");
            assertEquals(4, manager.heldDeliveryCount());

            manager.acknowledge(ORDERS, acknowledged);
            assertEquals(3, manager.heldDeliveryCount());
            manager.release(ORDERS, released);
            assertEquals(2, manager.heldDeliveryCount());
            manager.negativeAcknowledge(ORDERS, backedOut);
            assertEquals(1, manager.heldDeliveryCount());
            manager.resumeDelivery(ORDERS, resumed);
            assertEquals(0, manager.heldDeliveryCount());

            // And a purge, which takes the in-flight ones too.
            long purged = hold(manager, "e");
            assertEquals(1, manager.heldDeliveryCount());
            manager.purgeQueue(ORDERS);
            assertEquals(0, manager.heldDeliveryCount(),
                    "a purged queue holds nothing, message " + purged + " included");

            // A hold taken out after all that still counts, which it would not if the figure had
            // drifted below zero on the way.
            hold(manager, "f");
            assertEquals(1, manager.heldDeliveryCount());
        }
    }

    /** Puts one message, takes it, and holds it; returns its id. */
    private long hold(QueueManager manager, String body) throws IOException {
        manager.put(ORDERS, bytes(body));
        long id = manager.get(ORDERS).orElseThrow().id();
        assertTrue(manager.holdDelivery(ORDERS, id, Duration.ofMinutes(5)));
        return id;
    }

    @Test
    @DisplayName("holding is counted per broker, across every queue")
    void heldDeliveriesAreCountedEverywhere() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.defineQueue(QueueConfig.persistent("SHIPMENTS"));
            manager.put(ORDERS, bytes("a"));
            manager.put(ORDERS, bytes("b"));
            manager.put("SHIPMENTS", bytes("c"));

            manager.holdDelivery(ORDERS, manager.get(ORDERS).orElseThrow().id(),
                    Duration.ofMinutes(5));
            manager.holdDelivery(ORDERS, manager.get(ORDERS).orElseThrow().id(),
                    Duration.ofMinutes(5));
            manager.holdDelivery("SHIPMENTS", manager.get("SHIPMENTS").orElseThrow().id(),
                    Duration.ofMinutes(5));

            assertEquals(3, manager.heldDeliveryCount(),
                    "an operator asking why messages are in flight with nobody holding them "
                            + "needs one number, not one per queue");
        }
    }

    @Test
    @DisplayName("a hold does not survive a restart, and the message comes back")
    void holdingIsNotDurable() throws IOException {
        long messageId;
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            messageId = manager.get(ORDERS).orElseThrow().id();
            manager.holdDelivery(ORDERS, messageId, Duration.ofMinutes(5));
            assertEquals(1, manager.heldDeliveryCount());
        }

        // Deliberately not durable. Nothing was logged when the message was handed to a consumer,
        // so recovery cannot know it was in flight at all, let alone held -- and the alternative,
        // a log record per delivery, would make consuming cost what producing costs. A consumer
        // that reconnects to a restarted broker gets the message again and dedupes on its id.
        try (QueueManager manager = open()) {
            assertEquals(0, manager.heldDeliveryCount());
            assertEquals(1, stats(manager).depth());
            assertTrue(manager.resumeDelivery(ORDERS, messageId).isEmpty());
            assertEquals(messageId, manager.get(ORDERS).orElseThrow().id());
        }
    }

    @Test
    @DisplayName("holding is refused on a follower")
    void onlyALeaderMayHold() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();
            manager.demote("other-node");

            // A hold changes who may have a message, which is a leader's decision. A follower that
            // made one would be holding against a queue its leader is still handing out.
            IllegalStateException refused = org.junit.jupiter.api.Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> manager.holdDelivery(ORDERS, taken.id(), Duration.ofMinutes(5)));
            org.junit.jupiter.api.Assertions.assertTrue(
                    refused.getMessage().contains("hold a delivery"),
                    "the refusal should say what was refused, not just that something was: "
                            + refused.getMessage());
        }
    }

    @Test
    @DisplayName("a held delivery is not resumed on a follower")
    void onlyALeaderMayResume() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(queue());
            manager.put(ORDERS, bytes("work"));
            Message taken = manager.get(ORDERS).orElseThrow();
            org.junit.jupiter.api.Assertions.assertTrue(
                    manager.holdDelivery(ORDERS, taken.id(), Duration.ofMinutes(5)));
            manager.demote("other-node");

            // The leader knows nothing of the hold and is giving the message to somebody else.
            org.junit.jupiter.api.Assertions.assertThrows(NotLeaderException.class,
                    () -> manager.resumeDelivery(ORDERS, taken.id()));
        }
    }

    private static QueueStats stats(QueueManager manager) {
        QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
        return new QueueStats(stats.depth(), stats.inFlight(), stats.held(),
                stats.totalAcknowledged());
    }

    /** Just enough of {@link QueueManager.QueueStats} to keep the assertions short. */
    private record QueueStats(int depth, int inFlight, int held, long totalAcknowledged) {
    }
}
