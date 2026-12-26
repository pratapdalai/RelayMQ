package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The housekeeping sweep costs one force, not one per message.
 *
 * <p>A sweep is the one place in this broker where "one force per message" was not a figure of
 * speech. A consumer holding a thousand-message prefetch that drops its socket leaves a thousand
 * leases to lapse at the same instant, and each of them used to append its record and force it on
 * its own, in a loop. Worse, both callers hold the queue manager's lock across the whole sweep --
 * housekeeping does, and so does {@code get}, which sweeps the queue it is about to poll -- so those
 * forces were paid with every other operation on the broker waiting behind them.
 *
 * <p>So these tests count forces rather than timing anything. A force count is a fact; a stopwatch
 * on this path measures the disk. The durability the forces are buying is asserted too, because
 * batching them must not move the line they draw: the abandonment counts have to be on the disk
 * before the messages are visible again, or a crash hands back work with the attempt uncounted.
 */
@Timeout(30)
class SweepBatchingTest {

    private static final String ORDERS = "ORDERS";
    private static final String DLQ = "ORDERS.DLQ";

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        return QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static QueueConfig leasedFor30s(String name) {
        return new QueueConfig(name, true, QueueConfig.DEFAULT_MAX_REDELIVERY, null,
                Duration.ofSeconds(30));
    }

    /** Puts {@code count} messages on {@code queue} and leases every one of them. */
    private static void leaseAll(QueueManager manager, String queue, int count) throws IOException {
        for (int i = 0; i < count; i++) {
            manager.put(queue, bytes("work-" + i));
        }
        for (int i = 0; i < count; i++) {
            manager.get(queue).orElseThrow();
        }
    }

    @Test
    @DisplayName("fifty lapsed leases cost one force between them, not fifty")
    void aSweepForcesOnce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            leaseAll(manager, ORDERS, 50);
            clock.advance(Duration.ofSeconds(31));
            long forcesBefore = manager.forceCount();

            assertEquals(50, manager.runHousekeeping(), "every lease lapsed and was reclaimed");

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "fifty redelivery records, one force");
            assertEquals(50, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and all fifty messages are back");
        }
    }

    @Test
    @DisplayName("a sweep across many queues forces once for the whole sweep")
    void aSweepOfManyQueuesForcesOnce() throws Exception {
        try (QueueManager manager = open()) {
            // The case the per-queue loop used to pay for: several queues whose consumers all went
            // at the same moment, which is what one dropped process looks like from here.
            for (int q = 0; q < 10; q++) {
                manager.defineQueue(leasedFor30s("Q" + q));
                leaseAll(manager, "Q" + q, 5);
            }
            clock.advance(Duration.ofSeconds(31));
            long forcesBefore = manager.forceCount();

            assertEquals(50, manager.runHousekeeping());

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "ten queues and fifty messages still come to one force");
            for (int q = 0; q < 10; q++) {
                assertEquals(5, manager.queueStats("Q" + q).orElseThrow().depth(), "on Q" + q);
            }
        }
    }

    @Test
    @DisplayName("expiries and lapsed leases in one sweep share the same force")
    void expiriesAndLapsesShareAForce() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            // Five leased out to lapse, and then five that will expire while they sit on the queue.
            // In that order: get polls the head, so putting the perishable ones first would lease
            // those instead -- and an expiry only applies to a message that is ready, never to one
            // in flight, so they would lapse rather than expire and the test would prove nothing.
            leaseAll(manager, ORDERS, 5);
            for (int i = 0; i < 5; i++) {
                manager.put(ORDERS, bytes("perishable-" + i),
                        QueueManager.PutOptions.defaults().withTimeToLive(Duration.ofSeconds(10)));
            }
            clock.advance(Duration.ofSeconds(31));
            long forcesBefore = manager.forceCount();

            assertEquals(5, manager.runHousekeeping(), "the five lapsed leases were reclaimed");

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "the expiries' acknowledgements and the lapses' redeliveries share one force");
            assertEquals(5, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "the expired messages are gone and the reclaimed ones are back");
        }
    }

    @Test
    @DisplayName("a sweep with nothing to do forces nothing")
    void anIdleSweepForcesNothing() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            manager.put(ORDERS, bytes("work"));
            long forcesBefore = manager.forceCount();

            assertEquals(0, manager.runHousekeeping(), "nothing has lapsed");

            assertEquals(forcesBefore, manager.forceCount(),
                    "a timer that fires on a quiet broker must not write to the disk for it");
        }
    }

    @Test
    @DisplayName("a get that sweeps on the way in pays one force for it")
    void aGetSweepsForOneForce() throws Exception {
        // The caller that matters more than the timer: get sweeps the queue it is about to poll,
        // holding the lock, so this used to be a delivery blocked behind fifty forces.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            leaseAll(manager, ORDERS, 50);
            clock.advance(Duration.ofSeconds(31));
            long forcesBefore = manager.forceCount();

            Message delivered = manager.get(ORDERS).orElseThrow();

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "the sweep this get performed cost one force, and the get itself writes nothing");
            assertEquals(1, delivered.abandonedCount(),
                    "and what came back is a reclaimed message, so the sweep really happened");
        }
    }

    @Test
    @DisplayName("a non-persistent queue's sweep writes nothing at all")
    void aNonPersistentSweepWritesNothing() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(new QueueConfig("FAST", false,
                    QueueConfig.DEFAULT_MAX_REDELIVERY, null, Duration.ofSeconds(30)));
            leaseAll(manager, "FAST", 20);
            clock.advance(Duration.ofSeconds(31));
            long forcesBefore = manager.forceCount();

            assertEquals(20, manager.runHousekeeping());

            assertEquals(forcesBefore, manager.forceCount(),
                    "there is no log record for a queue that has no log");
            assertEquals(20, manager.queueStats("FAST").orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("the counts a sweep wrote are on the disk before the messages come back")
    void theSweepIsDurableBeforeItIsVisible() throws Exception {
        // The line the forces draw, which batching them must not move. The messages are visible
        // again only after the one force, so a crash cannot hand back work with its attempt
        // uncounted -- which on a consumer that crashes on the same message every time is the
        // difference between dead-lettering it and looping on it for ever.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            leaseAll(manager, ORDERS, 20);
            clock.advance(Duration.ofSeconds(31));
            assertEquals(20, manager.runHousekeeping());
            manager.stopAbruptly();
        }

        try (QueueManager reopened = open()) {
            List<Message> recovered = new ArrayList<>();
            Optional<Message> next;
            while ((next = reopened.get(ORDERS)).isPresent()) {
                recovered.add(next.get());
            }
            assertEquals(20, recovered.size(), "every reclaimed message survived the kill");
            assertTrue(recovered.stream().allMatch(m -> m.abandonedCount() >= 1),
                    "and each remembers the delivery nobody answered for: "
                            + recovered.stream().map(Message::abandonedCount).toList());
        }
    }

    @Test
    @DisplayName("an expired message's pin goes with it, or the log can never be pruned")
    void anExpirySweepForgetsWhatItRemoved() throws Exception {
        // Not about batching, and tested here because mutation testing found nothing covering it --
        // it was uncovered before this change too. A message's put record is pinned against pruning
        // while the message might still be read. An expiry that removes the message but keeps the
        // pin leaves a segment that can never be dropped, so a queue of short-lived messages grows
        // its log for ever while reporting a depth of zero.
        try (QueueManager manager = open()) {
            manager.defineQueue(leasedFor30s(ORDERS));
            for (int i = 0; i < 10; i++) {
                manager.put(ORDERS, bytes("perishable-" + i),
                        QueueManager.PutOptions.defaults().withTimeToLive(Duration.ofSeconds(10)));
            }
            assertEquals(10, manager.logStats().liveMessages(),
                    "ten messages, ten pinned put records");
            clock.advance(Duration.ofSeconds(31));

            manager.runHousekeeping();

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "the expired messages have gone");
            assertEquals(0, manager.logStats().liveMessages(),
                    "and so have the pins holding their records in the log");
        }
    }

    @Test
    @DisplayName("a sweep that dead-letters shares the force with the rest of it")
    void aDeadLetteringSweepStillBatches() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(DLQ));
            // One abandoned delivery is all this queue allows, so every lapse here is a move.
            manager.defineQueue(new QueueConfig(ORDERS, true, QueueConfig.DEFAULT_MAX_REDELIVERY, 0,
                    DLQ, Duration.ofSeconds(30)));
            leaseAll(manager, ORDERS, 10);
            clock.advance(Duration.ofSeconds(31));
            long forcesBefore = manager.forceCount();

            assertEquals(10, manager.runHousekeeping());

            assertEquals(1, manager.forceCount() - forcesBefore,
                    "ten dead-letter moves, thirty records, one force");
            assertEquals(10, manager.queueStats(DLQ).orElseThrow().depth(),
                    "and all ten are on the dead letter queue");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }
}
