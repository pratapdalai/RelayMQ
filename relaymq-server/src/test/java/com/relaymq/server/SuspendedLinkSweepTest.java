package com.relaymq.server;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.api.selector.Selector;
import com.relaymq.core.QueueManager;
import com.relaymq.core.QueueManager.Leased;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.amqp.AmqpLinkRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The housekeeping tick really does give up the holds that have run out.
 *
 * <p>One line of scheduling, and until the broker's clock was threaded through the link registry it
 * could not be asserted at all: the registry read the wall clock while the core read the clock it
 * was opened with, so a test could only make a hold run out by really waiting a minute. Mutation
 * testing had that line as its last survivor — making {@code sweepSuspendedLinks} do nothing broke
 * no test anywhere.
 *
 * <p>What it asserts is the registry's own record going away, not the messages coming back. The
 * messages come back either way: a held delivery's lease carries the same deadline as the
 * suspension, so the core's sweep returns them in the same tick whatever this does. The record is
 * the part only this can clear, and leaving it means a link that reattaches later is told it can
 * resume a delivery somebody else now has.
 *
 * <p>The suspension is filed directly rather than through a client, because the alternative is a
 * real AMQP consumer asking for a hold and then dropping its socket — a great deal of machinery for
 * one line. What that line calls is covered frame by frame in {@code AmqpConsumerRecoveryTest}.
 */
@Timeout(60)
class SuspendedLinkSweepTest {

    private static final String ORDERS = "ORDERS";
    private static final Duration HOLD = Duration.ofSeconds(60);

    @TempDir
    Path tempDir;

    private final TestClock clock = TestClock.startingAt(1_700_000_000_000L);

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void setUp() throws Exception {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        // ephemeral() sweeps every second, which is the schedule under test.
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());
        manager.defineQueue(QueueConfig.persistent(ORDERS));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private static void awaitTrue(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 20_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        fail("timed out waiting for " + what);
    }

    @Test
    @DisplayName("a hold that ran out is given up by the broker's own housekeeping")
    void theHousekeepingTickGivesUpAnExpiredHold() throws Exception {
        List<AmqpLinkRegistry.HeldDelivery> held = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            manager.put(ORDERS, ("order-" + i).getBytes(StandardCharsets.UTF_8));
        }
        for (int i = 0; i < 5; i++) {
            Leased delivered = manager.take(ORDERS, Selector.ALL).orElseThrow().leased();
            assertTrue(manager.holdDelivery(delivered, HOLD),
                    "the core keeps the delivery for a consumer that asked to be waited for");
            held.add(new AmqpLinkRegistry.HeldDelivery(
                    new Binary(("tag-" + i).getBytes(StandardCharsets.UTF_8)), delivered));
        }
        server.suspendedLinks().suspend(new AmqpLinkRegistry.LinkId("app", "fulfilment", "consumer", ORDERS),
                held, HOLD, clock.millis());
        assertEquals(1, server.suspendedLinks().suspendedLinkCount());
        assertEquals(5, manager.heldDeliveryCount());

        clock.advance(Duration.ofSeconds(61));

        awaitTrue("the broker to give up a suspension nothing can resume",
                () -> server.suspendedLinks().suspendedLinkCount() == 0);
        awaitTrue("the messages to be back on the queue",
                () -> manager.queueStats(ORDERS).orElseThrow().depth() == 5);
        assertEquals(0, manager.heldDeliveryCount(),
                "and nothing is being kept for a link that never came back");
    }
}
