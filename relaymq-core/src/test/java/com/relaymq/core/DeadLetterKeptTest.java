package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A dead letter queue is where a message waits for somebody to look at it, so looking must not be what
 * loses it.
 *
 * <p>It arrives with the counts it was given up on for. Up to 0.3.4 those were held against it again:
 * the first delivery from the dead letter queue that ended without an answer took it past the limit,
 * and with no further queue to move it to it was thrown away.
 */
class DeadLetterKeptTest {

    private static final String ORDERS = "ORDERS";
    private static final String DEAD = QueueConfig.DEFAULT_DEAD_LETTER_QUEUE;

    @TempDir
    Path directory;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(directory, WriteAheadLog.Config.durable(), clock);
    }

    @AfterEach
    void close() throws IOException {
        manager.close();
    }

    private void restart() throws IOException {
        close();
        open();
    }

    /** Takes the next message of a queue and says nothing about it until its lease has run out. */
    private Message takeAndVanish(String queue) throws IOException {
        Message taken = manager.get(queue).orElseThrow();
        clock.advance(Duration.ofSeconds(31));
        manager.runHousekeeping();
        return taken;
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    private void giveUpOnOneThatNobodyAnswersFor(String deadLetterQueue) throws IOException {
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, 2, deadLetterQueue,
                Duration.ofSeconds(30)));
        manager.put(ORDERS, new byte[] {1});
        for (int i = 0; i < 3; i++) {
            takeAndVanish(ORDERS);
        }
        assertEquals(1, depth(deadLetterQueue));
    }

    @Test
    @DisplayName("a dead letter queue the broker made keeps a message however often it is looked at")
    void theBrokersOwnNeverGivesUp() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, new byte[] {1});
        for (int i = 0; i < 101; i++) {
            takeAndVanish(ORDERS);
        }
        assertEquals(1, depth(DEAD));

        for (int i = 0; i < 150; i++) {
            takeAndVanish(DEAD);
            assertEquals(1, depth(DEAD), "lost at look " + (i + 1));
        }
        for (int i = 0; i < 10; i++) {
            manager.negativeAcknowledge(DEAD, manager.get(DEAD).orElseThrow().id());
        }
        assertEquals(1, depth(DEAD));
    }

    @Test
    @DisplayName("one that somebody defined counts from when the message reached it")
    void aDefinedOneStartsCounting() throws IOException {
        // Two looks and no more, with nowhere to send it after that: what its owner asked for.
        manager.defineQueue(new QueueConfig("ORDERS.DLQ", true, 1, 2, null, Duration.ofSeconds(30)));
        giveUpOnOneThatNobodyAnswersFor("ORDERS.DLQ");

        takeAndVanish("ORDERS.DLQ");
        takeAndVanish("ORDERS.DLQ");
        assertEquals(1, depth("ORDERS.DLQ"));
        takeAndVanish("ORDERS.DLQ");
        assertEquals(0, depth("ORDERS.DLQ"));
    }

    @Test
    @DisplayName("and the failures a consumer reported before it got there are not failures there")
    void reportedFailuresStartAgainToo() throws IOException {
        manager.defineQueue(new QueueConfig("ORDERS.DLQ", true, 1, 100, null, Duration.ofSeconds(30)));
        manager.defineQueue(new QueueConfig(ORDERS, true, 3, "ORDERS.DLQ", Duration.ofSeconds(30)));
        manager.put(ORDERS, new byte[] {1});
        for (int i = 0; i < 4; i++) {
            manager.negativeAcknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id());
        }
        assertEquals(1, depth("ORDERS.DLQ"));

        // Not even a failure: up to 0.3.4 this alone was the end of it.
        takeAndVanish("ORDERS.DLQ");
        assertEquals(1, depth("ORDERS.DLQ"));
        manager.negativeAcknowledge("ORDERS.DLQ", manager.get("ORDERS.DLQ").orElseThrow().id());
        assertEquals(1, depth("ORDERS.DLQ"));
        manager.negativeAcknowledge("ORDERS.DLQ", manager.get("ORDERS.DLQ").orElseThrow().id());
        assertEquals(0, depth("ORDERS.DLQ"));
    }

    @Test
    @DisplayName("a restart changes neither what a dead letter is counted for nor what it has left")
    void theCountsSurviveARestart() throws IOException {
        manager.defineQueue(new QueueConfig("ORDERS.DLQ", true, 1, 2, null, Duration.ofSeconds(30)));
        giveUpOnOneThatNobodyAnswersFor("ORDERS.DLQ");
        restart();

        Message dead = takeAndVanish("ORDERS.DLQ");
        assertEquals(3, dead.abandonedCount());
        assertEquals(0, dead.abandonmentsHere());
        restart();
        takeAndVanish("ORDERS.DLQ");
        assertEquals(1, depth("ORDERS.DLQ"));
        takeAndVanish("ORDERS.DLQ");
        assertEquals(0, depth("ORDERS.DLQ"));
    }

    @Test
    @DisplayName("and one that is only defined much like the broker's own keeps to the limit it was given")
    void aLimitSomebodyChose() throws IOException {
        manager.defineQueue(new QueueConfig(ORDERS, true, Integer.MAX_VALUE, 2, null,
                Duration.ofSeconds(30)));
        manager.put(ORDERS, new byte[] {1});
        for (int i = 0; i < 3; i++) {
            assertEquals(1, depth(ORDERS));
            takeAndVanish(ORDERS);
        }
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("a dead letter from an older log, which counts from its arrival, is given no more than that")
    void countsInAnOlderLog() throws IOException {
        manager.defineQueue(new QueueConfig("ORDERS.DLQ", true, 1, 2, null, Duration.ofSeconds(30)));
        close();
        try (WriteAheadLog log = WriteAheadLog.open(directory.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> { });
            log.append(new LogRecord.Put(LogRecord.AUTOCOMMIT, 7, "ORDERS.DLQ", (byte) 4,
                    1_700_000_000_000L, 0, 0, Map.of(
                            Message.SOURCE_QUEUE, PropertyValue.of(ORDERS),
                            "RELAYMQ_RedeliveryCount", PropertyValue.of(6),
                            "RELAYMQ_AbandonedCount", PropertyValue.of(101)), new byte[] {1}));
            log.append(new LogRecord.Redeliver("ORDERS.DLQ", 7, 0, 1));
            log.sync();
        }
        open();

        Message dead = takeAndVanish("ORDERS.DLQ");
        assertEquals(1, dead.abandonmentsHere());
        assertEquals(0, dead.redeliveriesHere());
        assertEquals(102, dead.abandonedCount());
        assertEquals(1, depth("ORDERS.DLQ"));
        takeAndVanish("ORDERS.DLQ");
        assertEquals(0, depth("ORDERS.DLQ"));
    }

    @Test
    @DisplayName("a queue that only happens to have no limit on failures still gives up on silence")
    void onlyWithNowhereToSendIt() throws IOException {
        // As the broker's own in everything else, the limit on silence included.
        manager.defineQueue(new QueueConfig(ORDERS, true, Integer.MAX_VALUE,
                QueueConfig.DEFAULT_MAX_ABANDONED, DEAD, Duration.ofSeconds(30)));
        manager.put(ORDERS, new byte[] {1});
        for (int i = 0; i < 101; i++) {
            takeAndVanish(ORDERS);
        }
        assertEquals(1, depth(DEAD));
        assertTrue(manager.get(ORDERS).isEmpty());
    }

    @Test
    @DisplayName("no client can buy a message more attempts by saying how many it has had")
    void whereItCameFromIsTheBrokersToSay() throws IOException {
        manager.defineQueue(new QueueConfig(ORDERS, true, 1, DEAD, Duration.ofSeconds(30)));
        manager.put(ORDERS, new byte[] {1}, PutOptions.defaults().withProperties(Map.of(
                "RELAYMQ_SourceQueue", PropertyValue.of("X"),
                "RELAYMQ_RedeliveryCount", PropertyValue.of(1_000))));
        for (int i = 0; i < 2; i++) {
            Message taken = manager.get(ORDERS).orElseThrow();
            assertEquals(Map.of("RELAYMQ_RedeliveryCount", PropertyValue.of(1_000)), taken.properties());
            manager.negativeAcknowledge(ORDERS, taken.id());
        }
        assertEquals(1, depth(DEAD));
    }
}
