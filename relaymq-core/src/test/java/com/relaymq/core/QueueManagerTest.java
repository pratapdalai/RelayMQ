package com.relaymq.core;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The everyday contract: put, get, acknowledge, ordering, and transaction visibility. */
class QueueManagerTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private MutableClock clock;
    private QueueManager manager;

    @BeforeEach
    void setUp() throws IOException {
        clock = MutableClock.startingAt(1_700_000_000_000L);
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
    }

    @AfterEach
    void tearDown() throws IOException {
        manager.close();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("a message that was put comes back with its body intact")
    void putThenGetReturnsTheMessage() throws IOException {
        long id = manager.put(ORDERS, bytes("order-1"));

        Message received = manager.get(ORDERS).orElseThrow();

        assertEquals(id, received.id());
        assertArrayEquals(bytes("order-1"), received.body());
        assertEquals(ORDERS, received.queue());
        assertTrue(received.persistent());
    }

    @Test
    @DisplayName("an empty queue yields nothing rather than blocking or failing")
    void getOnEmptyQueueReturnsEmpty() throws IOException {
        assertEquals(Optional.empty(), manager.get(ORDERS));
    }

    @Test
    @DisplayName("a message stays off the ready set while a consumer holds it")
    void inFlightMessageIsNotDeliveredTwice() throws IOException {
        manager.put(ORDERS, bytes("only-one"));

        manager.get(ORDERS).orElseThrow();

        assertEquals(Optional.empty(), manager.get(ORDERS),
                "a second consumer must not be handed a message that is already out");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
    }

    @Test
    @DisplayName("acknowledging drops the message for good")
    void acknowledgeRemovesTheMessage() throws IOException {
        long id = manager.put(ORDERS, bytes("order-1"));
        manager.get(ORDERS).orElseThrow();

        assertTrue(manager.acknowledge(ORDERS, id));

        QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
        assertEquals(0, stats.depth());
        assertEquals(0, stats.inFlight());
        assertEquals(1, stats.totalAcknowledged());
    }

    @Test
    @DisplayName("acknowledging something nobody holds reports that it had no effect")
    void acknowledgeUnknownMessageReturnsFalse() throws IOException {
        assertFalse(manager.acknowledge(ORDERS, 9_999L));
    }

    @Test
    @DisplayName("higher priority is delivered first, and arrival order breaks ties")
    void deliversByPriorityThenArrival() throws IOException {
        manager.put(ORDERS, bytes("normal-first"), QueueManager.PutOptions.defaults().withPriority(4));
        manager.put(ORDERS, bytes("normal-second"), QueueManager.PutOptions.defaults().withPriority(4));
        manager.put(ORDERS, bytes("urgent"), QueueManager.PutOptions.defaults().withPriority(9));
        manager.put(ORDERS, bytes("bulk"), QueueManager.PutOptions.defaults().withPriority(1));

        List<String> order = List.of(
                new String(manager.get(ORDERS).orElseThrow().body()),
                new String(manager.get(ORDERS).orElseThrow().body()),
                new String(manager.get(ORDERS).orElseThrow().body()),
                new String(manager.get(ORDERS).orElseThrow().body()));

        assertEquals(List.of("urgent", "normal-first", "normal-second", "bulk"), order);
    }

    @Test
    @DisplayName("message properties are carried through unchanged")
    void carriesProperties() throws IOException {
        Map<String, PropertyValue> props = Map.of(
                "correlationId", PropertyValue.of("abc-123"),
                "replyTo", PropertyValue.of("REPLY.Q"));
        manager.put(ORDERS, bytes("x"), QueueManager.PutOptions.defaults().withProperties(props));

        assertEquals(props, manager.get(ORDERS).orElseThrow().properties());
    }

    @Test
    @DisplayName("putting to a queue that does not exist is refused")
    void refusesUnknownQueue() {
        assertThrows(IllegalArgumentException.class, () -> manager.put("NO.SUCH.QUEUE", bytes("x")));
    }

    @Test
    @DisplayName("defining the same queue twice is refused")
    void refusesDuplicateQueue() {
        assertThrows(IllegalStateException.class, () -> manager.defineQueue(QueueConfig.persistent(ORDERS)));
    }

    @Test
    @DisplayName("a transactional put stays invisible until the transaction commits")
    void transactionalPutIsInvisibleUntilCommit() throws IOException {
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("pending"), QueueManager.PutOptions.defaults().inTransaction(txn));

        assertEquals(Optional.empty(), manager.get(ORDERS), "uncommitted work must not be deliverable");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());

        manager.commit(txn);

        assertEquals("pending", new String(manager.get(ORDERS).orElseThrow().body()));
    }

    @Test
    @DisplayName("a rolled back put never becomes visible")
    void rolledBackPutNeverAppears() throws IOException {
        long txn = manager.beginTransaction();
        manager.put(ORDERS, bytes("doomed"), QueueManager.PutOptions.defaults().inTransaction(txn));
        manager.rollback(txn);

        assertEquals(Optional.empty(), manager.get(ORDERS));
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("several puts in one transaction all appear together")
    void transactionIsAllOrNothing() throws IOException {
        long txn = manager.beginTransaction();
        for (int i = 0; i < 5; i++) {
            manager.put(ORDERS, bytes("batch-" + i), QueueManager.PutOptions.defaults().inTransaction(txn));
        }

        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        manager.commit(txn);
        assertEquals(5, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("rolling back an acknowledgement puts the message back for redelivery")
    void rolledBackAcknowledgementRedelivers() throws IOException {
        long id = manager.put(ORDERS, bytes("work"));
        manager.get(ORDERS).orElseThrow();

        long txn = manager.beginTransaction();
        assertTrue(manager.acknowledge(ORDERS, id, txn));
        manager.rollback(txn);

        Message redelivered = manager.get(ORDERS).orElseThrow();
        assertEquals(id, redelivered.id());
        assertEquals(1, redelivered.redeliveryCount(),
                "a consumer that rolled back has had one failed attempt");
    }

    @Test
    @DisplayName("committing an acknowledgement drops the message")
    void committedAcknowledgementRemovesMessage() throws IOException {
        long id = manager.put(ORDERS, bytes("work"));
        manager.get(ORDERS).orElseThrow();

        long txn = manager.beginTransaction();
        manager.acknowledge(ORDERS, id, txn);
        manager.commit(txn);

        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(Optional.empty(), manager.get(ORDERS));
    }

    @Test
    @DisplayName("a message past its time to live is never delivered")
    void expiredMessageIsNotDelivered() throws IOException {
        manager.put(ORDERS, bytes("perishable"),
                QueueManager.PutOptions.defaults().withTimeToLive(Duration.ofSeconds(10)));

        clock.advance(Duration.ofSeconds(11));

        assertEquals(Optional.empty(), manager.get(ORDERS));
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a message inside its time to live is delivered normally")
    void unexpiredMessageIsDelivered() throws IOException {
        manager.put(ORDERS, bytes("fresh"),
                QueueManager.PutOptions.defaults().withTimeToLive(Duration.ofSeconds(10)));

        clock.advance(Duration.ofSeconds(9));

        assertEquals("fresh", new String(manager.get(ORDERS).orElseThrow().body()));
    }

    @Test
    @DisplayName("a non-persistent queue accepts and delivers messages without logging them")
    void nonPersistentQueueWorksWithoutLogging() throws IOException {
        manager.defineQueue(QueueConfig.nonPersistent("SCRATCH"));

        long id = manager.put("SCRATCH", bytes("ephemeral"));
        Message received = manager.get("SCRATCH").orElseThrow();

        assertEquals(id, received.id());
        assertFalse(received.persistent());
        assertTrue(manager.acknowledge("SCRATCH", id));
    }
}
