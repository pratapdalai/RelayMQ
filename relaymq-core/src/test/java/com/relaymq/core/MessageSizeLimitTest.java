package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.RecordCodec;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The size a message may be, counting what goes with it.
 *
 * <p>A message is stored once and then sent: to a consumer, and to every replica as a log record.
 * One that is too large to be sent has to be refused while its producer is still there to be told.
 */
class MessageSizeLimitTest {

    private static final String ORDERS = "ORDERS";
    private static final int LIMIT = QueueManager.MAX_MESSAGE_BYTES;

    @TempDir
    Path directory;

    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(directory);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
    }

    @AfterEach
    void close() throws IOException {
        manager.close();
    }

    /** Properties that come to exactly {@code bytes} in a record. */
    private static Map<String, PropertyValue> propertiesOf(int bytes) {
        // Four for the count, four and one for the name "p", one for the type, four for the value.
        return Map.of("p", PropertyValue.of("x".repeat(bytes - 14)));
    }

    private static PutOptions with(Map<String, PropertyValue> properties) {
        return PutOptions.defaults().withProperties(properties);
    }

    @Test
    @DisplayName("a message at the limit is taken, and one byte more is refused and leaves nothing")
    void theLimitCountsPropertiesAndName() throws IOException {
        int name = 4 + ORDERS.length();
        int properties = 100_000;
        byte[] fits = new byte[LIMIT - name - properties];
        manager.put(ORDERS, fits, with(propertiesOf(properties)));
        long end = manager.nextSequence();

        MessageTooLargeException refusal = assertThrows(MessageTooLargeException.class,
                () -> manager.put(ORDERS, new byte[fits.length + 1], with(propertiesOf(properties))));

        assertEquals("a message to ORDERS comes to " + (LIMIT + 1) + " bytes with its properties, and "
                + "the limit is " + LIMIT, refusal.getMessage());
        assertEquals(end, manager.nextSequence(), "nothing is written for a message that is refused");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a body has a limit of its own, which is what a native client will read")
    void aBodyHasItsOwnLimit() throws IOException {
        manager.put(ORDERS, new byte[QueueManager.MAX_BODY_BYTES]);

        MessageTooLargeException refusal = assertThrows(MessageTooLargeException.class,
                () -> manager.put(ORDERS, new byte[QueueManager.MAX_BODY_BYTES + 1]));
        assertEquals("a message to ORDERS has a body of " + (QueueManager.MAX_BODY_BYTES + 1)
                + " bytes, and the limit is " + QueueManager.MAX_BODY_BYTES, refusal.getMessage());
    }

    @Test
    @DisplayName("the name a sender gives a delivery counts, because the record carries it")
    void theDeliveryKeyCounts() throws IOException {
        // An AMQP container and link are named by the sender, and nothing else limits the names.
        DeliveryKey key = DeliveryKey.of("container", "l".repeat(10_000), new byte[] {1, 2, 3});
        int keyBytes = 4 + 9 + 4 + 10_000 + 4 + 3;
        int properties = 100_000;
        int fits = LIMIT - 4 - ORDERS.length() - properties - keyBytes;
        PutOptions options = with(propertiesOf(properties)).forDelivery(key);

        assertThrows(MessageTooLargeException.class,
                () -> manager.put(ORDERS, new byte[fits + 1], options));

        long at = manager.nextSequence();
        manager.put(ORDERS, new byte[fits], options);
        int record = manager.readReplicationRecords(at, 1, Integer.MAX_VALUE).get(0).length;
        assertTrue(record > LIMIT && record < LIMIT + 1_024, "the limit is on what the record "
                + "holds, and the rest of it is a few fixed fields; this came to " + record);
    }

    @Test
    @DisplayName("a message that costs no disk is held to it too, because it is still sent")
    void appliesToNonPersistentQueues() throws IOException {
        manager.defineQueue(QueueConfig.nonPersistent("TRANSIENT"));

        assertThrows(MessageTooLargeException.class,
                () -> manager.put("TRANSIENT", new byte[LIMIT], PutOptions.defaults()));
    }

    @Test
    @DisplayName("a publication counts the names of the durable subscriptions it goes to")
    void aPublicationCountsItsSubscribers() throws IOException {
        int properties = 100_000;
        PutOptions options = with(propertiesOf(properties));
        manager.createSubscription(new Subscription("one", TopicFilter.parse("prices/#"), "", true));
        byte[] fits = new byte[LIMIT - 4 - "prices/oil".length() - properties
                - 4 - "one".length() - 8];
        assertEquals(1, manager.publish("prices/oil", fits, options).delivered());

        // In no record, so there is nothing for its name to make too long.
        manager.createSubscription(
                new Subscription("passing", TopicFilter.parse("prices/#"), "", false));
        assertEquals(2, manager.publish("prices/oil", fits, options).delivered());

        manager.createSubscription(new Subscription("two", TopicFilter.parse("prices/#"), "", true));
        assertThrows(MessageTooLargeException.class,
                () -> manager.publish("prices/oil", fits, options));
        assertEquals(2, manager.queueStats(Subscription.queueNameOf("one")).orElseThrow().depth(),
                "refused for one is refused for all");
    }

    @Test
    @DisplayName("the size is counted as the log writes it, for every kind of property")
    void countsWhatTheLogWrites() {
        Map<String, PropertyValue> properties = new LinkedHashMap<>();
        properties.put("boolean", PropertyValue.of(true));
        properties.put("byte", PropertyValue.of((byte) 1));
        properties.put("short", PropertyValue.of((short) 1));
        properties.put("int", PropertyValue.of(1));
        properties.put("long", PropertyValue.of(1L));
        properties.put("float", PropertyValue.of(1f));
        properties.put("double", PropertyValue.of(1d));
        properties.put("string", PropertyValue.of("plain"));
        properties.put("größe", PropertyValue.of("\u20ac\u0101 \ud83d\ude00"));

        assertEquals(recordBytes("Q", Map.of()) + RecordCodec.encodedSize(properties)
                - RecordCodec.encodedSize(Map.of()), recordBytes("Q", properties));
        assertEquals(recordBytes("Q", Map.of()) + 5, recordBytes("Q\u20ac\u0101", Map.of()));
        assertEquals(4 + 6, RecordCodec.encodedSize("Q\u20ac\u0101"));
        assertTrue(RecordCodec.encodedSize("\ud83d") >= 4 + 1, "half a pair is written as one byte");
    }

    private static int recordBytes(String queue, Map<String, PropertyValue> properties) {
        return RecordCodec.encode(new LogRecord.Put(0, 1, queue, (byte) 4, 0, 0, 0, properties,
                new byte[0], null, 0)).length;
    }

    @Test
    @DisplayName("whatever the limit, a batch is the next records with none left out")
    void batchesHaveNoGaps() throws IOException {
        // Segments of a few records each, holding large ones beside small, so that the limit falls
        // in the middle of a segment whose successor begins with something that would still fit.
        try (QueueManager segmented = QueueManager.open(directory.resolve("segmented"),
                new WriteAheadLog.Config(SyncPolicy.NEVER, 4_096, 1_000), Clock.systemUTC())) {
            segmented.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 40; i++) {
                segmented.put(ORDERS, new byte[i % 3 == 0 ? 10 : i % 7 == 0 ? 3_000 : 900]);
            }
            List<byte[]> all = segmented.readReplicationRecords(0, 1_000, Integer.MAX_VALUE);
            assertEquals(segmented.nextSequence(), all.size());

            for (int from = 0; from < all.size(); from++) {
                for (int limit = 1; limit < 12_000; limit += 250) {
                    List<byte[]> batch = segmented.readReplicationRecords(from, 1_000, limit);
                    assertTrue(!batch.isEmpty(), "from " + from + " limit " + limit);
                    for (int i = 0; i < batch.size(); i++) {
                        assertArrayEquals(all.get(from + i), batch.get(i), "record " + i
                                + " of a batch from " + from + " with a limit of " + limit);
                    }
                }
            }
        }
    }

    @Test
    @DisplayName("records are handed to a replica up to the limit and not one past it")
    void batchesStopBeforeTheLimit() throws IOException {
        for (int i = 0; i < 6; i++) {
            manager.put(ORDERS, new byte[1_000]);
        }
        long from = manager.nextSequence() - 6;
        List<byte[]> all = manager.readReplicationRecords(from, 100, Integer.MAX_VALUE);
        assertEquals(6, all.size());
        int three = all.get(0).length + all.get(1).length + all.get(2).length;

        assertEquals(3, manager.readReplicationRecords(from, 100, three).size(), "exactly full");
        assertEquals(2, manager.readReplicationRecords(from, 100, three - 1).size(),
                "the third would not have fitted, and an answer too long is no answer");
        assertEquals(1, manager.readReplicationRecords(from, 100, 10).size(),
                "but one larger than the limit still goes, alone, or it would never go");
        assertEquals(2, manager.readReplicationRecords(from, 2, Integer.MAX_VALUE).size());
    }
}
