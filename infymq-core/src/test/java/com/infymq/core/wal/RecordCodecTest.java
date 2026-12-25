package com.infymq.core.wal;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Round-trips every record type, including the awkward encodings. */
class RecordCodecTest {

    private static LogRecord roundTrip(LogRecord record) throws IOException {
        byte[] encoded = RecordCodec.encode(record);
        return RecordCodec.decode(encoded, 0, encoded.length);
    }

    @Test
    @DisplayName("a put survives encoding with its properties and body intact")
    void roundTripsPut() throws IOException {
        Map<String, String> props = new LinkedHashMap<>();
        props.put("correlationId", "abc-123");
        props.put("replyTo", "REPLY.QUEUE");
        LogRecord.Put original = new LogRecord.Put(7L, 42L, "ORDERS", (byte) 9,
                1_700_000_000_000L, 1_700_000_060_000L, 3, props, "payload".getBytes(StandardCharsets.UTF_8));

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(original);

        assertEquals(7L, decoded.txnId());
        assertEquals(42L, decoded.messageId());
        assertEquals("ORDERS", decoded.queue());
        assertEquals((byte) 9, decoded.priority());
        assertEquals(1_700_000_000_000L, decoded.enqueueTime());
        assertEquals(1_700_000_060_000L, decoded.expiryTime());
        assertEquals(3, decoded.redeliveryCount());
        assertEquals(props, decoded.properties());
        assertArrayEquals("payload".getBytes(StandardCharsets.UTF_8), decoded.body());
    }

    @Test
    @DisplayName("an empty body and no properties are not confused with absent fields")
    void roundTripsEmptyBodyAndProperties() throws IOException {
        LogRecord.Put original = new LogRecord.Put(LogRecord.AUTOCOMMIT, 1L, "Q", (byte) 0,
                1L, 0L, 0, Map.of(), new byte[0]);

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(original);

        assertEquals(0, decoded.body().length);
        assertEquals(Map.of(), decoded.properties());
    }

    @Test
    @DisplayName("non-ASCII queue names and property values survive the round trip")
    void roundTripsNonAsciiText() throws IOException {
        LogRecord.Put original = new LogRecord.Put(LogRecord.AUTOCOMMIT, 1L, "ORDERS.\u00dcBER", (byte) 4,
                1L, 0L, 0, Map.of("note", "\u0915\u094d\u092f\u0942 \u2014 fine"), new byte[]{1, 2, 3});

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(original);

        assertEquals("ORDERS.\u00dcBER", decoded.queue());
        assertEquals("\u0915\u094d\u092f\u0942 \u2014 fine", decoded.properties().get("note"));
    }

    @Test
    @DisplayName("a body larger than the 64 KiB writeUTF ceiling is not truncated")
    void roundTripsLargeBody() throws IOException {
        byte[] large = new byte[200_000];
        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) (i % 251);
        }
        LogRecord.Put original = new LogRecord.Put(LogRecord.AUTOCOMMIT, 1L, "Q", (byte) 4,
                1L, 0L, 0, Map.of("big", "x".repeat(100_000)), large);

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(original);

        assertArrayEquals(large, decoded.body());
        assertEquals(100_000, decoded.properties().get("big").length());
    }

    @Test
    @DisplayName("the control records round trip")
    void roundTripsControlRecords() throws IOException {
        assertEquals(new LogRecord.Ack(5L, "Q", 9L), roundTrip(new LogRecord.Ack(5L, "Q", 9L)));
        assertEquals(new LogRecord.Redeliver("Q", 9L, 2, 7),
                roundTrip(new LogRecord.Redeliver("Q", 9L, 2, 7)));
        assertEquals(new LogRecord.TxnCommit(5L), roundTrip(new LogRecord.TxnCommit(5L)));
        assertEquals(new LogRecord.TxnRollback(5L), roundTrip(new LogRecord.TxnRollback(5L)));
        assertEquals(new LogRecord.QueueDefine("Q", 5, 100, "DLQ", 30_000L),
                roundTrip(new LogRecord.QueueDefine("Q", 5, 100, "DLQ", 30_000L)));
    }

    @Test
    @DisplayName("a put carries the delivery its sender claimed it under")
    void roundTripsADeliveryKey() throws IOException {
        DeliveryKey key = DeliveryKey.of("container-7", "producer-link",
                "tag-1".getBytes(StandardCharsets.UTF_8));
        LogRecord.Put put = new LogRecord.Put(0L, 9L, "Q", (byte) 4, 100L, 0L, 0,
                Map.of(), "body".getBytes(StandardCharsets.UTF_8), key);

        LogRecord.Put read = (LogRecord.Put) roundTrip(put);
        assertEquals(key, read.deliveryKey());
        assertArrayEquals("tag-1".getBytes(StandardCharsets.UTF_8), read.deliveryKey().tag());
        assertEquals(new LogRecord.DeliverySettled(key),
                roundTrip(new LogRecord.DeliverySettled(key)));
    }

    @Test
    @DisplayName("a put nobody claimed says so, rather than carrying an empty claim")
    void anUnclaimedPutHasNoKey() throws IOException {
        LogRecord.Put put = new LogRecord.Put(0L, 9L, "Q", (byte) 4, 100L, 0L, 0,
                Map.of(), "body".getBytes(StandardCharsets.UTF_8));

        assertNull(((LogRecord.Put) roundTrip(put)).deliveryKey(),
                "no claim and an empty claim are different, and only one of them is legal");
    }

    @Test
    @DisplayName("a put written before delivery keys existed still reads")
    void readsAPutFromAnOlderLog() throws IOException {
        // The old encoding simply ended after the body, with no flag byte. Chopping it off is
        // exactly what such a record looks like, and a broker carrying this change has to be able
        // to open a data directory written by one that did not -- otherwise an upgrade becomes a
        // migration, for a field almost no record carries.
        byte[] current = RecordCodec.encode(new LogRecord.Put(0L, 9L, "Q", (byte) 4, 100L, 0L, 0,
                Map.of("k", "v"), "body".getBytes(StandardCharsets.UTF_8)));
        byte[] older = java.util.Arrays.copyOf(current, current.length - 1);

        LogRecord.Put read = (LogRecord.Put) RecordCodec.decode(older, 0, older.length);
        assertEquals(9L, read.messageId());
        assertEquals(Map.of("k", "v"), read.properties());
        assertNull(read.deliveryKey());
    }

    @Test
    @DisplayName("a corrupt delivery tag is refused rather than trusted")
    void refusesANonsenseTag() throws IOException {
        byte[] good = RecordCodec.encode(new LogRecord.DeliverySettled(
                DeliveryKey.of("c", "l", new byte[] {1, 2, 3})));
        byte[] bad = good.clone();
        // The tag length is the last four bytes before the tag itself.
        bad[bad.length - 4] = 0x7F;

        assertThrows(CorruptLogException.class, () -> RecordCodec.decode(bad, 0, bad.length));
    }

    @Test
    @DisplayName("an unknown record type is rejected rather than skipped")
    void rejectsUnknownRecordType() {
        byte[] bogus = {99, 0, 0, 0, 0};

        assertThrows(CorruptLogException.class, () -> RecordCodec.decode(bogus, 0, bogus.length));
    }
}
