package com.relaymq.core.wal;

import com.relaymq.api.PropertyType;

import com.relaymq.api.PropertyValue;

import com.relaymq.core.Membership;
import com.relaymq.api.txn.Xid;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Round-trips every record type, including the awkward encodings. */
class RecordCodecTest {

    private static LogRecord roundTrip(LogRecord record) throws IOException {
        byte[] encoded = RecordCodec.encode(record);
        return RecordCodec.decode(encoded, 0, encoded.length);
    }

    @Test
    @DisplayName("a put survives encoding with its properties and body intact")
    void roundTripsPut() throws IOException {
        Map<String, PropertyValue> props = new LinkedHashMap<>();
        props.put("correlationId", PropertyValue.of("abc-123"));
        props.put("replyTo", PropertyValue.of("REPLY.QUEUE"));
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
    @DisplayName("every property type survives the log, as the type it went in as")
    void everyPropertyTypeRoundTrips() throws IOException {
        Map<String, PropertyValue> props = new LinkedHashMap<>();
        props.put("boolean", PropertyValue.of(true));
        props.put("byte", PropertyValue.of((byte) -7));
        props.put("short", PropertyValue.of((short) -300));
        props.put("int", PropertyValue.of(70_000));
        props.put("long", PropertyValue.of(-5_000_000_000L));
        props.put("float", PropertyValue.of(1.5f));
        props.put("double", PropertyValue.of(2.25d));
        props.put("string", PropertyValue.of("ACME"));

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(new LogRecord.Put(
                LogRecord.AUTOCOMMIT, 1L, "Q", (byte) 4, 1L, 0L, 0, props, new byte[]{1}));

        // Equality here is the point: a property that came back a string, or an int that came back a
        // long, would be a message the broker answers selectors about differently after a restart
        // than before one.
        assertEquals(props, decoded.properties());
        assertEquals(PropertyType.values().length, decoded.properties().size(),
                "one of each type, so a type added later without a codec case fails here");
    }

    @Test
    @DisplayName("the extreme value of each numeric type is exact after a round trip")
    void numericExtremesAreExact() throws IOException {
        Map<String, PropertyValue> props = new LinkedHashMap<>();
        props.put("minByte", PropertyValue.of(Byte.MIN_VALUE));
        props.put("maxByte", PropertyValue.of(Byte.MAX_VALUE));
        props.put("minShort", PropertyValue.of(Short.MIN_VALUE));
        props.put("maxShort", PropertyValue.of(Short.MAX_VALUE));
        props.put("minInt", PropertyValue.of(Integer.MIN_VALUE));
        props.put("maxInt", PropertyValue.of(Integer.MAX_VALUE));
        props.put("minLong", PropertyValue.of(Long.MIN_VALUE));
        props.put("maxLong", PropertyValue.of(Long.MAX_VALUE));
        // A float and a double that text would not render back identically if either were rendered
        // at the wrong width. Written as their own bytes, so the question does not arise.
        props.put("tinyFloat", PropertyValue.of(Float.MIN_VALUE));
        props.put("hugeDouble", PropertyValue.of(Double.MAX_VALUE));
        props.put("thirdish", PropertyValue.of(1.0d / 3.0d));

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(new LogRecord.Put(
                LogRecord.AUTOCOMMIT, 1L, "Q", (byte) 4, 1L, 0L, 0, props, new byte[]{1}));

        assertEquals(props, decoded.properties());
    }

    @Test
    @DisplayName("a property whose type code the broker does not know is damage, not a newer format")
    void unknownPropertyTypeCodeIsCorruption() throws IOException {
        byte[] encoded = RecordCodec.encode(new LogRecord.Put(LogRecord.AUTOCOMMIT, 1L, "Q",
                (byte) 4, 1L, 0L, 0, Map.of("k", PropertyValue.of("v")), new byte[]{1}));

        // Find the type code: it follows the name "k", which is the only single-letter string here.
        int typeCodeAt = -1;
        for (int i = 0; i + 4 < encoded.length; i++) {
            if (encoded[i] == 0 && encoded[i + 1] == 0 && encoded[i + 2] == 0 && encoded[i + 3] == 1
                    && encoded[i + 4] == 'k') {
                typeCodeAt = i + 5;
                break;
            }
        }
        assertTrue(typeCodeAt > 0, "the test could not find the property's type code to corrupt");
        encoded[typeCodeAt] = 99;

        // Refused rather than skipped. The width of an unknown type's value is unknown, so there is
        // no way to read past it to the body -- carrying on would decode the body from the middle of
        // a property.
        CorruptLogException refused = assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, encoded.length));
        assertTrue(refused.getMessage().contains("99"),
                "the refusal should name the code it could not read: " + refused.getMessage());
    }

    @Test
    @DisplayName("non-ASCII queue names and property values survive the round trip")
    void roundTripsNonAsciiText() throws IOException {
        LogRecord.Put original = new LogRecord.Put(LogRecord.AUTOCOMMIT, 1L, "ORDERS.\u00dcBER", (byte) 4,
                1L, 0L, 0, Map.of("note", PropertyValue.of("\u0915\u094d\u092f\u0942 \u2014 fine")), new byte[]{1, 2, 3});

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(original);

        assertEquals("ORDERS.\u00dcBER", decoded.queue());
        assertEquals(PropertyValue.of("\u0915\u094d\u092f\u0942 \u2014 fine"),
                decoded.properties().get("note"));
    }

    @Test
    @DisplayName("a body larger than the 64 KiB writeUTF ceiling is not truncated")
    void roundTripsLargeBody() throws IOException {
        byte[] large = new byte[200_000];
        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) (i % 251);
        }
        LogRecord.Put original = new LogRecord.Put(LogRecord.AUTOCOMMIT, 1L, "Q", (byte) 4,
                1L, 0L, 0, Map.of("big", PropertyValue.of("x".repeat(100_000))), large);

        LogRecord.Put decoded = (LogRecord.Put) roundTrip(original);

        assertArrayEquals(large, decoded.body());
        assertEquals(100_000, decoded.properties().get("big").text().length());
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
    @DisplayName("a prepare carries the branch it prepared")
    void roundTripsAPrepare() throws IOException {
        Xid branch = new Xid(131077, "global-1".getBytes(StandardCharsets.UTF_8),
                "branch-a".getBytes(StandardCharsets.UTF_8));

        LogRecord.TxnPrepare decoded =
                (LogRecord.TxnPrepare) roundTrip(new LogRecord.TxnPrepare(7L, branch));

        assertEquals(7L, decoded.txnId());
        assertEquals(branch, decoded.xid());
        assertEquals(131077, decoded.xid().formatId());
        assertArrayEquals("global-1".getBytes(StandardCharsets.UTF_8),
                decoded.xid().globalTransactionId());
        assertArrayEquals("branch-a".getBytes(StandardCharsets.UTF_8),
                decoded.xid().branchQualifier());
    }

    @Test
    @DisplayName("a prepare with the biggest identifiers XA allows still fits one record")
    void roundTripsTheLongestPrepare() throws IOException {
        byte[] global = new byte[Xid.MAX_ID_LENGTH];
        byte[] qualifier = new byte[Xid.MAX_ID_LENGTH];
        for (int i = 0; i < Xid.MAX_ID_LENGTH; i++) {
            global[i] = (byte) i;
            qualifier[i] = (byte) (255 - i);
        }
        Xid branch = new Xid(Integer.MIN_VALUE, global, qualifier);

        LogRecord.TxnPrepare decoded =
                (LogRecord.TxnPrepare) roundTrip(new LogRecord.TxnPrepare(Long.MAX_VALUE, branch));

        assertEquals(Long.MAX_VALUE, decoded.txnId());
        assertEquals(branch, decoded.xid());
        assertArrayEquals(global, decoded.xid().globalTransactionId());
        assertArrayEquals(qualifier, decoded.xid().branchQualifier());
    }

    @Test
    @DisplayName("a prepare with no branch qualifier keeps the empty one")
    void roundTripsAPrepareWithoutAQualifier() throws IOException {
        Xid branch = new Xid(0, "g".getBytes(StandardCharsets.UTF_8), new byte[0]);

        LogRecord.TxnPrepare decoded =
                (LogRecord.TxnPrepare) roundTrip(new LogRecord.TxnPrepare(1L, branch));

        assertEquals(branch, decoded.xid());
        assertEquals(0, decoded.xid().branchQualifier().length);
    }

    @Test
    @DisplayName("a prepare record cut short is corruption, not an empty identifier")
    void refusesATruncatedPrepare() throws IOException {
        byte[] encoded = RecordCodec.encode(new LogRecord.TxnPrepare(7L,
                new Xid(1, "global-1".getBytes(StandardCharsets.UTF_8),
                        "branch-a".getBytes(StandardCharsets.UTF_8))));

        // Every cut, wherever it lands. A short read must be reported rather than silently producing
        // a branch name that is a prefix of the one the log actually holds -- which would resolve
        // somebody else's transaction.
        for (int length = 1; length < encoded.length; length++) {
            int cut = length;
            assertThrows(IOException.class, () -> RecordCodec.decode(encoded, 0, cut),
                    "accepted a prepare cut to " + cut + " bytes");
        }

        // A cut that leaves a length prefix intact but not the bytes it counts is named, because
        // that is the case a reader could otherwise mistake for a shorter identifier. The fields
        // run: type, transaction id, format id, then each identifier behind a two-byte length.
        CorruptLogException insideTheGlobalId = assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, 1 + 8 + 4 + 2 + 3));
        assertTrue(insideTheGlobalId.getMessage().contains("global transaction id"),
                insideTheGlobalId.getMessage());

        CorruptLogException insideTheQualifier = assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, 1 + 8 + 4 + 2 + 8 + 2 + 3));
        assertTrue(insideTheQualifier.getMessage().contains("branch qualifier"),
                insideTheQualifier.getMessage());
    }

    @Test
    @DisplayName("a prepare must name a transaction and a branch")
    void refusesAMeaninglessPrepare() {
        Xid branch = new Xid(1, "g".getBytes(StandardCharsets.UTF_8),
                "b".getBytes(StandardCharsets.UTF_8));

        assertThrows(IllegalArgumentException.class, () -> new LogRecord.TxnPrepare(7L, null));
        assertThrows(IllegalArgumentException.class,
                () -> new LogRecord.TxnPrepare(LogRecord.AUTOCOMMIT, branch));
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
                Map.of("k", PropertyValue.of("v")), "body".getBytes(StandardCharsets.UTF_8)));
        // Two fields have been appended to a put since then, and both go: the key's flag byte and,
        // after it, the abandoned count. This test took off one byte, which was right when the
        // flag was the last thing in the record and stopped being right when the count was added
        // behind it -- what it then decoded was a record ending three bytes into a field, which no
        // build ever wrote and which the decoder now refuses.
        byte[] older = java.util.Arrays.copyOf(current, current.length - 1 - Integer.BYTES);

        LogRecord.Put read = (LogRecord.Put) RecordCodec.decode(older, 0, older.length);
        assertEquals(9L, read.messageId());
        assertEquals(Map.of("k", PropertyValue.of("v")), read.properties());
        assertNull(read.deliveryKey());
        assertEquals(0, read.abandonedCount());
    }

    @Test
    @DisplayName("a put written before the abandoned count existed still reads")
    void readsAPutFromBeforeTheAbandonedCount() throws IOException {
        byte[] current = RecordCodec.encode(new LogRecord.Put(0L, 9L, "Q", (byte) 4, 100L, 0L, 0,
                Map.of(), "body".getBytes(StandardCharsets.UTF_8),
                DeliveryKey.of("c", "l", new byte[] {1, 2, 3}), 6));
        byte[] older = java.util.Arrays.copyOf(current, current.length - Integer.BYTES);

        LogRecord.Put read = (LogRecord.Put) RecordCodec.decode(older, 0, older.length);
        assertEquals(DeliveryKey.of("c", "l", new byte[] {1, 2, 3}), read.deliveryKey());
        assertEquals(0, read.abandonedCount(), "absent, so never abandoned");
    }

    @Test
    @DisplayName("a record that ends partway through a field is refused, not read as an older one")
    void refusesARecordEndingInsideAField() {
        byte[] current = RecordCodec.encode(new LogRecord.Put(0L, 9L, "Q", (byte) 4, 100L, 0L, 0,
                Map.of(), "body".getBytes(StandardCharsets.UTF_8)));
        // An older record ends where a field ends. One byte short of the abandoned count is not
        // that: it is three bytes of something, and a default is not what they mean.
        byte[] torn = java.util.Arrays.copyOf(current, current.length - 1);

        assertThrows(CorruptLogException.class, () -> RecordCodec.decode(torn, 0, torn.length));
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

    @Test
    @DisplayName("a record with more in it than this build reads is refused, not read short")
    void refusesARecordWithFieldsItDoesNotKnow() throws IOException {
        // Every record type, because each has its own decoder and each is where a later release
        // would append a field. An older build that read these would get a record back, and that
        // is the danger: it parses, and whatever the extra bytes meant is silently gone.
        List<LogRecord> everyType = List.of(
                new LogRecord.Put(0L, 9L, "Q", (byte) 4, 100L, 0L, 0,
                        Map.of("k", PropertyValue.of("v")), "body".getBytes(StandardCharsets.UTF_8),
                        DeliveryKey.of("c", "l", new byte[] {1}), 2),
                new LogRecord.Ack(0L, "Q", 9L),
                new LogRecord.Redeliver("Q", 9L, 1, 2),
                new LogRecord.TxnPrepare(7L, new Xid(1, new byte[] {1}, new byte[] {2})),
                new LogRecord.TxnCommit(7L),
                new LogRecord.TxnRollback(7L),
                new LogRecord.QueueDefine("Q", 3, 5, "DLQ", 30_000L),
                new LogRecord.QueuePurge("Q"),
                new LogRecord.QueueDelete("Q"),
                new LogRecord.EpochBegin(3L, "broker-1"),
                new LogRecord.DeliverySettled(DeliveryKey.of("c", "l", new byte[] {1})),
                new LogRecord.MembershipChange(
                        new Membership(List.of(broker("a", 7001)), List.of())),
                new LogRecord.Publish(0L, "orders.eu", (byte) 4, 100L, 0L, Map.of(),
                        "body".getBytes(StandardCharsets.UTF_8),
                        List.of(new LogRecord.Publish.Fanout("sub", 11L))),
                new LogRecord.SubscriptionCreate("sub", "orders.*", ""),
                new LogRecord.SubscriptionDelete("sub"));
        assertEquals(15, everyType.stream().map(Object::getClass).distinct().count(),
                "one of each record type there is");

        for (LogRecord record : everyType) {
            byte[] current = RecordCodec.encode(record);
            assertEquals(record.getClass(), RecordCodec.decode(current, 0, current.length).getClass());

            byte[] later = java.util.Arrays.copyOf(current, current.length + 1);
            CorruptLogException refused = assertThrows(CorruptLogException.class,
                    () -> RecordCodec.decode(later, 0, later.length),
                    record.getClass().getSimpleName() + " with a byte after its last field");
            assertTrue(refused.getMessage().contains("1 byte(s) after the last field"),
                    refused.getMessage());
        }
    }

    // ----------------------------------------------------------------------------------------
    // The membership, which decides what a majority is
    // ----------------------------------------------------------------------------------------

    private static Membership.Member broker(String id, int port) {
        return new Membership.Member(id, "10.0.0." + port % 200, port);
    }

    @Test
    @DisplayName("a settled membership round-trips with its addresses")
    void aSettledMembershipRoundTrips() throws IOException {
        Membership cluster = Membership.of(List.of(
                broker("broker-1", 7001), broker("broker-2", 7002), broker("broker-3", 7003)));
        LogRecord.MembershipChange back = (LogRecord.MembershipChange)
                roundTrip(new LogRecord.MembershipChange(cluster));
        assertEquals(cluster, back.membership());
        assertEquals(7002, back.membership().find("broker-2").port(),
                "the address travels in the log, which is what makes add-broker one command on one "
                        + "machine rather than an edit on all of them");
    }

    @Test
    @DisplayName("a joint membership round-trips as two lists, not one")
    void aJointMembershipRoundTrips() throws IOException {
        Membership joint = Membership.of(List.of(broker("a", 7001), broker("b", 7002)))
                .jointWith(Membership.of(List.of(
                        broker("a", 7001), broker("b", 7002), broker("c", 7003))));
        LogRecord.MembershipChange back = (LogRecord.MembershipChange)
                roundTrip(new LogRecord.MembershipChange(joint));
        assertTrue(back.membership().isJoint(),
                "a joint configuration read back as a settled one would be a cluster that had "
                        + "quietly stopped requiring the old majority");
        assertEquals(joint, back.membership());
    }

    @Test
    @DisplayName("a membership naming nobody is refused at the constructor")
    void aMembershipNamingNobodyIsRefused() {
        assertThrows(IllegalArgumentException.class,
                () -> new LogRecord.MembershipChange(Membership.NONE));
    }

    @Test
    @DisplayName("a membership record with an impossible port is a corrupt log, not a bad argument")
    void aMembershipWithAnImpossiblePortIsCorrupt() throws IOException {
        byte[] encoded = RecordCodec.encode(new LogRecord.MembershipChange(
                Membership.of(List.of(broker("a", 7001)))));
        // The record ends with the count of the list being left behind, which is zero here, so the
        // only member's port is the four bytes before that. Zero is not a port, and a record that
        // says it is came off a disk rather than out of a caller, so the question being answered is
        // whether this log can be trusted.
        for (int i = 5; i <= 8; i++) {
            encoded[encoded.length - i] = 0;
        }
        CorruptLogException e = assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, encoded.length));
        assertTrue(e.getMessage().contains("unreadable"), e.getMessage());
    }

    @Test
    @DisplayName("a membership record claiming a negative number of members is refused")
    void aNegativeMemberCountIsRefused() throws IOException {
        byte[] encoded = RecordCodec.encode(new LogRecord.MembershipChange(
                Membership.of(List.of(broker("a", 7001)))));
        // The count is the four bytes straight after the one-byte discriminator.
        encoded[1] = (byte) 0xFF;
        assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, encoded.length));
    }

    @Test
    @DisplayName("a publication survives encoding with its fan-out intact")
    void roundTripsPublish() throws IOException {
        Map<String, PropertyValue> props = new LinkedHashMap<>();
        props.put("region", PropertyValue.of("EU"));
        props.put("lines", PropertyValue.of(3));
        LogRecord.Publish original = new LogRecord.Publish(0L, "orders/eu/new", (byte) 7,
                1_700_000_000_000L, 1_700_000_060_000L, props,
                "payload".getBytes(StandardCharsets.UTF_8),
                List.of(new LogRecord.Publish.Fanout("billing", 11L),
                        new LogRecord.Publish.Fanout("audit", 12L)));

        LogRecord.Publish decoded = (LogRecord.Publish) roundTrip(original);

        assertEquals("orders/eu/new", decoded.topic());
        assertEquals((byte) 7, decoded.priority());
        assertEquals(1_700_000_000_000L, decoded.enqueueTime());
        assertEquals(1_700_000_060_000L, decoded.expiryTime());
        assertEquals(props, decoded.properties());
        assertArrayEquals("payload".getBytes(StandardCharsets.UTF_8), decoded.body());
        // The fan-out is the part that must come back in order and complete: it is what replay
        // reads instead of recomputing which subscriptions matched.
        assertEquals(List.of(new LogRecord.Publish.Fanout("billing", 11L),
                new LogRecord.Publish.Fanout("audit", 12L)), decoded.fanout());
    }

    @Test
    @DisplayName("a transactional publication keeps its transaction id")
    void roundTripsTransactionalPublish() throws IOException {
        LogRecord.Publish decoded = (LogRecord.Publish) roundTrip(new LogRecord.Publish(99L,
                "orders", (byte) 4, 1L, 0L, Map.of(), new byte[0],
                List.of(new LogRecord.Publish.Fanout("billing", 1L))));

        assertEquals(99L, decoded.txnId());
        assertEquals(0, decoded.body().length, "a publication with no body is still a publication");
    }

    @Test
    @DisplayName("a publication with a thousand subscribers round-trips")
    void roundTripsWideFanOut() throws IOException {
        List<LogRecord.Publish.Fanout> wide = new java.util.ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            wide.add(new LogRecord.Publish.Fanout("sub-" + i, 1000L + i));
        }
        LogRecord.Publish decoded = (LogRecord.Publish) roundTrip(new LogRecord.Publish(0L,
                "orders", (byte) 4, 1L, 0L, Map.of(), "b".getBytes(StandardCharsets.UTF_8), wide));

        assertEquals(1000, decoded.fanout().size());
        assertEquals(wide, decoded.fanout());
    }

    @Test
    @DisplayName("a publication claiming no subscribers is corruption, not an empty delivery")
    void emptyFanOutIsCorruption() throws IOException {
        // A publication nobody is subscribed to is never written, so a record saying it reached
        // nobody is damage. Built by hand, because the record itself refuses to be constructed
        // that way -- which is the other half of the same rule.
        assertThrows(IllegalArgumentException.class, () -> new LogRecord.Publish(0L, "orders",
                (byte) 4, 1L, 0L, Map.of(), new byte[0], List.of()));

        byte[] encoded = RecordCodec.encode(new LogRecord.Publish(0L, "orders", (byte) 4, 1L, 0L,
                Map.of(), new byte[0], List.of(new LogRecord.Publish.Fanout("billing", 1L))));
        // The count is the last four bytes before the entries; zero it.
        int countAt = encoded.length - (1 + 1 + "billing".length() + 8) - 4;
        for (int i = 0; i < 4; i++) {
            encoded[countAt + i] = 0;
        }
        CorruptLogException e = assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, encoded.length));
        assertTrue(e.getMessage().contains("at least one"), e.getMessage());
    }

    @Test
    @DisplayName("a fan-out count larger than the bytes that follow is refused before it is allocated")
    void impossibleFanOutCountIsRefused() {
        byte[] encoded = RecordCodec.encode(new LogRecord.Publish(0L, "orders", (byte) 4, 1L, 0L,
                Map.of(), new byte[0], List.of(new LogRecord.Publish.Fanout("billing", 1L))));
        int countAt = encoded.length - (1 + 1 + "billing".length() + 8) - 4;
        encoded[countAt] = 0x7F;
        encoded[countAt + 1] = (byte) 0xFF;
        encoded[countAt + 2] = (byte) 0xFF;
        encoded[countAt + 3] = (byte) 0xFF;

        // Without the check this is a two-billion-entry ArrayList from four corrupt bytes, which is
        // an OutOfMemoryError in place of a corruption report.
        CorruptLogException e = assertThrows(CorruptLogException.class,
                () -> RecordCodec.decode(encoded, 0, encoded.length));
        assertTrue(e.getMessage().contains("cannot fit"), e.getMessage());
    }

    @Test
    @DisplayName("a subscription round-trips, selector and all")
    void roundTripsSubscriptionCreate() throws IOException {
        LogRecord.SubscriptionCreate decoded = (LogRecord.SubscriptionCreate) roundTrip(
                new LogRecord.SubscriptionCreate("billing", "orders/#", "region = 'EU'"));

        assertEquals("billing", decoded.name());
        assertEquals("orders/#", decoded.topicFilter());
        assertEquals("region = 'EU'", decoded.selector());
    }

    @Test
    @DisplayName("a subscription with no selector round-trips as no selector")
    void roundTripsSubscriptionWithoutSelector() throws IOException {
        LogRecord.SubscriptionCreate decoded = (LogRecord.SubscriptionCreate) roundTrip(
                new LogRecord.SubscriptionCreate("billing", "orders/eu", ""));

        assertEquals("", decoded.selector());
    }

    @Test
    @DisplayName("a subscription delete round-trips")
    void roundTripsSubscriptionDelete() throws IOException {
        LogRecord.SubscriptionDelete decoded = (LogRecord.SubscriptionDelete) roundTrip(
                new LogRecord.SubscriptionDelete("billing"));

        assertEquals("billing", decoded.name());
        assertEquals(LogRecord.AUTOCOMMIT, decoded.txnId());
    }

}
