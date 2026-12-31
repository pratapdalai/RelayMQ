package com.relaymq.server.amqp;

import java.util.UUID;

import com.relaymq.api.PropertyValue;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.core.queue.Message;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How an AMQP message lives in an RelayMQ queue, and what it looks like coming back.
 *
 * <p>The two things being tested are the two halves of the bargain in
 * {@link AmqpMessageMapping}: a message that fits the projection is readable by every client this
 * broker has, and a message that does not is kept byte for byte rather than approximated.
 */
class AmqpMessageMappingTest {

    private static byte[] encode(AmqpMessage message) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            message.encode(buffer);
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        } finally {
            buffer.release();
        }
    }

    private static AmqpMessage decode(byte[] bytes) {
        ByteBuf buffer = Unpooled.wrappedBuffer(bytes);
        try {
            return AmqpMessage.decode(buffer);
        } finally {
            buffer.release();
        }
    }

    private static AmqpMessage through(AmqpMessage sent, int redeliveries) {
        return through(sent, redeliveries, 0);
    }

    /** Puts a message through storage and back, as the broker does. */
    private static AmqpMessage through(AmqpMessage sent, int redeliveries, int abandonments) {
        byte[] encoded = encode(sent);
        AmqpMessageMapping.Stored stored = AmqpMessageMapping.toStored(encoded, decode(encoded));
        Message inQueue = new Message(1L, "ORDERS", stored.priority(), true,
                1_700_000_000_000L,
                stored.timeToLive().isZero()
                        ? Message.NEVER_EXPIRES
                        : 1_700_000_000_000L + stored.timeToLive().toMillis(),
                redeliveries, abandonments, stored.properties(), stored.body());
        return decode(AmqpMessageMapping.toWire(inQueue));
    }

    private static Described data(String text) {
        return new Described(ULong.of(AmqpMessage.DATA_CODE),
                new Binary(text.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("a plain message is stored as its body, readable by a native consumer")
    void plainMessagesAreProjected() {
        AmqpMessage sent = new AmqpMessage(null, null, null, null, null,
                List.of(data("order-4711")), null);
        byte[] encoded = encode(sent);
        AmqpMessageMapping.Stored stored = AmqpMessageMapping.toStored(encoded, decode(encoded));

        assertArrayEquals("order-4711".getBytes(StandardCharsets.UTF_8), stored.body(),
                "the body a native client reads should be the message, not its AMQP framing");
        assertFalse(stored.properties().containsKey(AmqpMessageMapping.ENCODED));
        assertEquals("order-4711", through(sent, 0).bodyAsText());
    }

    @Test
    @DisplayName("application properties keep their types across storage")
    void propertyTypesSurviveStorage() {
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put("anInt", 7);
        properties.put("aLong", 7L);
        properties.put("aShort", (short) 7);
        properties.put("aByte", (byte) 7);
        properties.put("aDouble", 7.5d);
        properties.put("aFloat", 7.5f);
        properties.put("aBoolean", true);
        properties.put("aString", "seven");
        properties.put("aSymbol", Symbol.of("seven"));
        properties.put("aUuid", java.util.UUID.nameUUIDFromBytes(new byte[]{7}));
        properties.put("someBytes", Binary.of((byte) 7, (byte) 8));
        properties.put("aTimestamp", new AmqpCodec.Timestamp(1_700_000_000_000L));

        AmqpMessage back = through(new AmqpMessage(null, null, null, null, properties,
                List.of(data("body")), null), 0);
        assertEquals(properties, back.applicationProperties(),
                "every property should come back as the type it was sent as");
    }

    @Test
    @DisplayName("an AMQP property whose type the broker also has is stored as that type")
    void storedPropertiesKeepTheirTypes() {
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put("retries", 3);
        properties.put("customer", "ACME");
        byte[] encoded = encode(new AmqpMessage(null, null, null, null, properties,
                List.of(data("body")), null));
        Map<String, PropertyValue> stored =
                AmqpMessageMapping.toStored(encoded, decode(encoded)).properties();

        // This is what the type list used to be for. An AMQP int is now stored as an int, so the
        // broker can answer the selector "retries > 2" about a message an AMQP sender produced --
        // which it could not when every property arrived here as text.
        assertEquals(PropertyValue.of(3), stored.get("retries"));
        assertEquals(PropertyValue.of("ACME"), stored.get("customer"));
        assertFalse(stored.containsKey(AmqpMessageMapping.TYPES),
                "neither type needs the type list any more, and a second record of a type is a\n"
                        + "second thing that can disagree with the first");
    }

    @Test
    @DisplayName("an AMQP type the broker has no property type for still travels in the type list")
    void amqpOnlyTypesStillUseTheTypeList() {
        UUID id = UUID.fromString("00000000-0000-0000-0000-00000000002a");
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put("trace", id);
        properties.put("tag", Symbol.of("urgent"));
        byte[] encoded = encode(new AmqpMessage(null, null, null, null, properties,
                List.of(data("body")), null));
        Map<String, PropertyValue> stored =
                AmqpMessageMapping.toStored(encoded, decode(encoded)).properties();

        // A UUID and a symbol have no property type to be stored as. They stay text under their
        // AMQP code, which is what lets them rebuild as a UUID and a symbol rather than as strings:
        // the projection's rule is byte for byte or not at all.
        assertEquals(PropertyValue.of(id.toString()), stored.get("trace"));
        assertEquals(PropertyValue.of("urgent"), stored.get("tag"));
        assertEquals("trace=u,tag=y", stored.get(AmqpMessageMapping.TYPES).text());

        AmqpMessage back = decode(AmqpMessageMapping.toWire(storedAsMessage(stored, "body")));
        assertEquals(id, back.applicationProperties().get("trace"));
        assertEquals(Symbol.of("urgent"), back.applicationProperties().get("tag"));
    }

    @Test
    @DisplayName("a property typed by a JMS or native producer reaches an AMQP receiver typed")
    void nativelyTypedPropertiesReachAmqpTyped() {
        // No AMQP sender involved: this is a message put by a JMS or native client, whose int
        // property has never been near the type list. It must still arrive as an int.
        Map<String, PropertyValue> stored = new LinkedHashMap<>();
        stored.put(AmqpMessageMapping.BODY, PropertyValue.of("data"));
        stored.put("retries", PropertyValue.of(3));
        stored.put("ratio", PropertyValue.of(1.5d));
        stored.put("urgent", PropertyValue.of(true));

        AmqpMessage back = decode(AmqpMessageMapping.toWire(storedAsMessage(stored, "body")));

        assertEquals(3, back.applicationProperties().get("retries"));
        assertEquals(1.5d, back.applicationProperties().get("ratio"));
        assertEquals(true, back.applicationProperties().get("urgent"));
    }

    /** A stored message as the queue manager would hold it, for the rebuild direction. */
    private static Message storedAsMessage(Map<String, PropertyValue> stored, String body) {
        return new Message(1L, "ORDERS", Message.DEFAULT_PRIORITY, true,
                1_700_000_000_000L, Message.NEVER_EXPIRES, 0, 0, stored,
                body.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("header fields become the broker's own priority and time to live")
    void headerBecomesPutOptions() {
        byte[] encoded = encode(new AmqpMessage(
                new AmqpMessage.Header(true, UByte.of(7), UInt.of(60_000), null, null),
                null, null, null, null, List.of(data("body")), null));
        AmqpMessageMapping.Stored stored = AmqpMessageMapping.toStored(encoded, decode(encoded));

        assertEquals(7, stored.priority());
        assertEquals(60_000, stored.timeToLive().toMillis());
    }

    @Test
    @DisplayName("a priority beyond this broker's range is clamped, not refused")
    void outOfRangePriorityIsClamped() {
        // AMQP allows a priority up to 255 and this broker has ten. Clamped rather than refused:
        // the sender meant "as urgent as possible", and refusing the message would be answering a
        // question nobody asked.
        byte[] encoded = encode(new AmqpMessage(
                new AmqpMessage.Header(null, UByte.of(200), null, null, null),
                null, null, null, null, List.of(data("body")), null));
        assertEquals(Message.MAX_PRIORITY,
                AmqpMessageMapping.toStored(encoded, decode(encoded)).priority());
    }

    @Test
    @DisplayName("a footer sends the whole message down the byte-for-byte path")
    void footersAreNotProjected() {
        AmqpMessage sent = new AmqpMessage(null, null, null, null, null,
                List.of(data("signed")), Map.of("checksum", 1234));
        byte[] encoded = encode(sent);
        AmqpMessageMapping.Stored stored = AmqpMessageMapping.toStored(encoded, decode(encoded));

        assertEquals(PropertyValue.of("1"), stored.properties().get(AmqpMessageMapping.ENCODED),
                "a footer cannot be rebuilt, so the encoding must be kept");
        assertArrayEquals(encoded, stored.body(), "kept byte for byte, not re-encoded");

        AmqpMessage back = through(sent, 0);
        assertEquals(Map.of("checksum", 1234), back.footer());
        assertEquals("signed", back.bodyAsText());
    }

    @Test
    @DisplayName("a map-valued property is not flattened into a string")
    void unprojectablePropertiesKeepTheEncoding() {
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put("nested", Map.of("a", 1));
        AmqpMessage sent = new AmqpMessage(null, null, null, null, properties,
                List.of(data("body")), null);
        byte[] encoded = encode(sent);

        assertEquals(PropertyValue.of("1"), AmqpMessageMapping.toStored(encoded, decode(encoded))
                .properties().get(AmqpMessageMapping.ENCODED));
        assertEquals(Map.of("nested", Map.of("a", 1)), through(sent, 0).applicationProperties());
    }

    @Test
    @DisplayName("an amqp-sequence body is carried, not turned into bytes")
    void sequenceBodiesKeepTheEncoding() {
        AmqpMessage sent = new AmqpMessage(null, null, null, null, null,
                List.of(new Described(ULong.of(AmqpMessage.AMQP_SEQUENCE_CODE),
                        List.of("a", "b"))), null);
        byte[] encoded = encode(sent);
        assertEquals(PropertyValue.of("1"), AmqpMessageMapping.toStored(encoded, decode(encoded))
                .properties().get(AmqpMessageMapping.ENCODED));
        assertEquals(List.of("a", "b"),
                ((Described) through(sent, 0).bodySections().get(0)).value());
    }

    @Test
    @DisplayName("a property named like one of the broker's own is not projected over")
    void reservedPropertyNamesAreNotProjected() {
        // A sender that calls a property 'amqp.body' must not be able to overwrite the field that
        // says what shape the body is -- that is a message that comes back as a different message.
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put(AmqpMessageMapping.BODY, "nonsense");
        AmqpMessage sent = new AmqpMessage(null, null, null, null, properties,
                List.of(data("body")), null);
        byte[] encoded = encode(sent);

        assertEquals(PropertyValue.of("1"), AmqpMessageMapping.toStored(encoded, decode(encoded))
                .properties().get(AmqpMessageMapping.ENCODED));
        assertEquals("nonsense",
                through(sent, 0).applicationProperties().get(AmqpMessageMapping.BODY));
    }

    @Test
    @DisplayName("the redelivery count is the broker's, and it reaches the client")
    void redeliveryCountComesFromTheBroker() {
        AmqpMessage sent = new AmqpMessage(null, null, null, null, null,
                List.of(data("retried")), null);
        assertEquals(UInt.of(3), through(sent, 3).headerOrEmpty().deliveryCount(),
                "a consumer must be able to tell a redelivery from a first attempt");
        assertTrue(through(sent, 0).headerOrEmpty().deliveryCount() == null
                        || through(sent, 0).headerOrEmpty().deliveryCount().longValue() == 0,
                "a first attempt should not claim a delivery count");
    }

    @Test
    @DisplayName("a delivery nobody answered for still counts towards the delivery count")
    void abandonedDeliveriesReachTheClientToo() {
        AmqpMessage sent = new AmqpMessage(null, null, null, null, null,
                List.of(data("retried")), null);

        // AMQP's delivery-count is the number of prior delivery attempts that did not succeed, which
        // is what a receiver reads to decide whether it might be holding a duplicate. A delivery
        // whose consumer vanished was an attempt, even though the broker holds nobody responsible
        // for it, so leaving it out would tell a client its first sight of a message was its first
        // delivery when it was the fourth.
        assertEquals(UInt.of(2), through(sent, 0, 2).headerOrEmpty().deliveryCount(),
                "two dropped connections are two prior attempts");
        assertEquals(UInt.of(5), through(sent, 2, 3).headerOrEmpty().deliveryCount(),
                "and the count a client sees is both kinds together");
    }

    @Test
    @DisplayName("a message put by a native client reads as a data body over AMQP")
    void nativeMessagesBecomeDataBodies() {
        Message native_ = new Message(1L, "ORDERS", Message.DEFAULT_PRIORITY, true,
                1_700_000_000_000L, Message.NEVER_EXPIRES, 0, 0,
                Map.of("source", PropertyValue.of("native")),
                "put by the native client".getBytes(StandardCharsets.UTF_8));
        AmqpMessage asAmqp = decode(AmqpMessageMapping.toWire(native_));

        assertArrayEquals("put by the native client".getBytes(StandardCharsets.UTF_8),
                asAmqp.dataBody(),
                "a body of bytes and nothing else is a data section; there is no other reading");
        assertEquals("native", asAmqp.applicationProperties().get("source"));
    }

    private static AmqpMessage.Header headerOf(long enqueued, long expires) {
        return decode(AmqpMessageMapping.toWire(new Message(1L, "ORDERS", Message.DEFAULT_PRIORITY,
                true, enqueued, expires, 0, 0, Map.of(), new byte[] {1}))).headerOrEmpty();
    }

    @Test
    @DisplayName("a time to live too long for the header is left out, not cut to its low bits")
    void aLongTimeToLiveIsNotAShortOne() {
        long now = 1_700_000_000_000L;
        long longest = 0xFFFF_FFFFL;
        assertEquals(longest, headerOf(now, now + longest).timeToLiveMillis().longValue(),
                "as much as the header can say is said");
        // Cut to 32 bits these three were nought, one millisecond, and seven weeks less one.
        assertNull(headerOf(now, now + longest + 1).timeToLiveMillis());
        assertNull(headerOf(now, now + longest + 2).timeToLiveMillis());
        assertNull(headerOf(now, Long.MAX_VALUE).timeToLiveMillis());

        assertEquals(1, headerOf(now, now + 1).timeToLiveMillis().longValue());
        assertNull(headerOf(now, Message.NEVER_EXPIRES).timeToLiveMillis());
    }

    @Test
    @DisplayName("the longest time to live an AMQP sender can ask for is stored and sent on whole")
    void theLongestTimeToLiveArrives() {
        AmqpMessage sent = new AmqpMessage(new AmqpMessage.Header(null, null,
                UInt.of(0xFFFF_FFFFL), null, null), null, null, null, null,
                List.of(data("body")), null);
        byte[] encoded = encode(sent);
        assertEquals(java.time.Duration.ofMillis(0xFFFF_FFFFL),
                AmqpMessageMapping.toStored(encoded, decode(encoded)).timeToLive(),
                "read without a sign");
        assertEquals(0xFFFF_FFFFL, through(sent, 0).headerOrEmpty().timeToLiveMillis().longValue());
    }
}
