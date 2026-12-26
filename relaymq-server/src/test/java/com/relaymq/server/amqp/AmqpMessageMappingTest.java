package com.relaymq.server.amqp;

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
    @DisplayName("a native consumer sees readable values, not type tags")
    void storedPropertiesAreReadable() {
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put("retries", 3);
        properties.put("customer", "ACME");
        byte[] encoded = encode(new AmqpMessage(null, null, null, null, properties,
                List.of(data("body")), null));
        Map<String, String> stored =
                AmqpMessageMapping.toStored(encoded, decode(encoded)).properties();

        assertEquals("3", stored.get("retries"),
                "an operator reading the queue should see the value, not an encoding of it");
        assertEquals("ACME", stored.get("customer"));
        assertEquals("retries=i,customer=s", stored.get(AmqpMessageMapping.TYPES),
                "every property is typed, strings included: an absent entry and a string entry\n"
                        + "must not be the same thing");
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

        assertEquals("1", stored.properties().get(AmqpMessageMapping.ENCODED),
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

        assertEquals("1", AmqpMessageMapping.toStored(encoded, decode(encoded))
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
        assertEquals("1", AmqpMessageMapping.toStored(encoded, decode(encoded))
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

        assertEquals("1", AmqpMessageMapping.toStored(encoded, decode(encoded))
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
                1_700_000_000_000L, Message.NEVER_EXPIRES, 0, 0, Map.of("source", "native"),
                "put by the native client".getBytes(StandardCharsets.UTF_8));
        AmqpMessage asAmqp = decode(AmqpMessageMapping.toWire(native_));

        assertArrayEquals("put by the native client".getBytes(StandardCharsets.UTF_8),
                asAmqp.dataBody(),
                "a body of bytes and nothing else is a data section; there is no other reading");
        assertEquals("native", asAmqp.applicationProperties().get("source"));
    }
}
