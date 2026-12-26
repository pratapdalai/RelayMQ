package com.relaymq.amqp.message;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The message sections, and the properties this broker actually reads off them. */
class AmqpMessageTest {

    private static AmqpMessage roundTrip(AmqpMessage message) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            message.encode(buffer);
            return AmqpMessage.decode(buffer);
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a data body comes back as the same bytes")
    void dataBodiesRoundTrip() {
        AmqpMessage message = AmqpMessage.ofData("order-4711".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals("order-4711".getBytes(StandardCharsets.UTF_8),
                roundTrip(message).dataBody());
        assertEquals("order-4711", roundTrip(message).bodyAsText());
    }

    @Test
    @DisplayName("several data sections join into one body, as a fragmented message arrives")
    void severalDataSectionsJoin() {
        AmqpMessage message = new AmqpMessage(null, null, null, null, null, List.of(
                new Described(ULong.of(AmqpMessage.DATA_CODE), Binary.of("abc".getBytes(StandardCharsets.UTF_8))),
                new Described(ULong.of(AmqpMessage.DATA_CODE), Binary.of("def".getBytes(StandardCharsets.UTF_8)))),
                null);
        assertEquals("abcdef", roundTrip(message).bodyAsText());
    }

    @Test
    @DisplayName("header, properties and application properties all survive")
    void everySectionRoundTrips() {
        Map<Object, Object> applicationProperties = new LinkedHashMap<>();
        applicationProperties.put("customer", "ACME");
        applicationProperties.put("retries", 3);
        applicationProperties.put("urgent", true);

        AmqpMessage message = new AmqpMessage(
                new AmqpMessage.Header(true, UByte.of(7), UInt.of(60000), null, null),
                null,
                Map.of(Symbol.of("x-opt-route"), "north"),
                new AmqpMessage.Properties("id-1", null, "ORDERS", "a subject", "REPLIES",
                        "corr-1", Symbol.of("text/plain"), null,
                        new AmqpCodec.Timestamp(1_700_000_060_000L),
                        new AmqpCodec.Timestamp(1_700_000_000_000L), "group", UInt.of(2), null),
                applicationProperties,
                List.of(new Described(ULong.of(AmqpMessage.DATA_CODE),
                        Binary.of("body".getBytes(StandardCharsets.UTF_8)))),
                Map.of("checksum", 1234));

        AmqpMessage read = roundTrip(message);
        assertTrue(read.header().isDurable());
        assertEquals(7, read.header().priorityOrDefault());
        assertEquals(UInt.of(60000), read.header().timeToLiveMillis());
        assertEquals("ORDERS", read.properties().to());
        assertEquals("a subject", read.properties().subject());
        assertEquals("REPLIES", read.properties().replyTo());
        assertEquals("corr-1", read.properties().correlationId());
        assertEquals(Symbol.of("text/plain"), read.properties().contentType());
        assertEquals(1_700_000_000_000L, read.properties().creationTime().millis());
        assertEquals("group", read.properties().groupId());
        assertEquals(applicationProperties, read.applicationProperties());
        assertEquals(Map.of(Symbol.of("x-opt-route"), "north"), read.messageAnnotations());
        assertEquals(Map.of("checksum", 1234), read.footer());
        assertEquals("body", read.bodyAsText());
    }

    @Test
    @DisplayName("an application property keeps the type it was sent as")
    void applicationPropertyTypesSurvive() {
        // A JMS client that set an int property must read back an int, not a long: qpid-jms maps
        // these straight onto AMQP types and will complain if one widens on the way through.
        Map<Object, Object> properties = new LinkedHashMap<>();
        properties.put("anInt", 7);
        properties.put("aLong", 7L);
        properties.put("aShort", (short) 7);
        properties.put("aByte", (byte) 7);
        properties.put("aDouble", 7.5d);
        properties.put("aFloat", 7.5f);
        properties.put("aBoolean", false);
        properties.put("aString", "seven");
        properties.put("aSymbol", Symbol.of("seven"));

        AmqpMessage read = roundTrip(new AmqpMessage(null, null, null, null, properties,
                List.of(new Described(ULong.of(AmqpMessage.DATA_CODE), Binary.of((byte) 0))), null));
        Map<Object, Object> back = read.applicationProperties();
        assertEquals(Integer.class, back.get("anInt").getClass());
        assertEquals(Long.class, back.get("aLong").getClass());
        assertEquals(Short.class, back.get("aShort").getClass());
        assertEquals(Byte.class, back.get("aByte").getClass());
        assertEquals(Double.class, back.get("aDouble").getClass());
        assertEquals(Float.class, back.get("aFloat").getClass());
        assertEquals(Boolean.class, back.get("aBoolean").getClass());
        assertEquals(String.class, back.get("aString").getClass());
        assertEquals(Symbol.class, back.get("aSymbol").getClass());
    }

    @Test
    @DisplayName("a message with no sections at all decodes to an empty message")
    void emptyMessagesDecode() {
        ByteBuf empty = Unpooled.buffer();
        try {
            AmqpMessage message = AmqpMessage.decode(empty);
            assertNull(message.header());
            assertNull(message.dataBody());
            assertEquals("", message.bodyAsText());
            assertEquals(4, message.headerOrEmpty().priorityOrDefault(),
                    "an absent priority defaults to 4");
        } finally {
            empty.release();
        }
    }

    @Test
    @DisplayName("an amqp-value body is readable even though it is not bytes")
    void amqpValueBodiesAreReadable() {
        AmqpMessage message = new AmqpMessage(null, null, null, null, null,
                List.of(new Described(ULong.of(AmqpMessage.AMQP_VALUE_CODE), "a text body")), null);
        AmqpMessage read = roundTrip(message);
        assertNull(read.dataBody(), "an amqp-value has no byte-string form");
        assertEquals("a text body", read.bodyAsText());
    }

    @Test
    @DisplayName("a section from a newer peer is skipped rather than refused")
    void unknownSectionsAreSkipped() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, new Described(ULong.of(0x7AL), List.of("from the future")));
            AmqpCodec.write(buffer, new Described(ULong.of(AmqpMessage.DATA_CODE),
                    Binary.of("still here".getBytes(StandardCharsets.UTF_8))));
            AmqpMessage message = AmqpMessage.decode(buffer);
            assertEquals("still here", message.bodyAsText());
        } finally {
            buffer.release();
        }
    }
}
