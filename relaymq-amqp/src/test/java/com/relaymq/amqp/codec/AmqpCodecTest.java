package com.relaymq.amqp.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The AMQP type system.
 *
 * <p>The weight is on <em>reading</em> encodings this codec does not itself write. A codec that only
 * reads back what it wrote proves almost nothing about interoperability: every AMQP type has several
 * legal encodings, writers pick freely between them, and the usual failure is a decoder that only
 * accepts its own writer's choices.
 */
class AmqpCodecTest {

    private static Object roundTrip(Object value) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, value);
            Object read = AmqpCodec.read(buffer);
            assertEquals(0, buffer.readableBytes(),
                    "the decoder must consume exactly what the encoder wrote");
            return read;
        } finally {
            buffer.release();
        }
    }

    private static Object decode(int... unsignedBytes) {
        byte[] bytes = new byte[unsignedBytes.length];
        for (int i = 0; i < unsignedBytes.length; i++) {
            bytes[i] = (byte) unsignedBytes[i];
        }
        ByteBuf buffer = Unpooled.wrappedBuffer(bytes);
        try {
            return AmqpCodec.read(buffer);
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("every primitive round-trips as the type it went in as")
    void primitivesRoundTrip() {
        assertEquals(null, roundTrip(null));
        assertEquals(true, roundTrip(true));
        assertEquals(false, roundTrip(false));
        assertEquals((byte) -7, roundTrip((byte) -7));
        assertEquals((short) -300, roundTrip((short) -300));
        assertEquals(-70000, roundTrip(-70000));
        assertEquals(42, roundTrip(42));
        assertEquals(-5_000_000_000L, roundTrip(-5_000_000_000L));
        assertEquals(1.5f, roundTrip(1.5f));
        assertEquals(1.0e300, roundTrip(1.0e300));
        assertEquals('q', roundTrip('q'));
        assertEquals("hello", roundTrip("hello"));
        assertEquals(Symbol.of("amqp:accepted:list"), roundTrip(Symbol.of("amqp:accepted:list")));
        assertEquals(new UByte((byte) 200), roundTrip(new UByte((byte) 200)));
        assertEquals(new UShort((short) 40000), roundTrip(new UShort((short) 40000)));
        assertEquals(UInt.of(3_000_000_000L), roundTrip(UInt.of(3_000_000_000L)));
        assertEquals(ULong.of(-1L), roundTrip(ULong.of(-1L)));
        UUID id = UUID.randomUUID();
        assertEquals(id, roundTrip(id));
        assertEquals(new AmqpCodec.Timestamp(1_700_000_000_000L),
                roundTrip(new AmqpCodec.Timestamp(1_700_000_000_000L)));
    }

    @Test
    @DisplayName("a symbol stays a symbol and a string stays a string")
    void symbolsAndStringsDoNotCollapse() {
        // The distinction is on the wire and peers check it: a capability sent as a string is
        // refused by clients that are strict about it.
        assertInstanceOf(Symbol.class, roundTrip(Symbol.of("durable")));
        assertInstanceOf(String.class, roundTrip("durable"));
        ByteBuf asSymbol = Unpooled.buffer();
        ByteBuf asString = Unpooled.buffer();
        try {
            AmqpCodec.write(asSymbol, Symbol.of("durable"));
            AmqpCodec.write(asString, "durable");
            assertEquals(AmqpCodec.SYMBOL_8, asSymbol.getUnsignedByte(0));
            assertEquals(AmqpCodec.STRING_8, asString.getUnsignedByte(0));
        } finally {
            asSymbol.release();
            asString.release();
        }
    }

    @Test
    @DisplayName("binary compares by content, because delivery tags are looked up by value")
    void binaryHasValueEquality() {
        assertEquals(Binary.of((byte) 1, (byte) 2), roundTrip(Binary.of((byte) 1, (byte) 2)));
        Map<Binary, String> byTag = new LinkedHashMap<>();
        byTag.put(Binary.of((byte) 9), "delivery");
        assertEquals("delivery", byTag.get(Binary.of((byte) 9)));
    }

    @Test
    @DisplayName("the compact encodings a real peer sends are all accepted")
    void acceptsEveryLegalEncodingOfTheSameValue() {
        // uint zero: three ways to say it.
        assertEquals(UInt.ZERO, decode(0x43));
        assertEquals(UInt.ZERO, decode(0x52, 0x00));
        assertEquals(UInt.ZERO, decode(0x70, 0x00, 0x00, 0x00, 0x00));
        // ulong zero, likewise.
        assertEquals(ULong.of(0), decode(0x44));
        assertEquals(ULong.of(0), decode(0x53, 0x00));
        assertEquals(ULong.of(0), decode(0x80, 0, 0, 0, 0, 0, 0, 0, 0));
        // boolean, two ways.
        assertEquals(true, decode(0x41));
        assertEquals(true, decode(0x56, 0x01));
        assertEquals(false, decode(0x42));
        assertEquals(false, decode(0x56, 0x00));
        // int, small and full.
        assertEquals(5, decode(0x54, 0x05));
        assertEquals(5, decode(0x71, 0x00, 0x00, 0x00, 0x05));
        // long, small and full.
        assertEquals(-1L, decode(0x55, 0xFF));
        assertEquals(-1L, decode(0x81, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF));
        // An empty list has its own constructor, and a list8 of zero is also legal.
        assertEquals(List.of(), decode(0x45));
        assertEquals(List.of(), decode(0xC0, 0x01, 0x00));
    }

    @Test
    @DisplayName("a list32 whose size fits in a byte is still read as a list32")
    void compoundSizeWidthComesFromTheConstructorNotTheValue() {
        // size=0x05 counts the 4-byte count field plus one element; the width of that count field is
        // fixed by the 0xD0 constructor. Guessing it from the size decodes three bytes short.
        Object value = decode(0xD0, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x01, 0x41);
        assertEquals(List.of(true), value);

        // The same list in the compact form, where the count really is one byte.
        assertEquals(List.of(true), decode(0xC0, 0x02, 0x01, 0x41));
    }

    @Test
    @DisplayName("lists and maps nest, and a map keeps the order it arrived in")
    void compoundsNest() {
        Map<Object, Object> inner = new LinkedHashMap<>();
        inner.put(Symbol.of("first"), 1);
        inner.put(Symbol.of("second"), "two");
        inner.put("third", List.of(1, 2, 3));
        List<Object> outer = List.of("a", inner, List.of(), 7L);

        Object read = roundTrip(outer);
        assertEquals(outer, read);
        @SuppressWarnings("unchecked")
        Map<Object, Object> readInner = (Map<Object, Object>) ((List<Object>) read).get(1);
        assertEquals(List.of(Symbol.of("first"), Symbol.of("second"), "third"),
                new ArrayList<>(readInner.keySet()),
                "a map handed through this broker must come out in the order it went in");
    }

    @Test
    @DisplayName("an array states its element type once and every element shares it")
    void arraysShareOneConstructor() {
        // array8: size, count, then one constructor (0xA3 sym8) and the values' bodies.
        Object read = decode(0xE0, 0x10, 0x02, 0xA3,
                0x06, 'S', 'H', 'A', 'R', 'E', 'D',
                0x06, 'A', 'N', 'O', 'T', 'H', 'R');
        assertEquals(List.of(Symbol.of("SHARED"), Symbol.of("ANOTHR")), read);
    }

    @Test
    @DisplayName("an array of described types states the descriptor once too")
    void arraysOfDescribedTypesShareTheDescriptor() {
        // Used by error conditions and filter sets, and easy to get wrong: the descriptor comes
        // before the element constructor, not once per element.
        Object read = decode(0xE0, 0x07, 0x02, 0x00, 0x53, 0x24, 0x50, 0x01, 0x02);
        assertEquals(List.of(new Described(ULong.of(0x24), new UByte((byte) 1)),
                new Described(ULong.of(0x24), new UByte((byte) 2))), read);
    }

    @Test
    @DisplayName("a described type carries its descriptor through")
    void describedTypesRoundTrip() {
        Described accepted = new Described(ULong.of(0x24), List.of());
        assertEquals(accepted, roundTrip(accepted));
        assertEquals(0x24, ((Described) roundTrip(accepted)).code());

        // Descriptors may also be symbolic, and then there is no numeric code.
        Described symbolic = new Described(Symbol.of("amqp:accepted:list"), List.of());
        assertEquals(symbolic, roundTrip(symbolic));
        assertEquals(-1, ((Described) roundTrip(symbolic)).code());
    }

    @Test
    @DisplayName("a string longer than 255 bytes uses the wide form and comes back whole")
    void longStringsUseTheWideForm() {
        String long_ = "x".repeat(300);
        assertEquals(long_, roundTrip(long_));
        // Multi-byte UTF-8 must be counted in bytes, not characters: 200 of these is 600 bytes.
        String multibyte = "\u00e9\u00e8\u00ea".repeat(100);
        assertEquals(multibyte, roundTrip(multibyte));
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, multibyte);
            assertEquals(AmqpCodec.STRING_32, buffer.getUnsignedByte(0));
            assertEquals(600, buffer.getInt(1));
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a declared length longer than the frame is refused, not believed")
    void declaredLengthsAreBoundsChecked() {
        // A string claiming 200 bytes with two present.
        AmqpDecodeException truncated = assertThrows(AmqpDecodeException.class,
                () -> decode(0xA1, 0xC8, 'h', 'i'));
        assertTrue(truncated.getMessage().contains("truncated"), truncated.getMessage());

        // A 4-byte length with the high bit set, which as a Java int is negative.
        assertThrows(AmqpDecodeException.class,
                () -> decode(0xB1, 0xFF, 0xFF, 0xFF, 0xFF, 'h', 'i'));

        // A list claiming more bytes than the buffer holds, before anything is allocated for it.
        assertThrows(AmqpDecodeException.class,
                () -> decode(0xD0, 0x7F, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x01));

        // A compound whose declared size cannot even cover its own count field.
        assertThrows(AmqpDecodeException.class, () -> decode(0xD0, 0x00, 0x00, 0x00, 0x02));
    }

    @Test
    @DisplayName("an unknown constructor is refused with the byte in the message")
    void unknownConstructorsAreNamed() {
        AmqpDecodeException refused =
                assertThrows(AmqpDecodeException.class, () -> decode(0x3F));
        assertTrue(refused.getMessage().contains("0x3F"), refused.getMessage());
    }

    @Test
    @DisplayName("a map with a repeated key is refused")
    void duplicateMapKeysAreRefused() {
        // map8: size, count=4, then "a":1, "a":2.
        assertThrows(AmqpDecodeException.class,
                () -> decode(0xC1, 0x0B, 0x04, 0xA1, 0x01, 'a', 0x54, 0x01, 0xA1, 0x01, 'a', 0x54, 0x02));
    }

    @Test
    @DisplayName("a decimal nobody interprets is carried through rather than refused")
    void decimalsAreCarriedNotRefused() {
        Object read = decode(0x74, 0x01, 0x02, 0x03, 0x04);
        AmqpCodec.Decimal decimal = assertInstanceOf(AmqpCodec.Decimal.class, read);
        assertEquals(4, decimal.width());
        assertArrayEquals(new byte[] {1, 2, 3, 4}, decimal.bytes());
    }

    @Test
    @DisplayName("an unsigned value past the signed range keeps its magnitude")
    void unsignedValuesDoNotGoNegative() {
        assertEquals(4_294_967_295L, ((UInt) decode(0x70, 0xFF, 0xFF, 0xFF, 0xFF)).longValue());
        assertEquals(255, ((UByte) decode(0x50, 0xFF)).intValue());
        assertEquals(65_535, ((UShort) decode(0x60, 0xFF, 0xFF)).intValue());
        assertEquals("18446744073709551615", decode(0x80, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF).toString());
        // And a uint wraps where the spec says it wraps, rather than overflowing into a negative.
        assertEquals(0L, UInt.of(4_294_967_295L).plus(1).longValue());
    }
    @Test
    @DisplayName("an array of symbols is written as an array, never as a list")
    void symbolArraysAreNotLists() {
        // This is the encoding every proton-based client insists on for a "multiple" field, and a
        // list in its place is answered with amqp:decode-error and a dropped connection. The test
        // asserts the constructor byte itself, because a round-trip through this codec passes
        // either way -- which is exactly how the bug survived until a third-party client saw it.
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, new AmqpCodec.SymbolArray(
                    List.of(Symbol.of("PLAIN"), Symbol.of("ANONYMOUS"))));
            assertEquals(0xF0, buffer.getUnsignedByte(0), "the array32 constructor");
            assertEquals(List.of(Symbol.of("PLAIN"), Symbol.of("ANONYMOUS")), AmqpCodec.read(buffer));
            assertFalse(buffer.isReadable(), "the array's declared size must match what it wrote");
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("one element constructor serves the whole array, chosen for the widest")
    void oneConstructorServesTheWidestElement() {
        String long_ = "x".repeat(300);
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, new AmqpCodec.SymbolArray(
                    List.of(Symbol.of("a"), Symbol.of(long_))));
            // sym32 for both, because an array has one constructor and the long one needs it.
            assertEquals(0xB3, buffer.getUnsignedByte(9), "the element constructor");
            assertEquals(List.of(Symbol.of("a"), Symbol.of(long_)), AmqpCodec.read(buffer));
            assertFalse(buffer.isReadable());
        } finally {
            buffer.release();
        }
    }

}
