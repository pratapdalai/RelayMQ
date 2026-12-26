package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Symbol;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The frame header, including the extended-header case nobody sends and everybody must handle. */
class AmqpFramingTest {

    @Test
    @DisplayName("a frame written by this codec reads back with its channel and body")
    void framesRoundTrip() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            int size = AmqpFraming.beginFrame(buffer, AmqpFraming.TYPE_AMQP, 7);
            PerformativeCodec.write(buffer, new Performative.End(null));
            AmqpFraming.endFrame(buffer, size);

            AmqpFraming.Header header = AmqpFraming.readHeader(buffer);
            assertEquals(AmqpFraming.TYPE_AMQP, header.type());
            assertEquals(7, header.channel());
            assertFalse(header.isHeartbeat());
            assertInstanceOf(Performative.End.class, PerformativeCodec.read(buffer));
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("an empty frame is a heartbeat")
    void emptyFramesAreHeartbeats() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpFraming.writeHeartbeat(buffer);
            assertEquals(8, buffer.readableBytes());
            AmqpFraming.Header header = AmqpFraming.readHeader(buffer);
            assertTrue(header.isHeartbeat());
            assertEquals(0, header.bodyBytes());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("an extended header is skipped, because the body starts where doff says")
    void extendedHeadersAreSkipped() {
        // doff = 4 words = 16 bytes, so eight bytes of extended header sit between the header and
        // the body. A decoder that assumes the body begins at byte 8 reads the padding as a frame.
        ByteBuf buffer = Unpooled.buffer();
        try {
            buffer.writeInt(0);
            buffer.writeByte(4);
            buffer.writeByte(AmqpFraming.TYPE_AMQP);
            buffer.writeShort(3);
            buffer.writeLong(0xDEADBEEFCAFEBABEL);
            PerformativeCodec.write(buffer, new Performative.Close(null));
            buffer.setInt(0, buffer.writerIndex());

            AmqpFraming.Header header = AmqpFraming.readHeader(buffer);
            assertEquals(3, header.channel());
            assertInstanceOf(Performative.Close.class, PerformativeCodec.read(buffer));
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a data offset inside the header, or past the frame, is refused")
    void impossibleDataOffsetsAreRefused() {
        ByteBuf tooSmall = Unpooled.buffer();
        tooSmall.writeInt(8).writeByte(1).writeByte(0).writeShort(0);
        try {
            assertThrows(AmqpDecodeException.class, () -> AmqpFraming.readHeader(tooSmall));
        } finally {
            tooSmall.release();
        }

        ByteBuf pastEnd = Unpooled.buffer();
        pastEnd.writeInt(12).writeByte(8).writeByte(0).writeShort(0).writeInt(0);
        try {
            assertThrows(AmqpDecodeException.class, () -> AmqpFraming.readHeader(pastEnd));
        } finally {
            pastEnd.release();
        }
    }

    @Test
    @DisplayName("a frame smaller than its own header is refused")
    void undersizedFramesAreRefused() {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeInt(4).writeByte(2).writeByte(0).writeShort(0);
        try {
            AmqpDecodeException refused =
                    assertThrows(AmqpDecodeException.class, () -> AmqpFraming.readHeader(buffer));
            assertTrue(refused.getMessage().contains("smaller than its own header"),
                    refused.getMessage());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("the protocol headers are the exact bytes the specification names")
    void protocolHeadersAreExact() {
        assertEquals("AMQP", new String(AmqpFraming.AMQP_PROTOCOL_HEADER, 0, 4,
                java.nio.charset.StandardCharsets.US_ASCII));
        assertEquals(0, AmqpFraming.AMQP_PROTOCOL_HEADER[4]);
        assertEquals(3, AmqpFraming.SASL_PROTOCOL_HEADER[4]);
        assertEquals(2, AmqpFraming.TLS_PROTOCOL_HEADER[4]);
        for (byte[] header : List.of(AmqpFraming.AMQP_PROTOCOL_HEADER,
                AmqpFraming.SASL_PROTOCOL_HEADER, AmqpFraming.TLS_PROTOCOL_HEADER)) {
            assertEquals(8, header.length);
            assertEquals(1, header[5], "major version");
            assertEquals(0, header[6], "minor version");
            assertEquals(0, header[7], "revision");
        }
    }

    @Test
    @DisplayName("SASL frames round-trip, and an init never prints its password")
    void saslFramesRoundTrip() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            int size = AmqpFraming.beginFrame(buffer, AmqpFraming.TYPE_SASL, 0);
            SaslPerformative.write(buffer, new SaslPerformative.Mechanisms(
                    List.of(Symbol.of("PLAIN"), Symbol.of("ANONYMOUS"))));
            AmqpFraming.endFrame(buffer, size);

            AmqpFraming.Header header = AmqpFraming.readHeader(buffer);
            assertEquals(AmqpFraming.TYPE_SASL, header.type());
            SaslPerformative.Mechanisms read =
                    (SaslPerformative.Mechanisms) SaslPerformative.read(buffer);
            assertEquals(List.of(Symbol.of("PLAIN"), Symbol.of("ANONYMOUS")),
                    read.serverMechanisms());
        } finally {
            buffer.release();
        }

        SaslPerformative.Init init = new SaslPerformative.Init(Symbol.of("PLAIN"),
                Binary.of("\0alice\0s3cret".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                "mq.example");
        assertFalse(init.toString().contains("s3cret"),
                "a credential must never reach a log through toString");
        assertTrue(init.toString().contains("withheld"), init.toString());
        assertFalse(new SaslPerformative.Response(Binary.of((byte) 1)).toString().contains("Binary("));
    }

    @Test
    @DisplayName("several mechanisms are offered as an array, which is the first frame a client reads")
    void mechanismsAreOfferedAsAnArray() {
        // The bug this guards against cost a working broker: offered as a list, every proton-based
        // client answers "Incorrect type used" and hangs up on the very first frame, so the broker
        // appears to accept connections and serve nobody.
        ByteBuf buffer = Unpooled.buffer();
        try {
            SaslPerformative.write(buffer, new SaslPerformative.Mechanisms(
                    List.of(Symbol.of("PLAIN"), Symbol.of("ANONYMOUS"))));
            boolean hasArray = false;
            for (int i = 0; i < buffer.writerIndex(); i++) {
                hasArray |= buffer.getUnsignedByte(i) == 0xF0;
            }
            assertTrue(hasArray, "two mechanisms must be an array, not a list");
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a single mechanism is sent bare, which is what clients expect")
    void oneMechanismIsSentBare() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            SaslPerformative.write(buffer,
                    new SaslPerformative.Mechanisms(List.of(Symbol.of("ANONYMOUS"))));
            SaslPerformative.Mechanisms read =
                    (SaslPerformative.Mechanisms) SaslPerformative.read(buffer);
            assertEquals(List.of(Symbol.of("ANONYMOUS")), read.serverMechanisms());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a sasl outcome carries its code")
    void saslOutcomesRoundTrip() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            SaslPerformative.write(buffer,
                    SaslPerformative.Outcome.of(SaslPerformative.Outcome.AUTH_FAILED));
            SaslPerformative.Outcome read = (SaslPerformative.Outcome) SaslPerformative.read(buffer);
            assertEquals(SaslPerformative.Outcome.AUTH_FAILED, read.code().intValue());
        } finally {
            buffer.release();
        }
    }
}
