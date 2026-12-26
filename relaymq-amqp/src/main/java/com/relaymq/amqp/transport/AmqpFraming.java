package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.AmqpDecodeException;
import io.netty.buffer.ByteBuf;

/**
 * The frame header, and the protocol headers that precede the first one.
 *
 * <pre>
 *   size     uint32   the whole frame, this field included
 *   doff     ubyte    where the body starts, in 4-byte words; at least 2
 *   type     ubyte    0x00 an AMQP frame, 0x01 a SASL frame
 *   channel  uint16   which session, on an AMQP frame
 *   ...               doff*4 - 8 bytes of extended header, which nobody uses
 *   body              a performative, then any message payload
 * </pre>
 *
 * <p>{@code doff} is the part worth care. It is a <em>word</em> count, so the body begins at
 * {@code doff * 4} and anything between byte 8 and there is an extended header to be skipped. No
 * implementation in practice sends one, which is exactly why a decoder that assumes the body starts
 * at byte 8 passes every test and then fails against the one peer that does.
 *
 * <p>A frame with no body at all is a heartbeat: eight bytes, sent to keep an idle connection from
 * being timed out, and to be answered by nothing.
 */
public final class AmqpFraming {

    /** {@code AMQP} 0 1 0 0 — the bare protocol, offered once SASL has finished. */
    public static final byte[] AMQP_PROTOCOL_HEADER = {'A', 'M', 'Q', 'P', 0, 1, 0, 0};

    /** {@code AMQP} 3 1 0 0 — the SASL security layer. */
    public static final byte[] SASL_PROTOCOL_HEADER = {'A', 'M', 'Q', 'P', 3, 1, 0, 0};

    /** {@code AMQP} 2 1 0 0 — TLS negotiated inside the protocol, which this broker does not do. */
    public static final byte[] TLS_PROTOCOL_HEADER = {'A', 'M', 'Q', 'P', 2, 1, 0, 0};

    public static final int PROTOCOL_HEADER_BYTES = 8;
    public static final int FRAME_HEADER_BYTES = 8;

    public static final int TYPE_AMQP = 0x00;
    public static final int TYPE_SASL = 0x01;

    /**
     * The smallest frame size a peer is allowed to ask for.
     *
     * <p>From the specification. A peer offering less than this could not carry a frame header plus
     * the smallest useful body, so it is refused at {@code open} rather than discovered later when a
     * message will not fit.
     */
    public static final int MIN_MAX_FRAME_SIZE = 512;

    private AmqpFraming() {
    }

    /** Writes a frame header with a placeholder size, returning the index to patch. */
    public static int beginFrame(ByteBuf out, int type, int channel) {
        int sizeIndex = out.writerIndex();
        out.writeInt(0);
        out.writeByte(2);
        out.writeByte(type);
        out.writeShort(channel);
        return sizeIndex;
    }

    /** Fills in the size of a frame begun at {@code sizeIndex}. */
    public static void endFrame(ByteBuf out, int sizeIndex) {
        out.setInt(sizeIndex, out.writerIndex() - sizeIndex);
    }

    /** Writes an empty frame: the heartbeat. */
    public static void writeHeartbeat(ByteBuf out) {
        out.writeInt(FRAME_HEADER_BYTES);
        out.writeByte(2);
        out.writeByte(TYPE_AMQP);
        out.writeShort(0);
    }

    /**
     * A decoded frame header, with the reader positioned at the body.
     *
     * @param type      {@link #TYPE_AMQP} or {@link #TYPE_SASL}
     * @param channel   the session this concerns
     * @param bodyBytes how many bytes of body follow; zero means a heartbeat
     */
    public record Header(int type, int channel, int bodyBytes) {

        public boolean isHeartbeat() {
            return bodyBytes == 0;
        }
    }

    /**
     * Reads a frame header and leaves the reader at the first byte of the body.
     *
     * @param frame the whole frame, size field included
     */
    public static Header readHeader(ByteBuf frame) {
        if (frame.readableBytes() < FRAME_HEADER_BYTES) {
            throw new AmqpDecodeException("a frame header needs " + FRAME_HEADER_BYTES
                    + " bytes, got " + frame.readableBytes());
        }
        int start = frame.readerIndex();
        long size = frame.readUnsignedInt();
        int dataOffsetWords = frame.readUnsignedByte();
        int type = frame.readUnsignedByte();
        int channel = frame.readUnsignedShort();

        if (size < FRAME_HEADER_BYTES) {
            throw new AmqpDecodeException("a frame declared a size of " + size
                    + ", smaller than its own header");
        }
        if (dataOffsetWords < 2) {
            throw new AmqpDecodeException("a frame declared a data offset of " + dataOffsetWords
                    + " words, which is inside its own header");
        }
        int bodyStart = start + dataOffsetWords * 4;
        int frameEnd = (int) (start + size);
        if (bodyStart > frameEnd || frameEnd > frame.writerIndex()) {
            throw new AmqpDecodeException("a frame's data offset of " + dataOffsetWords
                    + " words puts its body past the end of the frame");
        }
        // Skip whatever extended header there was. Nobody sends one; everybody must cope with one.
        frame.readerIndex(bodyStart);
        return new Header(type, channel, frameEnd - bodyStart);
    }
}
