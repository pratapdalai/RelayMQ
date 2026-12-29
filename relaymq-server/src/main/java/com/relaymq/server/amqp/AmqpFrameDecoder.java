package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.server.InboundBacklog;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

/**
 * Splits an AMQP byte stream into protocol headers and frames.
 *
 * <h2>Why this cannot be a LengthFieldBasedFrameDecoder</h2>
 *
 * <p>An AMQP connection does not begin with frames. It begins with an eight-byte protocol header
 * that has no length field, and after a SASL layer it begins with <em>another</em> one. A generic
 * length-prefixed decoder would read the header's first four bytes — {@code "AMQP"} — as a frame
 * length of 1,095,844,688 and wait for a gigabyte that is never coming.
 *
 * <p>So this decoder has two modes and is told when to switch. It starts expecting a header, and the
 * connection tells it to expect the second one. Getting that wrong in either direction loses the
 * stream, which is why the switch is explicit rather than inferred from the bytes.
 *
 * <h2>Why the switch happens before the outcome is written</h2>
 *
 * <p>The connection runs on a broker thread and this decoder on an I/O thread, so "tell the decoder
 * once the SASL outcome has been sent" is a race: the client answers an outcome with the second
 * protocol header, and that header can be decoded here before the broker thread gets as far as
 * flipping the mode. The decoder then reads {@code "AMQP"} as a frame length of 1,095,586,128 and
 * kills the connection -- intermittently, under load, on about one connection in fifty.
 *
 * <p>So the mode is flipped <em>before</em> the outcome goes out, and the flag is volatile because
 * the two threads are genuinely different ones.
 */
public final class AmqpFrameDecoder extends ByteToMessageDecoder {

    /** The eight bytes that open a connection, or follow a SASL layer. */
    record ProtocolHeader(byte[] bytes) {
    }

    /**
     * One frame, with its reader positioned at the body.
     *
     * <p>The buffer is retained and the handler releases it. A slice rather than a copy: a transfer
     * carries the whole message, and copying every one of them through the broker would double the
     * cost of the thing this protocol exists to make fast.
     */
    record Frame(int type, int channel, ByteBuf body) {
    }

    private final int maxFrameSize;
    // Written by the broker thread, read by the I/O thread; see the class comment.
    private volatile boolean expectHeader = true;

    /**
     * Reading does not wait for a peer that is not reading. A client may send on one thread and
     * receive on the same, and then each end would be waiting for the other to read first.
     */
    private final InboundBacklog backlog = new InboundBacklog(false);

    /** The stream has been lost, and the rest of it is thrown away. */
    private boolean discarding;

    public AmqpFrameDecoder(int maxFrameSize) {
        this.maxFrameSize = maxFrameSize;
    }

    /** Tells the decoder the next thing on the wire is a protocol header, not a frame. */
    void expectProtocolHeader() {
        expectHeader = true;
    }

    InboundBacklog backlog() {
        return backlog;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (discarding) {
            in.skipBytes(in.readableBytes());
            return;
        }
        try {
            decodeOne(ctx, in, out);
        } catch (RuntimeException e) {
            // Once, and not again for every read that follows. The peer is being told why and given
            // a few seconds to read it; a second failure would close the socket under it, and what
            // it goes on sending would be kept until then.
            discarding = true;
            in.skipBytes(in.readableBytes());
            throw e;
        }
    }

    private void decodeOne(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (expectHeader) {
            if (in.readableBytes() < AmqpFraming.PROTOCOL_HEADER_BYTES) {
                return;
            }
            byte[] header = new byte[AmqpFraming.PROTOCOL_HEADER_BYTES];
            in.readBytes(header);
            expectHeader = false;
            out.add(new ProtocolHeader(header));
            return;
        }

        if (in.readableBytes() < Integer.BYTES) {
            return;
        }
        int size = in.getInt(in.readerIndex());
        if (size < AmqpFraming.FRAME_HEADER_BYTES) {
            // Refused here rather than in the framing code, because at this point the stream itself
            // is lost: there is no way to know where the next frame starts.
            throw new AmqpDecodeException("a frame declared a size of " + size
                    + ", which is smaller than a frame header");
        }
        if (size > maxFrameSize) {
            throw new AmqpDecodeException("a frame of " + size
                    + " bytes exceeds the negotiated maximum of " + maxFrameSize);
        }
        if (in.readableBytes() < size) {
            return;
        }

        ByteBuf frame = in.readRetainedSlice(size);
        try {
            AmqpFraming.Header header = AmqpFraming.readHeader(frame);
            backlog.arrived(ctx, frame.readableBytes());
            out.add(new Frame(header.type(), header.channel(), frame));
        } catch (RuntimeException e) {
            frame.release();
            throw e;
        }
    }
}
