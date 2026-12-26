package com.relaymq.server;

import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/**
 * Splits the inbound byte stream into frames and decodes each into a command.
 *
 * <p>The length prefix is handled by {@link LengthFieldBasedFrameDecoder}, which also enforces the
 * frame size limit — a client claiming an enormous frame is cut off before anything is allocated
 * for it, rather than after.
 */
public final class CommandFrameDecoder extends LengthFieldBasedFrameDecoder {

    public CommandFrameDecoder(int maxFrameBytes) {
        super(maxFrameBytes,
                0,                                  // length field starts at offset 0
                Protocol.LENGTH_FIELD_BYTES,        // and is four bytes wide
                0,                                  // the length counts everything after itself
                Protocol.LENGTH_FIELD_BYTES);       // strip the prefix before handing the frame on
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        ByteBuf frame = (ByteBuf) super.decode(ctx, in);
        if (frame == null) {
            return null; // not a whole frame yet
        }
        try {
            return FrameCodec.decodeCommand(frame);
        } finally {
            // The decoded command owns copies of everything it needs, so the frame goes back to the
            // pool here rather than being left for the handler to remember to free.
            frame.release();
        }
    }
}
