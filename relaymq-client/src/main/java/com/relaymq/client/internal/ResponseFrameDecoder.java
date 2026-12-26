package com.relaymq.client.internal;

import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/** Splits the inbound stream into frames and decodes each into a response. */
public final class ResponseFrameDecoder extends LengthFieldBasedFrameDecoder {

    public ResponseFrameDecoder() {
        super(Protocol.MAX_FRAME_BYTES, 0, Protocol.LENGTH_FIELD_BYTES, 0,
                Protocol.LENGTH_FIELD_BYTES);
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        ByteBuf frame = (ByteBuf) super.decode(ctx, in);
        if (frame == null) {
            return null;
        }
        try {
            return FrameCodec.decodeResponse(frame);
        } finally {
            frame.release();
        }
    }
}
