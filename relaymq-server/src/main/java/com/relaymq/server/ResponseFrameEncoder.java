package com.relaymq.server;

import com.relaymq.protocol.FrameCodec;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/** Writes a response as a framed, length-prefixed message. */
public final class ResponseFrameEncoder extends MessageToByteEncoder<FrameCodec.ResponseEnvelope> {

    @Override
    protected void encode(ChannelHandlerContext ctx, FrameCodec.ResponseEnvelope envelope, ByteBuf out) {
        FrameCodec.encodeResponse(out, envelope.correlationId(), envelope.response());
    }
}
