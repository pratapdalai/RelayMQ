package com.relaymq.client.internal;

import com.relaymq.protocol.FrameCodec;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/** Writes a command as a framed, length-prefixed message. */
public final class CommandFrameEncoder extends MessageToByteEncoder<FrameCodec.CommandEnvelope> {

    @Override
    protected void encode(ChannelHandlerContext ctx, FrameCodec.CommandEnvelope envelope, ByteBuf out) {
        FrameCodec.encodeCommand(out, envelope.correlationId(), envelope.command());
    }
}
