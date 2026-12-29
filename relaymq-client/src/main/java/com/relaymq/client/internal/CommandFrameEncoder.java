package com.relaymq.client.internal;

import com.relaymq.protocol.FrameCodec;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/**
 * Writes a command as a framed, length-prefixed message, in the version the connection's
 * {@link ResponseFrameDecoder} has settled on.
 */
public final class CommandFrameEncoder extends MessageToByteEncoder<FrameCodec.CommandEnvelope> {

    private final ResponseFrameDecoder decoder;

    public CommandFrameEncoder(ResponseFrameDecoder decoder) {
        this.decoder = decoder;
    }

    @Override
    protected void encode(ChannelHandlerContext ctx, FrameCodec.CommandEnvelope envelope, ByteBuf out) {
        decoder.codec().encodeCommand(out, envelope.correlationId(), envelope.command());
    }
}
