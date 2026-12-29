package com.relaymq.server;

import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Response;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Writes a response as a framed, length-prefixed message, in the version the connection's
 * {@link CommandFrameDecoder} has settled on.
 *
 * <p>An answer that cannot be written is replaced by an {@code Error} saying so, under the same
 * correlation id. The caller is waiting for exactly one answer to that request, and without this it
 * got none: the failure went to a write nobody was watching, and the caller to its timeout.
 */
public final class ResponseFrameEncoder extends MessageToByteEncoder<FrameCodec.ResponseEnvelope> {

    private static final Logger LOG = Logger.getLogger(ResponseFrameEncoder.class.getName());

    private final CommandFrameDecoder decoder;

    public ResponseFrameEncoder(CommandFrameDecoder decoder) {
        this.decoder = decoder;
    }

    @Override
    protected void encode(ChannelHandlerContext ctx, FrameCodec.ResponseEnvelope envelope, ByteBuf out) {
        FrameCodec codec = decoder.codec();
        int start = out.writerIndex();
        try {
            codec.encodeResponse(out, envelope.correlationId(), envelope.response());
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "could not send a "
                    + envelope.response().getClass().getSimpleName() + " to "
                    + ctx.channel().remoteAddress(), e);
            out.writerIndex(start);
            codec.encodeResponse(out, envelope.correlationId(), new Response.Error(
                    ErrorCode.INTERNAL_ERROR,
                    "the broker could not send its answer: " + e.getMessage()));
        }
    }
}
