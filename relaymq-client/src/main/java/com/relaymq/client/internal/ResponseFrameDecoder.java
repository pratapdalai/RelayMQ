package com.relaymq.client.internal;

import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/**
 * Splits the inbound stream into frames and decodes each into a response.
 *
 * <p>Also what settles the connection's protocol version, when the broker's first {@code Connected}
 * passes through: before the frame behind it is decoded, and on the event loop, where
 * {@link CommandFrameEncoder} reads it. A version that was not offered settles nothing; the client
 * hangs up on it.
 */
public final class ResponseFrameDecoder extends LengthFieldBasedFrameDecoder {

    private final VersionRange offered;
    private FrameCodec codec;
    private boolean settled;

    public ResponseFrameDecoder(VersionRange offered) {
        super(Protocol.MAX_FRAME_BYTES, 0, Protocol.LENGTH_FIELD_BYTES, 0,
                Protocol.LENGTH_FIELD_BYTES);
        this.offered = offered;
        this.codec = FrameCodec.at(offered.oldest());
    }

    /** The codec for the version this connection is using. For use on the event loop only. */
    FrameCodec codec() {
        return codec;
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        ByteBuf frame = (ByteBuf) super.decode(ctx, in);
        if (frame == null) {
            return null;
        }
        try {
            FrameCodec.ResponseEnvelope envelope = codec.decodeResponse(frame);
            if (!settled && envelope.response() instanceof Response.Connected connected
                    && offered.includes(connected.protocolVersion())) {
                settled = true;
                codec = FrameCodec.at(connected.protocolVersion());
            }
            return envelope;
        } finally {
            frame.release();
        }
    }
}
