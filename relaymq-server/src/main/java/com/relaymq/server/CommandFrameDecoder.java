package com.relaymq.server;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.VersionRange;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/**
 * Splits the inbound byte stream into frames and decodes each into a command.
 *
 * <p>The length prefix is handled by {@link LengthFieldBasedFrameDecoder}, which also enforces the
 * frame size limit — a client claiming an enormous frame is cut off before anything is allocated
 * for it, rather than after.
 *
 * <h2>The connection's version</h2>
 *
 * <p>Settled here, by the first {@code Connect} that passes through, before the frame behind it is
 * decoded. The handler that answers the {@code Connect} reaches the same version from the same two
 * ranges, on another thread, and must not be the one to say so: a client may have written its next
 * frame already, and by the time the handler ran it would have been decoded in the wrong shape.
 *
 * <p>Only the first, because only the first can open a session. {@link ResponseFrameEncoder} reads
 * the result; both run on the channel's event loop, so the field needs no more than to be there.
 */
public final class CommandFrameDecoder extends LengthFieldBasedFrameDecoder {

    private final VersionRange spoken;
    private FrameCodec codec;
    private boolean handshakeSeen;

    /**
     * @param spoken the protocol versions this broker speaks. Until a client has said which it
     *               speaks, the oldest is assumed
     */
    public CommandFrameDecoder(int maxFrameBytes, VersionRange spoken) {
        super(maxFrameBytes,
                0,                                  // length field starts at offset 0
                Protocol.LENGTH_FIELD_BYTES,        // and is four bytes wide
                0,                                  // the length counts everything after itself
                Protocol.LENGTH_FIELD_BYTES);       // strip the prefix before handing the frame on
        this.spoken = spoken;
        this.codec = FrameCodec.at(spoken.oldest());
    }

    /** The codec for the version this connection is using. For use on the event loop only. */
    FrameCodec codec() {
        return codec;
    }

    /**
     * Stops reading from a client that is not reading its answers, until it does.
     *
     * <p>Every request has an answer, and an answer that cannot be sent waits in this broker's
     * memory. Without this a client that sent requests and never read would fill it, and would not
     * even have to log in: what is sent before a {@code Connect} is refused, and a refusal is an
     * answer too.
     *
     * <p>Here and not in the handler that answers, because that one runs on another thread, behind
     * every frame already decoded, and reading would go on until it got round to this.
     */
    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        ctx.channel().config().setAutoRead(ctx.channel().isWritable());
        super.channelWritabilityChanged(ctx);
    }

    @Override
    protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
        ByteBuf frame = (ByteBuf) super.decode(ctx, in);
        if (frame == null) {
            return null; // not a whole frame yet
        }
        try {
            FrameCodec.CommandEnvelope envelope = codec.decodeCommand(frame);
            if (!handshakeSeen && envelope.command() instanceof Command.Connect connect) {
                handshakeSeen = true;
                spoken.agreeWith(connect.versions())
                        .ifPresent(agreed -> codec = FrameCodec.at(agreed));
            }
            return envelope;
        } finally {
            // The decoded command owns copies of everything it needs, so the frame goes back to the
            // pool here rather than being left for the handler to remember to free.
            frame.release();
        }
    }
}
