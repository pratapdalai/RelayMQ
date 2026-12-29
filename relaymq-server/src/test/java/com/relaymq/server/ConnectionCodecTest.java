package com.relaymq.server;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The two ends of the native pipeline: which version they are in, and what is sent when an answer
 * cannot be.
 */
class ConnectionCodecTest {

    private final CommandFrameDecoder decoder =
            new CommandFrameDecoder(Protocol.MAX_FRAME_BYTES, new VersionRange(12, 13));
    private final EmbeddedChannel channel =
            new EmbeddedChannel(decoder, new ResponseFrameEncoder(decoder));

    @AfterEach
    void close() {
        channel.finishAndReleaseAll();
    }

    private void receive(int version, Command... commands) {
        ByteBuf frames = Unpooled.buffer();
        for (Command command : commands) {
            FrameCodec.at(version).encodeCommand(frames, 1, command);
        }
        channel.writeInbound(frames);
    }

    @Test
    @DisplayName("the frame behind the handshake is read in the version the handshake settled")
    void theVersionChangesBetweenTwoFrames() {
        ByteBuf frames = Unpooled.buffer();
        FrameCodec.at(12).encodeCommand(frames, 1,
                Command.Connect.anonymous(new VersionRange(13, 13), "one version, no waiting"));
        FrameCodec.at(13).encodeCommand(frames, 2, new Command.FetchRecords("r", 0, 0, 1, 0, 2, 0));
        channel.writeInbound(frames);

        assertInstanceOf(Command.Connect.class,
                ((FrameCodec.CommandEnvelope) channel.readInbound()).command());
        assertEquals(2, assertInstanceOf(Command.FetchRecords.class,
                ((FrameCodec.CommandEnvelope) channel.readInbound()).command()).logFormat());
        assertEquals(13, decoder.codec().version());
    }

    @Test
    @DisplayName("only the first handshake settles it")
    void aSecondHandshakeChangesNothing() {
        assertEquals(12, decoder.codec().version(), "nothing agreed yet");
        receive(12, Command.Connect.anonymous(12, "first"));
        receive(12, Command.Connect.anonymous(13, "second"));

        assertEquals(12, decoder.codec().version());
    }

    @Test
    @DisplayName("a handshake with nothing in common settles nothing, and neither does the next")
    void noVersionInCommonLeavesTheOldest() {
        receive(12, Command.Connect.anonymous(99, "first"), Command.Connect.anonymous(13, "second"));

        assertEquals(12, decoder.codec().version());
    }

    @Test
    @DisplayName("an answer is written in the version the handshake settled")
    void answersAreInTheVersionAgreed() {
        Response.BrokerInfo info = new Response.BrokerInfo("0.2.0", 13, 1L, 2, 3L, 4L, 5, 6, 7, 8L,
                9L, 10L, 11, 12L, 13L, 14L, 15L, true, false, 12, 2);
        for (int version : new int[] {12, 13}) {
            CommandFrameDecoder agreeing =
                    new CommandFrameDecoder(Protocol.MAX_FRAME_BYTES, new VersionRange(12, 13));
            EmbeddedChannel connection =
                    new EmbeddedChannel(agreeing, new ResponseFrameEncoder(agreeing));
            ByteBuf connect = Unpooled.buffer();
            FrameCodec.at(12).encodeCommand(connect, 1, Command.Connect.anonymous(version, "client"));
            connection.writeInbound(connect);

            ByteBuf expected = Unpooled.buffer();
            FrameCodec.at(version).encodeResponse(expected, 5, info);
            connection.writeOutbound(new FrameCodec.ResponseEnvelope(5, info));
            ByteBuf sent = connection.readOutbound();
            // The bytes, because a reader of version 12 stops before the difference and is content.
            assertEquals(io.netty.buffer.ByteBufUtil.hexDump(expected),
                    io.netty.buffer.ByteBufUtil.hexDump(sent), "version " + version);
            sent.release();
            connection.finishAndReleaseAll();
        }
    }

    @Test
    @DisplayName("an answer too large to send is replaced by one that says so, under the same id")
    void anAnswerThatCannotBeSentIsStillAnswered() {
        channel.writeOutbound(new FrameCodec.ResponseEnvelope(77, new Response.Delivered(
                1L, "ORDERS", (byte) 4, 0L, 0L, 0, 0, Map.of(), new byte[Protocol.MAX_FRAME_BYTES])));

        ByteBuf frame = channel.readOutbound();
        assertEquals(frame.readInt(), frame.readableBytes(), "one whole frame and no part of another");
        FrameCodec.ResponseEnvelope envelope = FrameCodec.at(12).decodeResponse(frame);
        frame.release();
        assertEquals(77, envelope.correlationId());
        Response.Error error = assertInstanceOf(Response.Error.class, envelope.response());
        assertEquals(ErrorCode.INTERNAL_ERROR, error.errorCode());
        assertTrue(error.message().contains("could not send its answer"), error.message());
        assertNull(channel.readOutbound());
    }
}
