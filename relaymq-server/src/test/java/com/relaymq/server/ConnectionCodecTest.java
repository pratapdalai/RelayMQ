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
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.TooLongFrameException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
        FrameCodec.at(13).encodeCommand(frames, 2, new Command.FetchRecords("r", 0, 0, 1, 0, 2, 0, ""));
        channel.writeInbound(frames);

        assertInstanceOf(Command.Connect.class,
                ((CommandFrameDecoder.Inbound) channel.readInbound()).envelope().command());
        assertEquals(2, assertInstanceOf(Command.FetchRecords.class,
                ((CommandFrameDecoder.Inbound) channel.readInbound()).envelope().command()).logFormat());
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

    // ----------------------------------------------------------------------------------------
    // What is kept, and for whom
    // ----------------------------------------------------------------------------------------

    /** A frame that is whole and says nothing any release has said. */
    private static ByteBuf nonsense(int times) {
        ByteBuf frames = Unpooled.buffer();
        for (int i = 0; i < times; i++) {
            frames.writeInt(6).writeByte(0x7E).writeByte(0).writeInt(1);
        }
        return frames;
    }

    @Test
    @DisplayName("once a frame has been refused, nothing behind it is read or kept")
    void nothingIsKeptBehindABadFrame() {
        ByteBuf first = nonsense(1_000);
        assertThrows(DecoderException.class, () -> channel.writeInbound(first));
        assertEquals(0, first.refCnt(), "the rest of the read it came in is not kept");

        ByteBuf more = nonsense(1_000);
        channel.writeInbound(more);
        assertEquals(0, more.refCnt(), "and neither is the next one, nor complained of again");
        assertNull(channel.readInbound());
    }

    @Test
    @DisplayName("a client that has not asked to log in may not promise a large frame")
    void noLargeFrameBeforeTheLogin() {
        int most = CommandFrameDecoder.MAX_FRAME_BYTES_BEFORE_LOGIN;
        channel.writeInbound(Unpooled.buffer().writeInt(most).writeByte(1));

        EmbeddedChannel another = new EmbeddedChannel(
                new CommandFrameDecoder(Protocol.MAX_FRAME_BYTES, new VersionRange(12, 13)));
        ByteBuf promise = Unpooled.buffer().writeInt(most + 1).writeByte(1);
        assertThrows(TooLongFrameException.class, () -> another.writeInbound(promise));
        assertEquals(0, promise.refCnt());
        another.finishAndReleaseAll();

        EmbeddedChannel polite = new EmbeddedChannel(
                new CommandFrameDecoder(Protocol.MAX_FRAME_BYTES, new VersionRange(12, 13)));
        ByteBuf frames = Unpooled.buffer();
        FrameCodec.at(12).encodeCommand(frames, 1, Command.Connect.anonymous(13, "client"));
        polite.writeInbound(frames.writeInt(most + 1).writeByte(1));
        polite.finishAndReleaseAll();
    }

    @Test
    @DisplayName("a connection that never asks to log in is closed, and one that has is not")
    void aSilentConnectionIsClosed() {
        channel.advanceTimeBy(InboundBacklog.LOGIN_DEADLINE_SECONDS - 1, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertTrue(channel.isOpen());
        channel.advanceTimeBy(2, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertFalse(channel.isOpen());

        EmbeddedChannel polite = new EmbeddedChannel(
                new CommandFrameDecoder(Protocol.MAX_FRAME_BYTES, new VersionRange(12, 13)));
        ByteBuf connect = Unpooled.buffer();
        FrameCodec.at(12).encodeCommand(connect, 1, Command.Connect.anonymous(13, "client"));
        polite.writeInbound(connect);
        polite.advanceTimeBy(InboundBacklog.LOGIN_DEADLINE_SECONDS + 1, TimeUnit.SECONDS);
        polite.runScheduledPendingTasks();
        assertTrue(polite.isOpen());
        polite.finishAndReleaseAll();
    }

    private List<CommandFrameDecoder.Inbound> receivedPutsOf(int bytes, int times) {
        for (int i = 0; i < times; i++) {
            receive(12, new Command.Put("Q", (byte) 4, 0L, Command.NO_TRANSACTION, Map.of(),
                    new byte[bytes]));
        }
        List<CommandFrameDecoder.Inbound> all = new ArrayList<>();
        for (CommandFrameDecoder.Inbound one; (one = channel.readInbound()) != null; ) {
            all.add(one);
        }
        return all;
    }

    private void handled(List<CommandFrameDecoder.Inbound> frames) {
        for (CommandFrameDecoder.Inbound frame : frames) {
            decoder.backlog().handled(channel, frame.bytes());
        }
        channel.runPendingTasks();
    }

    @Test
    @DisplayName("reading stops while too much is waiting to be acted on, and starts again")
    void whatIsWaitingIsBounded() {
        List<CommandFrameDecoder.Inbound> waiting = receivedPutsOf(1_000, 50);
        assertTrue(channel.config().isAutoRead(), "not yet the most there may be");
        waiting.addAll(receivedPutsOf(1_000, 20));
        assertFalse(channel.config().isAutoRead(), "and now it is");

        handled(waiting.subList(0, 30));
        assertFalse(channel.config().isAutoRead(), "not at the first sign of room");
        handled(waiting.subList(30, 70));
        assertTrue(channel.config().isAutoRead());

        decoder.backlog().loggedIn(channel);
        channel.runPendingTasks();
        receive(12, Command.Connect.anonymous(12, "client"));
        channel.readInbound();
        waiting = receivedPutsOf(1_000_000, 4);
        assertTrue(channel.config().isAutoRead(), "a client that has logged in may write ahead");
        waiting.addAll(receivedPutsOf(1_000_000, 1));
        assertFalse(channel.config().isAutoRead(), "within reason");
        handled(waiting);
        assertTrue(channel.config().isAutoRead());
    }

    @Test
    @DisplayName("frames with nothing in them are counted as well")
    void emptyFramesAreNotFree() {
        for (int i = 0; i < 2_000; i++) {
            receive(12, new Command.Ping());
        }
        assertFalse(channel.config().isAutoRead());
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
