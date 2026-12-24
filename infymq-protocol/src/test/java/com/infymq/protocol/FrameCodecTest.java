package com.infymq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Round-trips every frame, and checks the codec's behaviour on frames a hostile client might send.
 *
 * <p>The decoder is the only part of the server that parses bytes it did not write, so the
 * malformed-input tests matter at least as much as the round-trip ones.
 */
class FrameCodecTest {

    private static final int CORRELATION = 4711;

    /** Encodes a command and hands back the frame with the length prefix stripped, as Netty would. */
    private static ByteBuf encodedCommand(Command command) {
        ByteBuf buffer = Unpooled.buffer();
        FrameCodec.encodeCommand(buffer, CORRELATION, command);
        int declaredLength = buffer.readInt();
        assertEquals(declaredLength, buffer.readableBytes(),
                "the length prefix must match the bytes that follow it");
        return buffer;
    }

    private static ByteBuf encodedResponse(Response response) {
        ByteBuf buffer = Unpooled.buffer();
        FrameCodec.encodeResponse(buffer, CORRELATION, response);
        int declaredLength = buffer.readInt();
        assertEquals(declaredLength, buffer.readableBytes(),
                "the length prefix must match the bytes that follow it");
        return buffer;
    }

    private static Command roundTrip(Command command) {
        FrameCodec.CommandEnvelope envelope = FrameCodec.decodeCommand(encodedCommand(command));
        assertEquals(CORRELATION, envelope.correlationId(), "correlation id must be echoed exactly");
        return envelope.command();
    }

    private static Response roundTrip(Response response) {
        FrameCodec.ResponseEnvelope envelope = FrameCodec.decodeResponse(encodedResponse(response));
        assertEquals(CORRELATION, envelope.correlationId(), "correlation id must be echoed exactly");
        return envelope.response();
    }

    @Test
    @DisplayName("every command survives a round trip")
    void roundTripsEveryCommand() {
        assertEquals(Command.Connect.anonymous(1, "reporting-service"),
                roundTrip(Command.Connect.anonymous(1, "reporting-service")));
        assertEquals(new Command.DefineQueue("ORDERS", true, 5, "ORDERS.DLQ", 30_000L),
                roundTrip(new Command.DefineQueue("ORDERS", true, 5, "ORDERS.DLQ", 30_000L)));
        assertEquals(Command.Get.immediate("ORDERS"), roundTrip(Command.Get.immediate("ORDERS")));
        assertEquals(new Command.Ack("ORDERS", 42L, 7L), roundTrip(new Command.Ack("ORDERS", 42L, 7L)));
        assertEquals(new Command.Nack("ORDERS", 42L), roundTrip(new Command.Nack("ORDERS", 42L)));
        assertEquals(new Command.BeginTransaction(), roundTrip(new Command.BeginTransaction()));
        assertEquals(new Command.CommitTransaction(7L), roundTrip(new Command.CommitTransaction(7L)));
        assertEquals(new Command.RollbackTransaction(7L), roundTrip(new Command.RollbackTransaction(7L)));
        assertEquals(new Command.QueueStats("ORDERS"), roundTrip(new Command.QueueStats("ORDERS")));
        assertEquals(new Command.Ping(), roundTrip(new Command.Ping()));
        assertEquals(new Command.PurgeQueue("ORDERS"), roundTrip(new Command.PurgeQueue("ORDERS")));
        assertEquals(new Command.DeleteQueue("ORDERS"), roundTrip(new Command.DeleteQueue("ORDERS")));
        assertEquals(new Command.BrokerInfo(), roundTrip(new Command.BrokerInfo()));
        assertEquals(new Command.PruneLog(), roundTrip(new Command.PruneLog()));
        assertEquals(new Command.ReloadSecurity(), roundTrip(new Command.ReloadSecurity()));
    }

    @Test
    @DisplayName("a put survives with its priority, properties and body")
    void roundTripsPut() {
        Command.Put original = new Command.Put("ORDERS", (byte) 9, 60_000L, 3L,
                Map.of("correlationId", "abc-123"), "order-4711".getBytes(StandardCharsets.UTF_8));

        Command.Put decoded = (Command.Put) roundTrip(original);

        assertEquals("ORDERS", decoded.queue());
        assertEquals((byte) 9, decoded.priority());
        assertEquals(60_000L, decoded.timeToLiveMillis());
        assertEquals(3L, decoded.txnId());
        assertEquals(Map.of("correlationId", "abc-123"), decoded.properties());
        assertArrayEquals("order-4711".getBytes(StandardCharsets.UTF_8), decoded.body());
    }

    @Test
    @DisplayName("every response survives a round trip")
    void roundTripsEveryResponse() {
        assertEquals(new Response.Connected(1, "session-1"), roundTrip(new Response.Connected(1, "session-1")));
        assertEquals(new Response.Ok(), roundTrip(new Response.Ok()));
        assertEquals(new Response.PutAccepted(42L), roundTrip(new Response.PutAccepted(42L)));
        assertEquals(new Response.NoMessage(), roundTrip(new Response.NoMessage()));
        assertEquals(new Response.TransactionBegun(7L), roundTrip(new Response.TransactionBegun(7L)));
        assertEquals(new Response.Pong(), roundTrip(new Response.Pong()));
        assertEquals(new Response.Error(ErrorCode.UNKNOWN_QUEUE, "no such queue: X"),
                roundTrip(new Response.Error(ErrorCode.UNKNOWN_QUEUE, "no such queue: X")));
        assertEquals(new Response.Purged(1234L), roundTrip(new Response.Purged(1234L)));
        assertEquals(new Response.Pruned(900L, 3, 4096L, 2, 8192L),
                roundTrip(new Response.Pruned(900L, 3, 4096L, 2, 8192L)));
    }

    @Test
    @DisplayName("broker information survives with every counter in the right place")
    void roundTripsBrokerInfo() {
        // Every number distinct, so a field read out of order shows up as a mismatch rather than
        // passing by coincidence.
        Response.BrokerInfo original = new Response.BrokerInfo(
                "0.1.0-SNAPSHOT", 4, 123_456L, 7, 1_001L, 1_002L, 11, 13, 17,
                1_003L, 1_004L, 1_005L, true, false);

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("a truncated broker info frame is refused, not read past its end")
    void refusesTruncatedBrokerInfo() {
        ByteBuf full = encodedResponse(new Response.BrokerInfo(
                "0.1.0", 4, 1L, 1, 1L, 1L, 1, 1, 1, 1L, 1L, 1L, false, false));
        ByteBuf cut = full.copy(0, full.readableBytes() - 6);

        assertThrows(ProtocolException.class, () -> FrameCodec.decodeResponse(cut));
    }

    @Test
    @DisplayName("a delivered message survives with every field a consumer needs")
    void roundTripsDelivery() {
        Response.Delivered original = new Response.Delivered(42L, "ORDERS", (byte) 7,
                1_700_000_000_000L, 1_700_000_060_000L, 2,
                Map.of("INFYMQ_SourceQueue", "UPSTREAM"), "body".getBytes(StandardCharsets.UTF_8));

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("statistics for several queues survive a round trip")
    void roundTripsStats() {
        Response.Stats original = new Response.Stats(List.of(
                new Response.QueueDepth("ORDERS", true, 3, 1, 10L, 7L),
                new Response.QueueDepth("SCRATCH", false, 0, 0, 0L, 0L)));

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("an empty body and no properties are not confused with absent fields")
    void roundTripsEmptyPayloads() {
        Command.Put decoded = (Command.Put) roundTrip(new Command.Put(
                "Q", (byte) 0, 0L, 0L, Map.of(), new byte[0]));

        assertEquals(0, decoded.body().length);
        assertEquals(Map.of(), decoded.properties());
    }

    @Test
    @DisplayName("non-ASCII queue names and properties survive a round trip")
    void roundTripsNonAsciiText() {
        Command.Put decoded = (Command.Put) roundTrip(new Command.Put(
                "\u0915\u094d\u092f\u0942", (byte) 4, 0L, 0L,
                Map.of("note", "\u00fcber"), new byte[]{1}));

        assertEquals("\u0915\u094d\u092f\u0942", decoded.queue());
        assertEquals("\u00fcber", decoded.properties().get("note"));
    }

    // ----------------------------------------------------------------------------------------
    // Frames a hostile or broken client might send
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("an unknown command code is refused rather than guessed at")
    void refusesUnknownCommandCode() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(0x7E).writeByte(0).writeInt(CORRELATION);

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> FrameCodec.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("unknown command code"), failure.getMessage());
    }

    @Test
    @DisplayName("reserved flag bits must be zero, so they stay available to mean something later")
    void refusesNonZeroFlags() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_PING).writeByte(0x01).writeInt(CORRELATION);

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> FrameCodec.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("flags must be zero"), failure.getMessage());
    }

    @Test
    @DisplayName("a frame that ends before its header is refused")
    void refusesTruncatedHeader() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_PING).writeByte(0);

        assertThrows(ProtocolException.class, () -> FrameCodec.decodeCommand(frame));
    }

    @Test
    @DisplayName("a string claiming more bytes than the frame holds is refused, not allocated for")
    void refusesOversizedStringLength() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_GET).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(Integer.MAX_VALUE); // queue name length
        frame.writeBytes("ORDERS".getBytes(StandardCharsets.UTF_8));

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> FrameCodec.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("declares"), failure.getMessage());
    }

    @Test
    @DisplayName("a negative string length is refused")
    void refusesNegativeStringLength() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_GET).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(-1);

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> FrameCodec.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("negative length"), failure.getMessage());
    }

    @Test
    @DisplayName("a property map claiming more entries than could fit is refused before allocating")
    void refusesImplausibleMapEntryCount() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_PUT).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(1).writeBytes("Q".getBytes(StandardCharsets.UTF_8)); // queue
        frame.writeByte(4);          // priority
        frame.writeLong(0L);         // ttl
        frame.writeLong(0L);         // txnId
        frame.writeInt(Integer.MAX_VALUE); // property count

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> FrameCodec.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("entries"), failure.getMessage());
    }

    @Test
    @DisplayName("a response code is not accepted where a command belongs")
    void refusesResponseCodeAsCommand() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Response.CODE_OK).writeByte(0).writeInt(CORRELATION);

        assertThrows(ProtocolException.class, () -> FrameCodec.decodeCommand(frame));
    }

    @Test
    @DisplayName("an unknown error code from a newer server does not break the stream")
    void toleratesUnknownErrorCode() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Response.CODE_ERROR).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(9999);
        frame.writeInt(4).writeBytes("oops".getBytes(StandardCharsets.UTF_8));

        Response.Error decoded = (Response.Error) FrameCodec.decodeResponse(frame).response();

        assertEquals(ErrorCode.INTERNAL_ERROR, decoded.errorCode());
        assertEquals("oops", decoded.message());
    }
}
