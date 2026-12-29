package com.relaymq.protocol;

import java.util.LinkedHashMap;

import com.relaymq.api.PropertyType;
import com.relaymq.api.txn.Xid;

import com.relaymq.api.PropertyValue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    /** The newest version; VersionedFramesTest covers what the older ones do differently. */
    private static final FrameCodec CODEC = FrameCodec.at(Protocol.VERSION);

    /** Encodes a command and hands back the frame with the length prefix stripped, as Netty would. */
    private static ByteBuf encodedCommand(Command command) {
        ByteBuf buffer = Unpooled.buffer();
        CODEC.encodeCommand(buffer, CORRELATION, command);
        int declaredLength = buffer.readInt();
        assertEquals(declaredLength, buffer.readableBytes(),
                "the length prefix must match the bytes that follow it");
        return buffer;
    }

    private static ByteBuf encodedResponse(Response response) {
        ByteBuf buffer = Unpooled.buffer();
        CODEC.encodeResponse(buffer, CORRELATION, response);
        int declaredLength = buffer.readInt();
        assertEquals(declaredLength, buffer.readableBytes(),
                "the length prefix must match the bytes that follow it");
        return buffer;
    }

    /** A commit-prepared frame built by hand, so a malformed branch identifier can be sent. */
    private static ByteBuf commitPreparedFrame(int formatId, int... lengthsAndBytes) {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_COMMIT_PREPARED);
        frame.writeByte(0);
        frame.writeInt(CORRELATION);
        frame.writeInt(formatId);
        for (int value : lengthsAndBytes) {
            frame.writeInt(value);
        }
        return frame;
    }

    private static Command roundTrip(Command command) {
        FrameCodec.CommandEnvelope envelope = CODEC.decodeCommand(encodedCommand(command));
        assertEquals(CORRELATION, envelope.correlationId(), "correlation id must be echoed exactly");
        return envelope.command();
    }

    private static Response roundTrip(Response response) {
        FrameCodec.ResponseEnvelope envelope = CODEC.decodeResponse(encodedResponse(response));
        assertEquals(CORRELATION, envelope.correlationId(), "correlation id must be echoed exactly");
        return envelope.response();
    }

    @Test
    @DisplayName("every command survives a round trip")
    void roundTripsEveryCommand() {
        assertEquals(Command.Connect.anonymous(1, "reporting-service"),
                roundTrip(Command.Connect.anonymous(1, "reporting-service")));
        assertEquals(new Command.DefineQueue("ORDERS", true, 5, 100, "ORDERS.DLQ", 30_000L),
                roundTrip(new Command.DefineQueue("ORDERS", true, 5, 100, "ORDERS.DLQ", 30_000L)));
        assertEquals(Command.Get.immediate("ORDERS"), roundTrip(Command.Get.immediate("ORDERS")));
        assertEquals(new Command.Ack("ORDERS", 42L, 7L), roundTrip(new Command.Ack("ORDERS", 42L, 7L)));
        assertEquals(new Command.Nack("ORDERS", 42L), roundTrip(new Command.Nack("ORDERS", 42L)));
        assertEquals(new Command.Release("ORDERS", 42L),
                roundTrip(new Command.Release("ORDERS", 42L)));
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
        assertEquals(new Command.FetchRecords("replica-2", 4096L, 3L, 64, 5000L, 2, 9L, ""),
                roundTrip(new Command.FetchRecords("replica-2", 4096L, 3L, 64, 5000L, 2, 9L, "")));
        assertEquals(new Command.Promote(true), roundTrip(new Command.Promote(true)));
        assertEquals(new Command.ReplicationStatus(), roundTrip(new Command.ReplicationStatus()));
        assertEquals(new Command.RequestVote("broker-b", 7L, 4096L, 6L, false),
                roundTrip(new Command.RequestVote("broker-b", 7L, 4096L, 6L, false)));
        assertEquals(new Command.RequestVote("broker-c", 1L, 0L, 0L, true),
                roundTrip(new Command.RequestVote("broker-c", 1L, 0L, 0L, true)));
    }

    @Test
    @DisplayName("a put survives with its priority, properties and body")
    void roundTripsPut() {
        Command.Put original = new Command.Put("ORDERS", (byte) 9, 60_000L, 3L,
                Map.of("correlationId", PropertyValue.of("abc-123")), "order-4711".getBytes(StandardCharsets.UTF_8));

        Command.Put decoded = (Command.Put) roundTrip(original);

        assertEquals("ORDERS", decoded.queue());
        assertEquals((byte) 9, decoded.priority());
        assertEquals(60_000L, decoded.timeToLiveMillis());
        assertEquals(3L, decoded.txnId());
        assertEquals(Map.of("correlationId", PropertyValue.of("abc-123")), decoded.properties());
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
        assertEquals(new Response.Promoted(7L, 1234L), roundTrip(new Response.Promoted(7L, 1234L)));
    }

    @Test
    @DisplayName("replicated records survive a round trip exactly as bytes")
    void roundTripsRecords() {
        // Bytes, not objects: a replica's log has to be its leader's log, so what the codec must
        // preserve is the encoding and not merely the meaning.
        Response.Records original = new Response.Records(3L, 100L, 103L, List.of(
                new byte[]{1, 2, 3},
                "a record with text in it".getBytes(StandardCharsets.UTF_8),
                new byte[0]));

        Response.Records decoded = (Response.Records) roundTrip(original);

        assertEquals(3, decoded.records().size());
        assertArrayEquals(new byte[]{1, 2, 3}, decoded.records().get(0));
        assertArrayEquals("a record with text in it".getBytes(StandardCharsets.UTF_8),
                decoded.records().get(1));
        assertEquals(0, decoded.records().get(2).length);
        assertEquals(original, decoded);
    }

    @Test
    @DisplayName("an empty fetch answer still says where the leader's log ends")
    void roundTripsAnEmptyRecordsAnswer() {
        Response.Records caughtUp = new Response.Records(3L, 100L, 100L, List.of());

        Response.Records decoded = (Response.Records) roundTrip(caughtUp);

        assertTrue(decoded.records().isEmpty());
        assertEquals(100L, decoded.leaderNextSequence());
        assertTrue(decoded.replicaIsAhead(101L), "a replica past the leader's end has diverged");
        assertFalse(decoded.replicaIsAhead(100L), "a caught-up replica has not");
    }

    @Test
    @DisplayName("a replication answer never prints a message body")
    void recordsDoNotPrintTheirPayloads() {
        Response.Records records = new Response.Records(1L, 0L, 1L,
                List.of("TOP SECRET PAYLOAD".getBytes(StandardCharsets.UTF_8)));

        // Replicated records are message bodies. Logging one of these responses must not put a
        // customer's payload into a log file.
        assertFalse(records.toString().contains("TOP SECRET"), records.toString());
        assertTrue(records.toString().contains("records=1"), records.toString());
    }

    @Test
    @DisplayName("replication status survives a round trip with its replicas")
    void roundTripsReplicationStatus() {
        Response.Replication original = new Response.Replication(
                "leader", 4L, "broker-a", 9001L, true, 1, "leader", "broker-a", 3, 4L, List.of(
                        new Response.ReplicaPosition("broker-b", 9001L, 12L, true),
                        new Response.ReplicaPosition("broker-c", 8500L, 4000L, false)));

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("a fetch asking for absurdly many records is clamped, not obeyed")
    void fetchCountsAreClamped() {
        Command.FetchRecords greedy =
                new Command.FetchRecords("replica", 0L, 0L, Integer.MAX_VALUE, 0L, 1, 0L, "");

        Command.FetchRecords decoded = (Command.FetchRecords) roundTrip(greedy);

        assertEquals(Protocol.MAX_FETCH_RECORDS, decoded.maxRecords(),
                "how much the leader reads for a replica is the leader's decision");
    }

    @Test
    @DisplayName("a fetch claiming more records than it carries is refused")
    void refusesALyingRecordCount() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeInt(0);
        frame.writeByte(Response.CODE_RECORDS);
        frame.writeByte(0);
        frame.writeInt(CORRELATION);
        frame.writeLong(1L);
        frame.writeLong(0L);
        frame.writeLong(10L);
        frame.writeInt(Integer.MAX_VALUE);
        frame.setInt(0, frame.readableBytes() - 4);
        frame.readInt();

        assertThrows(ProtocolException.class, () -> CODEC.decodeResponse(frame));
    }

    @Test
    @DisplayName("broker information survives with every counter in the right place")
    void roundTripsBrokerInfo() {
        // Every number distinct, so a field read out of order shows up as a mismatch rather than
        // passing by coincidence.
        Response.BrokerInfo original = new Response.BrokerInfo(
                "0.1.0-SNAPSHOT", 4, 123_456L, 7, 1_001L, 1_002L, 11, 13, 17,
                1_003L, 1_004L, 1_005L, 19, 1_006L, 1_007L, 1_008L, 1_009L, true, false, 12, 2);

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("a truncated broker info frame is refused, not read past its end")
    void refusesTruncatedBrokerInfo() {
        ByteBuf full = encodedResponse(new Response.BrokerInfo(
                "0.1.0", 4, 1L, 1, 1L, 1L, 1, 1, 1, 1L, 1L, 1L, 1, 1L, 1L, 1L, 1L, false, false, 12, 2));
        ByteBuf cut = full.copy(0, full.readableBytes() - 6);

        assertThrows(ProtocolException.class, () -> CODEC.decodeResponse(cut));
    }

    @Test
    @DisplayName("a delivered message survives with every field a consumer needs")
    void roundTripsDelivery() {
        // Both counts, and different from each other: a delivery carries how many consumers failed
        // at this message and how many simply vanished holding it, and a codec that confused the two
        // would answer a consumer's 'have I seen this before' with the wrong number.
        Response.Delivered original = new Response.Delivered(42L, "ORDERS", (byte) 7,
                1_700_000_000_000L, 1_700_000_060_000L, 2, 9,
                Map.of("RELAYMQ_SourceQueue", PropertyValue.of("UPSTREAM")), "body".getBytes(StandardCharsets.UTF_8));

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("statistics for several queues survive a round trip")
    void roundTripsStats() {
        Response.Stats original = new Response.Stats(List.of(
                new Response.QueueDepth("ORDERS", true, 3, 4, 1, 2, 10L, 7L),
                new Response.QueueDepth("SCRATCH", false, 0, 0, 0, 0, 0L, 0L)));

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("the four queue counters are not interchangeable")
    void theQueueCountersKeepTheirPlaces() {
        // Written out one at a time, because four consecutive ints are exactly the shape of bug a
        // round trip cannot see: swap any two of them in both the writer and the reader and the test
        // above still passes.
        Response.QueueDepth read = ((Response.Stats) roundTrip(new Response.Stats(List.of(
                new Response.QueueDepth("ORDERS", true, 1, 2, 3, 4, 5L, 6L))))).queues().get(0);

        assertEquals(1, read.depth());
        assertEquals(2, read.inFlight());
        assertEquals(3, read.held());
        assertEquals(4, read.inDoubt());
        assertEquals(5L, read.totalEnqueued());
        assertEquals(6L, read.totalAcknowledged());
    }

    @Test
    @DisplayName("a branch identifier survives the wire as the bytes it was given")
    void roundTripsABranchIdentifier() {
        Xid branch = new Xid(131077, "global-1".getBytes(StandardCharsets.UTF_8),
                "branch-a".getBytes(StandardCharsets.UTF_8));

        assertEquals(new Command.PrepareTransaction(7L, branch),
                roundTrip(new Command.PrepareTransaction(7L, branch)));
        assertEquals(new Command.CommitPrepared(branch), roundTrip(new Command.CommitPrepared(branch)));
        assertEquals(new Command.RollbackPrepared(branch),
                roundTrip(new Command.RollbackPrepared(branch)));
        assertEquals(new Command.PreparedTransactions(),
                roundTrip(new Command.PreparedTransactions()));

        Command.PrepareTransaction read =
                (Command.PrepareTransaction) roundTrip(new Command.PrepareTransaction(7L, branch));
        assertEquals(7L, read.txnId());
        assertEquals(131077, read.xid().formatId());
        assertArrayEquals("global-1".getBytes(StandardCharsets.UTF_8),
                read.xid().globalTransactionId());
        assertArrayEquals("branch-a".getBytes(StandardCharsets.UTF_8), read.xid().branchQualifier());
    }

    @Test
    @DisplayName("the branch identifiers XA allows at their extremes survive the wire")
    void roundTripsTheAwkwardBranchIdentifiers() {
        byte[] longest = new byte[Xid.MAX_ID_LENGTH];
        for (int i = 0; i < longest.length; i++) {
            longest[i] = (byte) i;
        }
        assertEquals(new Command.CommitPrepared(new Xid(Integer.MIN_VALUE, longest, longest)),
                roundTrip(new Command.CommitPrepared(new Xid(Integer.MIN_VALUE, longest, longest))));

        // No branch qualifier at all, which is ordinary and must not come back as a missing field.
        Xid unqualified = new Xid(0, "g".getBytes(StandardCharsets.UTF_8), new byte[0]);
        Command.CommitPrepared read =
                (Command.CommitPrepared) roundTrip(new Command.CommitPrepared(unqualified));
        assertEquals(unqualified, read.xid());
        assertEquals(0, read.xid().branchQualifier().length);
    }

    @Test
    @DisplayName("the list of branches in doubt survives a round trip, empty or not")
    void roundTripsThePreparedTransactions() {
        Xid one = new Xid(1, "g".getBytes(StandardCharsets.UTF_8),
                "one".getBytes(StandardCharsets.UTF_8));
        Xid two = new Xid(1, "g".getBytes(StandardCharsets.UTF_8),
                "two".getBytes(StandardCharsets.UTF_8));

        assertEquals(new Response.PreparedTransactions(List.of(one, two)),
                roundTrip(new Response.PreparedTransactions(List.of(one, two))));
        assertEquals(List.of(one, two),
                ((Response.PreparedTransactions)
                        roundTrip(new Response.PreparedTransactions(List.of(one, two)))).branches(),
                "a transaction manager reads this list in order");
        assertEquals(new Response.PreparedTransactions(List.of()),
                roundTrip(new Response.PreparedTransactions(List.of())),
                "nothing in doubt is the ordinary answer, not an error");
    }

    @Test
    @DisplayName("a branch identifier the frame cannot hold is refused, not allocated for")
    void refusesAnImpossibleBranchIdentifier() {
        // A global identifier whose declared length is longer than anything that could follow it.
        assertThrows(ProtocolException.class,
                () -> CODEC.decodeCommand(commitPreparedFrame(1, Integer.MAX_VALUE)));
    }

    @Test
    @DisplayName("a branch identifier with no global id is refused by the codec, not built")
    void refusesAnEmptyGlobalIdentifierOffTheWire() {
        ProtocolException refused = assertThrows(ProtocolException.class,
                () -> CODEC.decodeCommand(commitPreparedFrame(1, 0, 0)));
        assertTrue(refused.getMessage().contains("global transaction id"), refused.getMessage());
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
                Map.of("note", PropertyValue.of("\u00fcber")), new byte[]{1}));

        assertEquals("\u0915\u094d\u092f\u0942", decoded.queue());
        assertEquals(PropertyValue.of("\u00fcber"), decoded.properties().get("note"));
    }

    @Test
    @DisplayName("every property type survives the wire, as the type it went in as")
    void everyPropertyTypeRoundTrips() {
        Map<String, PropertyValue> props = new LinkedHashMap<>();
        props.put("boolean", PropertyValue.of(false));
        props.put("byte", PropertyValue.of((byte) -7));
        props.put("short", PropertyValue.of((short) -300));
        props.put("int", PropertyValue.of(70_000));
        props.put("long", PropertyValue.of(-5_000_000_000L));
        props.put("float", PropertyValue.of(1.5f));
        props.put("double", PropertyValue.of(2.25d));
        props.put("string", PropertyValue.of("ACME"));

        Command.Put decoded = (Command.Put) roundTrip(
                new Command.Put("Q", (byte) 4, 0L, 0L, props, new byte[]{1}));

        assertEquals(props, decoded.properties());
        assertEquals(PropertyType.values().length, decoded.properties().size(),
                "one of each type, so a type added later without a codec case fails here");
    }

    @Test
    @DisplayName("a delivery carries its property types back to the consumer")
    void deliveredPropertiesKeepTheirTypes() {
        Map<String, PropertyValue> props = new LinkedHashMap<>();
        props.put("retries", PropertyValue.of(3));
        props.put("total", PropertyValue.of(2.25d));
        props.put("urgent", PropertyValue.of(true));

        Response.Delivered decoded = (Response.Delivered) roundTrip(new Response.Delivered(
                1L, "Q", (byte) 4, 1L, 0L, 0, 0, props, new byte[]{1}));

        assertEquals(props, decoded.properties());
    }

    @Test
    @DisplayName("a property type code the protocol does not know is a protocol error")
    void unknownPropertyTypeCodeIsRefused() {
        ByteBuf properties = Unpooled.buffer();
        properties.writeInt(1);                      // one property
        WireFormat.writeString(properties, "k");
        properties.writeByte(99);                    // a type code that does not exist
        properties.writeByte(0);                     // whatever its value might have been

        // Answered as a protocol error, which the broker turns into an error response to this client,
        // rather than escaping as an unchecked exception and taking the connection down.
        ProtocolException refused = assertThrows(ProtocolException.class,
                () -> WireFormat.readProperties(properties, "put.properties"));
        assertTrue(refused.getMessage().contains("99"),
                "the refusal should name the code it could not read: " + refused.getMessage());
    }

    @Test
    @DisplayName("a property that ends before its value is refused rather than read past")
    void truncatedPropertyValueIsRefused() {
        ByteBuf properties = Unpooled.buffer();
        properties.writeInt(1);
        WireFormat.writeString(properties, "n");
        properties.writeByte(PropertyType.LONG.code());
        properties.writeInt(7);                      // four bytes where a long needs eight

        assertThrows(ProtocolException.class,
                () -> WireFormat.readProperties(properties, "put.properties"));
    }

    @Test
    @DisplayName("a get carries its selector")
    void roundTripsGetSelector() {
        Command.Get decoded = (Command.Get) roundTrip(
                new Command.Get("ORDERS", 5_000L, "region = 'EU' AND retries > 2"));

        assertEquals("ORDERS", decoded.queue());
        assertEquals(5_000L, decoded.waitMillis());
        assertEquals("region = 'EU' AND retries > 2", decoded.selector());
        assertTrue(decoded.hasSelector());
    }

    @Test
    @DisplayName("a get with no selector says so rather than carrying a null")
    void getWithoutASelector() {
        Command.Get decoded = (Command.Get) roundTrip(Command.Get.immediate("ORDERS"));

        assertEquals(Command.Get.ANY, decoded.selector());
        assertFalse(decoded.hasSelector());
        assertEquals(decoded, roundTrip(new Command.Get("ORDERS", 0L, null)),
                "a client that sends a null and one that sends an empty string mean the same thing");
    }

    @Test
    @DisplayName("a get frame from a client older than selectors reads as no selector")
    void getFrameWithoutTheSelectorField() {
        // The field was added to a format already in use. A frame that ends before it is not
        // malformed; it is a client that has nothing to say about selectors, which is the same thing
        // as having no selector.
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_GET).writeByte(0).writeInt(CORRELATION);
        WireFormat.writeString(frame, "ORDERS");
        frame.writeLong(5_000L);

        Command.Get decoded = (Command.Get) CODEC.decodeCommand(frame).command();

        assertEquals("ORDERS", decoded.queue());
        assertEquals(5_000L, decoded.waitMillis());
        assertFalse(decoded.hasSelector());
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
                () -> CODEC.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("unknown command code"), failure.getMessage());
    }

    @Test
    @DisplayName("reserved flag bits must be zero, so they stay available to mean something later")
    void refusesNonZeroFlags() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_PING).writeByte(0x01).writeInt(CORRELATION);

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> CODEC.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("flags must be zero"), failure.getMessage());
    }

    @Test
    @DisplayName("a frame that ends before its header is refused")
    void refusesTruncatedHeader() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_PING).writeByte(0);

        assertThrows(ProtocolException.class, () -> CODEC.decodeCommand(frame));
    }

    @Test
    @DisplayName("a string claiming more bytes than the frame holds is refused, not allocated for")
    void refusesOversizedStringLength() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_GET).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(Integer.MAX_VALUE); // queue name length
        frame.writeBytes("ORDERS".getBytes(StandardCharsets.UTF_8));

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> CODEC.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("declares"), failure.getMessage());
    }

    @Test
    @DisplayName("a negative string length is refused")
    void refusesNegativeStringLength() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Command.CODE_GET).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(-1);

        ProtocolException failure = assertThrows(ProtocolException.class,
                () -> CODEC.decodeCommand(frame));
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
                () -> CODEC.decodeCommand(frame));
        assertTrue(failure.getMessage().contains("entries"), failure.getMessage());
    }

    @Test
    @DisplayName("a response code is not accepted where a command belongs")
    void refusesResponseCodeAsCommand() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Response.CODE_OK).writeByte(0).writeInt(CORRELATION);

        assertThrows(ProtocolException.class, () -> CODEC.decodeCommand(frame));
    }

    @Test
    @DisplayName("an unknown error code from a newer server does not break the stream")
    void toleratesUnknownErrorCode() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Response.CODE_ERROR).writeByte(0).writeInt(CORRELATION);
        frame.writeInt(9999);
        frame.writeInt(4).writeBytes("oops".getBytes(StandardCharsets.UTF_8));

        Response.Error decoded = (Response.Error) CODEC.decodeResponse(frame).response();

        assertEquals(ErrorCode.INTERNAL_ERROR, decoded.errorCode());
        assertEquals("oops", decoded.message());
    }

    // ----------------------------------------------------------------------------------------
    // Changing the cluster's membership
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a membership change round-trips in both directions")
    void aMembershipChangeRoundTrips() {
        Command.ChangeMembership add = Command.ChangeMembership.add("broker-4", "10.0.0.4", 7999);
        assertEquals(add, roundTrip(add));
        Command.ChangeMembership remove = Command.ChangeMembership.remove("broker-4");
        assertEquals(remove, roundTrip(remove));

        Response.Membership settled = new Response.Membership(true, "the cluster is now three",
                List.of("broker-1@h:1", "broker-2@h:2", "broker-3@h:3"), List.of());
        assertEquals(settled, roundTrip(settled));
        Response.Membership joint = new Response.Membership(false, "half way",
                List.of("broker-1@h:1", "broker-2@h:2"), List.of("broker-1@h:1", "broker-3@h:3"));
        assertEquals(joint, roundTrip(joint));
        assertTrue(((Response.Membership) roundTrip(joint)).isJoint(),
                "a joint answer read back as settled would tell an operator the change had finished");
    }

    @Test
    @DisplayName("adding a broker with no address is refused on the wire")
    void addingABrokerWithNoAddressIsRefused() {
        // The decoder checks this rather than trusting the sender, because the address is what every
        // other broker will use to reach the new member: one that arrived blank would be written
        // into the log and shipped to brokers that then could not connect to anybody.
        ByteBuf frame = encodedCommand(new Command.ChangeMembership(true, "broker-4", "", 0));
        ProtocolException e = assertThrows(ProtocolException.class,
                () -> CODEC.decodeCommand(frame));
        assertTrue(e.getMessage().contains("host and port"), e.getMessage());
    }

    @Test
    @DisplayName("removing a broker needs no address")
    void removingABrokerNeedsNoAddress() {
        // The other half of the same check. A removal names a broker that is already in the log with
        // an address of its own, and asking the operator to repeat it would be asking them to get it
        // right twice -- with the second copy ignored.
        assertEquals(Command.ChangeMembership.remove("broker-4"),
                roundTrip(Command.ChangeMembership.remove("broker-4")));
    }

    @Test
    @DisplayName("a membership claiming a huge number of brokers is refused before it is allocated")
    void anImplausibleMemberCountIsRefused() {
        ByteBuf frame = encodedResponse(
                new Response.Membership(true, "ok", List.of("broker-1@h:1"), List.of()));
        // The member count is the four bytes after the correlation id, the response code, the
        // succeeded flag and the detail string. Claim a list nobody could have sent: a decoder that
        // trusted it would size a collection from a number off a socket.
        int at = frame.readerIndex() + Integer.BYTES + 1 + 1 + Integer.BYTES + "ok".length();
        frame.setInt(at, Integer.MAX_VALUE);
        ProtocolException e = assertThrows(ProtocolException.class,
                () -> CODEC.decodeResponse(frame));
        assertTrue(e.getMessage().contains("implausible count"), e.getMessage());
    }

    @Test
    @DisplayName("a reseed instruction survives the wire, every field of it")
    void roundTripsAReseed() {
        // Every one of the four numbers changes what the replica does with its log, so each is given
        // a distinct value: a codec that read them in the wrong order would still pass a test that
        // used the same number twice, and the replica would wipe itself to the wrong base.
        Response.Reseed instruction = new Response.Reseed(7L, 4_000L, 3L, 9_500L);
        assertEquals(instruction, roundTrip(instruction));
    }

    @Test
    @DisplayName("a truncated reseed frame is refused rather than read as zeros")
    void refusesATruncatedReseed() {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeByte(Response.CODE_RESEED);
        buffer.writeLong(7L);
        buffer.writeLong(4_000L);
        // The last two longs never arrive. Read as zeros, the base epoch would be zero -- which
        // reseedFrom refuses -- but a replica should not be relying on that to catch a short frame.
        assertThrows(ProtocolException.class, () -> CODEC.decodeResponse(buffer));
    }
    @Test
    @DisplayName("a publication survives the wire with its properties and body")
    void publishRoundTrips() {
        Map<String, PropertyValue> properties = new LinkedHashMap<>();
        properties.put("region", PropertyValue.of("EU"));
        properties.put("lines", PropertyValue.of(3));
        Command.Publish original = new Command.Publish("orders/eu/new", (byte) 7, 60_000L,
                11L, properties, "payload".getBytes(StandardCharsets.UTF_8));

        Command.Publish decoded = (Command.Publish) roundTrip(original);

        assertEquals(original, decoded);
        assertEquals("orders/eu/new", decoded.topic());
        assertEquals((byte) 7, decoded.priority());
        assertEquals(11L, decoded.txnId());
        assertEquals(PropertyValue.of(3), decoded.properties().get("lines"),
                "a property's type crosses a publish frame as it crosses a put frame");
        assertArrayEquals("payload".getBytes(StandardCharsets.UTF_8), decoded.body());
    }

    @Test
    @DisplayName("a subscribe survives the wire, selector and durability and all")
    void subscribeRoundTrips() {
        Command.Subscribe durable = new Command.Subscribe("billing", "orders/#",
                "region = 'EU'", true);
        assertEquals(durable, roundTrip(durable));

        Command.Subscribe plain = new Command.Subscribe("audit", "orders/+/new", false);
        Command.Subscribe decoded = (Command.Subscribe) roundTrip(plain);
        assertEquals(plain, decoded);
        assertFalse(decoded.durable());
        assertFalse(decoded.hasSelector(), "no selector must not become an empty one that filters");
    }

    @Test
    @DisplayName("an unsubscribe survives the wire")
    void unsubscribeRoundTrips() {
        assertEquals(new Command.Unsubscribe("billing"),
                roundTrip(new Command.Unsubscribe("billing")));
    }

    @Test
    @DisplayName("the publication answer carries the number of subscribers it reached")
    void publishedRoundTrips() {
        assertEquals(new Response.Published(3), roundTrip(new Response.Published(3)));
        // Zero is a real answer, not a missing one: a publication nobody is subscribed to is
        // discarded, and the count is how a publisher finds out.
        assertEquals(new Response.Published(0), roundTrip(new Response.Published(0)));
    }

    @Test
    @DisplayName("the subscribe answer names the queue to get from")
    void subscribedRoundTrips() {
        Response.Subscribed decoded = (Response.Subscribed) roundTrip(
                new Response.Subscribed("billing", "RelayMQ.SUB.billing"));

        assertEquals("billing", decoded.subscription());
        assertEquals("RelayMQ.SUB.billing", decoded.queue(),
                "this is what the client gets from, so it has to survive exactly");
    }

    @Test
    @DisplayName("a negative delivered count is refused rather than believed")
    void negativePublishedCountIsRefused() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Response.CODE_PUBLISHED);
        frame.writeByte(0);
        frame.writeInt(CORRELATION);
        frame.writeInt(-1);

        ProtocolException e = assertThrows(ProtocolException.class,
                () -> CODEC.decodeResponse(frame));
        assertTrue(e.getMessage().contains("negative"), e.getMessage());
    }

    @Test
    @DisplayName("a subscription listing round-trips, selector and all")
    void subscriptionsRoundTrip() {
        Response.Subscriptions original = new Response.Subscriptions(List.of(
                new Response.SubscriptionInfo("durable|billing-app|billing", "orders/#",
                        "region = 'EU'", true, "RelayMQ.SUB.durable|billing-app|billing", 7, 2),
                new Response.SubscriptionInfo("transient|x", "orders/eu/+", "", false,
                        "RelayMQ.SUB.transient|x", 0, 0)));

        assertEquals(original, roundTrip(original));
    }

    @Test
    @DisplayName("an empty subscription listing is a listing, not an absence")
    void anEmptySubscriptionListingRoundTrips() {
        assertEquals(new Response.Subscriptions(List.of()),
                roundTrip(new Response.Subscriptions(List.of())));
    }

    @Test
    @DisplayName("the command that asks for the listing carries nothing and round-trips")
    void theSubscriptionStatsCommandRoundTrips() {
        assertEquals(new Command.SubscriptionStats(),
                roundTrip(new Command.SubscriptionStats()));
    }

    @Test
    @DisplayName("a negative subscription count is a protocol error, not an allocation")
    void aNegativeSubscriptionCountIsRefused() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeByte(Response.CODE_SUBSCRIPTIONS);
        frame.writeByte(0);
        frame.writeInt(CORRELATION);
        frame.writeInt(-1);

        ProtocolException e = assertThrows(ProtocolException.class,
                () -> CODEC.decodeResponse(frame));
        assertTrue(e.getMessage().contains("negative"), e.getMessage());
    }

}
