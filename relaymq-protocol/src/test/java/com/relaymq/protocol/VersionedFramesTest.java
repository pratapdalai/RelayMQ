package com.relaymq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the versions this build speaks do differently, and what they do alike.
 *
 * <p>Versions 12 and 13 are held to the bytes a release wrote by {@link ReleasedFramesTest}. Version 14
 * has no such bytes until a release has spoken it, so its shapes are written out here by hand.
 */
class VersionedFramesTest {

    private static String hex(byte[] frame) {
        return HexFormat.of().formatHex(frame);
    }

    private static Command decoded(byte[] frame, int version) {
        return FrameCodec.at(version).decodeCommand(body(frame)).command();
    }

    private static Response decodedAnswer(byte[] frame, int version) {
        return FrameCodec.at(version).decodeResponse(body(frame)).response();
    }

    private static ByteBuf body(byte[] frame) {
        return Unpooled.wrappedBuffer(frame).skipBytes(Protocol.LENGTH_FIELD_BYTES);
    }

    private static byte[] followedBy(byte[] frame, int... extra) {
        byte[] longer = java.util.Arrays.copyOf(frame, frame.length + extra.length);
        for (int i = 0; i < extra.length; i++) {
            longer[frame.length + i] = (byte) extra[i];
        }
        return longer;
    }

    @Test
    @DisplayName("every frame of every version is read back as the frame that was written")
    void everyFrameRoundTrips() {
        for (int version = Protocol.OLDEST_VERSION; version <= Protocol.VERSION; version++) {
            for (Command command : ReleasedFrames.commands()) {
                byte[] frame = ReleasedFrames.encoded(command, version);
                assertArrayEquals(frame, ReleasedFrames.encoded(decoded(frame, version), version),
                        "version " + version + ", " + command);
            }
            for (Response response : ReleasedFrames.responses()) {
                byte[] frame = ReleasedFrames.encoded(response, version);
                assertArrayEquals(frame,
                        ReleasedFrames.encoded(decodedAnswer(frame, version), version),
                        "version " + version + ", " + response);
            }
        }
    }

    @Test
    @DisplayName("only the three payloads version 13 says it changed are different in it")
    void nothingElseChangedInVersion13() {
        for (Command command : ReleasedFrames.commands()) {
            assertEquals(command instanceof Command.FetchRecords,
                    !hex(ReleasedFrames.encoded(command, 12))
                            .equals(hex(ReleasedFrames.encoded(command, 13))), command.toString());
        }
        for (Response response : ReleasedFrames.responses()) {
            assertEquals(response instanceof Response.Vote
                            || response instanceof Response.BrokerInfo
                            || response instanceof Response.LogMismatch,
                    !hex(ReleasedFrames.encoded(response, 12))
                            .equals(hex(ReleasedFrames.encoded(response, 13))), response.toString());
        }
    }

    @Test
    @DisplayName("version 14 added a command and its answer, and changed nothing that was there")
    void nothingElseChangedInVersion14() {
        for (Command command : ReleasedFrames.commands()) {
            assertEquals(hex(ReleasedFrames.encoded(command, 13)),
                    hex(ReleasedFrames.encoded(command, 14)), command.toString());
        }
        for (Response response : ReleasedFrames.responses()) {
            assertEquals(hex(ReleasedFrames.encoded(response, 13)),
                    hex(ReleasedFrames.encoded(response, 14)), response.toString());
        }
        assertEquals("0000001d" + "1f" + "00" + "01020304" + "00000001" + "44" + "00000005"
                        + "4f52444552" + "00000007" + "00000001" + "50",
                hex(ReleasedFrames.encoded(new Command.Requeue("D", "ORDER", 7, "P"), 14)));
        assertEquals("0000002b" + "98" + "00" + "01020304" + "00000001" + "00000002" + "00000003"
                        + "00000004" + "00000005" + "00000006" + "00000007" + "00000008" + "00000001" + "50",
                hex(ReleasedFrames.encoded(new Response.Requeued(1, 2, 3, 4, 5, 6, 7, 8, "P"), 14)));
        assertEquals(new Command.Requeue("D", "", 7, ""),
                decoded(ReleasedFrames.encoded(new Command.Requeue("D", null, 7, null), 14), 14));
        assertEquals(new Response.Requeued(1, 2, 3, 4, 5, 6, 7, 8, "P"), decodedAnswer(
                ReleasedFrames.encoded(new Response.Requeued(1, 2, 3, 4, 5, 6, 7, 8, "P"), 14), 14));
    }

    @Test
    @DisplayName("a fetch states the log format the replica reads and its epoch, and a vote the format")
    void theLogFormatIsStated() {
        Command.FetchRecords fetch = new Command.FetchRecords("b", 2L, 3L, 4, 5L, 6, 7L, "a");
        assertEquals("00000038" + "11" + "00" + "01020304" + "00000001" + "62" + "0000000000000002"
                        + "0000000000000003" + "00000004" + "0000000000000005" + "00000006"
                        + "0000000000000007" + "00000001" + "61",
                hex(ReleasedFrames.encoded(fetch, 13)));
        assertEquals(fetch, decoded(ReleasedFrames.encoded(fetch, 13), 13));

        Response.Vote vote = new Response.Vote(2L, true, "b", "c", 6);
        assertEquals("0000001d" + "90" + "00" + "01020304" + "0000000000000002" + "01"
                        + "00000001" + "62" + "00000001" + "63" + "00000006",
                hex(ReleasedFrames.encoded(vote, 13)));
        assertEquals(vote, decodedAnswer(ReleasedFrames.encoded(vote, 13), 13));
    }

    @Test
    @DisplayName("a disagreement says whether a whole epoch goes, except to a peer that cannot be told")
    void aWholeEpochCanBeDiscarded() {
        Response.LogMismatch mismatch = new Response.LogMismatch(2L, 3L, 4L, true);
        assertEquals(mismatch, decodedAnswer(ReleasedFrames.encoded(mismatch, 13), 13));
        assertEquals(new Response.LogMismatch(2L, 3L, 4L, false),
                decodedAnswer(ReleasedFrames.encoded(mismatch, 12), 12));
    }

    @Test
    @DisplayName("a peer too old to state a log format reads format 1")
    void anOldPeerReadsFormatOne() {
        // The literal, not the constant: this is a fact about releases that are already out.
        byte[] fetch = ReleasedFrames.encoded(
                new Command.FetchRecords("b", 2L, 3L, 4, 5L, 6, 7L, "a"), 12);
        assertEquals(new Command.FetchRecords("b", 2L, 3L, 4, 5L, 1, 0L, ""), decoded(fetch, 12));
        byte[] vote = ReleasedFrames.encoded(new Response.Vote(2L, true, "b", "c", 6), 12);
        assertEquals(new Response.Vote(2L, true, "b", "c", 1), decodedAnswer(vote, 12));
    }

    @Test
    @DisplayName("a broker's own report ends with its oldest protocol version and its log format")
    void theBrokerReportsItsVersions() {
        Response.BrokerInfo info = new Response.BrokerInfo("0.2.0", 13, 1L, 2, 3L, 4L, 5, 6, 7, 8L,
                9L, 10L, 11, 12L, 13L, 14L, 15L, true, false, 12, 2);
        byte[] frame = ReleasedFrames.encoded(info, 13);
        assertTrue(hex(frame).endsWith("01" + "00" + "0000000c" + "00000002"), hex(frame));
        assertEquals(info, decodedAnswer(frame, 13));

        // Over version 12, which only a 0.1.x broker answers this build in: it speaks the one
        // version it names, and writes log format 1.
        Response.BrokerInfo old = (Response.BrokerInfo) decodedAnswer(
                ReleasedFrames.encoded(info, 12), 12);
        assertEquals(13, old.oldestProtocolVersion());
        assertEquals(1, old.logFormat());
    }

    @Test
    @DisplayName("a client offering two versions says so where an older broker does not look")
    void theOfferComesLast() {
        assertEquals("00000014" + "01" + "00" + "01020304" + "0000000c" + "00000001" + "61" + "00"
                        + "0000000d",
                hex(ReleasedFrames.encoded(
                        Command.Connect.anonymous(new VersionRange(12, 13), "a"), 12)));
        // With one version there is nothing to add, and the frame is a 0.1.x client's.
        assertEquals("00000010" + "01" + "00" + "01020304" + "0000000c" + "00000001" + "61" + "00",
                hex(ReleasedFrames.encoded(Command.Connect.anonymous(12, "a"), 13)));
    }

    @Test
    @DisplayName("the handshake is the same in every version, and may be added to")
    void theHandshakeNeverChanges() {
        List<Command> connects = List.of(Command.Connect.anonymous(12, "a"),
                Command.Connect.anonymous(new VersionRange(12, 13), "a"),
                new Command.Connect(new VersionRange(12, 13), "a",
                        Credentials.password("alice", "secret".toCharArray())));
        for (Command connect : connects) {
            byte[] frame = ReleasedFrames.encoded(connect, 12);
            assertArrayEquals(frame, ReleasedFrames.encoded(connect, 13));
            assertEquals(connect, decoded(frame, 12));
            assertEquals(connect, decoded(frame, 13));
        }
        // What a later release might put after the newest version.
        assertEquals(connects.get(1),
                decoded(followedBy(ReleasedFrames.encoded(connects.get(1), 13), 1, 2, 3), 13));
        for (Response answer : List.of(new Response.Connected(13, "s"),
                new Response.Error(ErrorCode.UNSUPPORTED_VERSION, "why"))) {
            byte[] frame = ReleasedFrames.encoded(answer, 12);
            assertArrayEquals(frame, ReleasedFrames.encoded(answer, 13));
            assertEquals(answer, decodedAnswer(followedBy(frame, 1, 2, 3), 13));
        }
    }

    @Test
    @DisplayName("an offer that makes no sense is refused")
    void refusesAnOfferThatMakesNoSense() {
        byte[] frame = ReleasedFrames.encoded(Command.Connect.anonymous(12, "a"), 12);
        assertThrows(ProtocolException.class, () -> decoded(followedBy(frame, 0), 12));
        assertThrows(ProtocolException.class, () -> decoded(followedBy(frame, 0, 0, 0), 12));
        ProtocolException backwards = assertThrows(ProtocolException.class,
                () -> decoded(followedBy(frame, 0, 0, 0, 11), 12));
        assertTrue(backwards.getMessage().contains("11"), backwards.getMessage());
    }

    @Test
    @DisplayName("from version 13 a frame that goes on after its last field is refused")
    void leftoversAreRefused() {
        for (Command command : ReleasedFrames.commands()) {
            if (command instanceof Command.Connect) {
                continue;
            }
            decoded(followedBy(ReleasedFrames.encoded(command, 12), 0), 12);
            assertThrows(ProtocolException.class, () -> decoded(
                    followedBy(ReleasedFrames.encoded(command, 13), 0), 13), command.toString());
        }
        for (Response response : ReleasedFrames.responses()) {
            if (response instanceof Response.Connected || response instanceof Response.Error) {
                continue;
            }
            decodedAnswer(followedBy(ReleasedFrames.encoded(response, 12), 0), 12);
            assertThrows(ProtocolException.class, () -> decodedAnswer(
                    followedBy(ReleasedFrames.encoded(response, 13), 0), 13), response.toString());
        }
    }

    @Test
    @DisplayName("a log format that does not exist is refused")
    void refusesALogFormatBelowOne() {
        byte[] fetch = ReleasedFrames.encoded(
                new Command.FetchRecords("b", 2L, 3L, 4, 5L, 0, 0L, ""), 13);
        assertThrows(ProtocolException.class, () -> decoded(fetch, 13));
        byte[] vote = ReleasedFrames.encoded(new Response.Vote(2L, true, "b", "c", -1), 13);
        assertThrows(ProtocolException.class, () -> decodedAnswer(vote, 13));
    }

    @Test
    @DisplayName("there is no codec for a version this build does not speak")
    void refusesAVersionItDoesNotSpeak() {
        assertEquals(12, FrameCodec.at(12).version());
        assertEquals(13, FrameCodec.at(13).version());
        assertThrows(IllegalArgumentException.class,
                () -> FrameCodec.at(Protocol.OLDEST_VERSION - 1));
        assertThrows(IllegalArgumentException.class, () -> FrameCodec.at(Protocol.VERSION + 1));
    }
}
