package com.relaymq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Holds this build to the frames released brokers and clients send.
 *
 * <p>Every other test of the codec encodes a frame with the build under test and decodes it with
 * the same build. That finds a decoder that disagrees with its own encoder, and is blind to the
 * failure two releases meet when they talk to each other: move a field, and the encoder and decoder
 * move together and every round trip still passes. The bytes here were written by the jars in a
 * published archive -- see {@link ReleasedFrames} for how -- and cannot move.
 */
class ReleasedFramesTest {

    /** One release's fixture: the version it spoke, and each frame as it encoded it. */
    private record Fixture(String release, int protocol, List<byte[]> commands,
                           List<byte[]> responses) {
    }

    private static List<Fixture> fixtures() throws IOException, URISyntaxException {
        URL root = ReleasedFramesTest.class.getResource("/released");
        assertNotNull(root, "src/test/resources/released is missing: without it nothing checks"
                + " that this build speaks to a released one");
        List<Path> directories;
        try (var stream = Files.list(Path.of(root.toURI()))) {
            directories = stream.filter(Files::isDirectory).sorted().toList();
        }
        List<Fixture> fixtures = new ArrayList<>();
        for (Path directory : directories) {
            int protocol = 0;
            List<byte[]> commands = new ArrayList<>();
            List<byte[]> responses = new ArrayList<>();
            for (String line : Files.readAllLines(directory.resolve("frames.hex"),
                    StandardCharsets.US_ASCII)) {
                if (line.isBlank() || line.startsWith("#")) {
                    continue;
                }
                String[] words = line.strip().split(" ");
                switch (words[0]) {
                    case "protocol" -> protocol = Integer.parseInt(words[1]);
                    case "command" -> commands.add(HexFormat.of().parseHex(words[2]));
                    case "response" -> responses.add(HexFormat.of().parseHex(words[2]));
                    default -> throw new IOException("not a line of a fixture: " + line);
                }
            }
            fixtures.add(new Fixture(directory.getFileName().toString(), protocol, commands,
                    responses));
        }
        assertFalse(fixtures.isEmpty(), "no released fixture at all");
        return fixtures;
    }

    private static Command decodedCommand(byte[] frame, int version) {
        ByteBuf in = Unpooled.wrappedBuffer(frame);
        in.skipBytes(Protocol.LENGTH_FIELD_BYTES);
        FrameCodec.CommandEnvelope envelope = FrameCodec.at(version).decodeCommand(in);
        assertEquals(ReleasedFrames.CORRELATION, envelope.correlationId());
        return envelope.command();
    }

    private static Response decodedResponse(byte[] frame, int version) {
        ByteBuf in = Unpooled.wrappedBuffer(frame);
        in.skipBytes(Protocol.LENGTH_FIELD_BYTES);
        FrameCodec.ResponseEnvelope envelope = FrameCodec.at(version).decodeResponse(in);
        assertEquals(ReleasedFrames.CORRELATION, envelope.correlationId());
        return envelope.response();
    }

    @Test
    @DisplayName("every frame is written exactly as the release that speaks this version wrote it")
    void framesAreWrittenAsReleased() throws Exception {
        for (Fixture fixture : fixtures()) {
            List<Command> commands = ReleasedFrames.commands();
            assertTrue(fixture.commands().size() <= commands.size(), fixture.release()
                    + " holds more commands than ReleasedFrames.commands() describes");
            for (int i = 0; i < fixture.commands().size(); i++) {
                Command command = commands.get(i);
                assertArrayEquals(fixture.commands().get(i), ReleasedFrames.encoded(command, fixture.protocol()),
                        changed(fixture, command));
            }
            List<Response> responses = ReleasedFrames.responses();
            assertTrue(fixture.responses().size() <= responses.size(), fixture.release()
                    + " holds more responses than ReleasedFrames.responses() describes");
            for (int i = 0; i < fixture.responses().size(); i++) {
                Response response = responses.get(i);
                assertArrayEquals(fixture.responses().get(i), ReleasedFrames.encoded(response, fixture.protocol()),
                        changed(fixture, response));
            }
        }
    }

    private static String changed(Fixture fixture, Object frame) {
        return "This build writes " + frame.getClass().getSimpleName() + " differently from "
                + fixture.release() + ", and both call it protocol version " + fixture.protocol()
                + ". Whatever " + fixture.release() + " is at the other end of will misread it;";
    }

    @Test
    @DisplayName("every frame a release wrote is read back as what it said")
    void releasedFramesAreRead() throws Exception {
        for (Fixture fixture : fixtures()) {
            // Written out again, and compared as bytes. The test above has shown that this build
            // writes each field where the release did, so a field this one reads from the wrong
            // place comes out in the wrong place; and comparing the records themselves would miss
            // what their equals leaves out, which for a delivery is its abandoned count.
            for (byte[] frame : fixture.commands()) {
                Command command = decodedCommand(frame, fixture.protocol());
                assertArrayEquals(frame, ReleasedFrames.encoded(command, fixture.protocol()),
                        fixture.release() + ", " + command);
            }
            for (byte[] frame : fixture.responses()) {
                Response response = decodedResponse(frame, fixture.protocol());
                assertArrayEquals(frame, ReleasedFrames.encoded(response, fixture.protocol()),
                        fixture.release() + ", " + response);
            }
        }
    }

    @Test
    @DisplayName("the fixtures hold every kind of frame there is")
    void theFixturesHoldEveryKindOfFrame() throws Exception {
        assertEquals(kinds(Command.class), kindsOf(ReleasedFrames.commands()),
                "a command has been added: add one to ReleasedFrames.commands(), at the end");
        assertEquals(kinds(Response.class), kindsOf(ReleasedFrames.responses()),
                "a response has been added: add one to ReleasedFrames.responses(), at the end");
        assertEquals(Set.of(ErrorCode.values()), ReleasedFrames.responses().stream()
                        .filter(Response.Error.class::isInstance)
                        .map(response -> ((Response.Error) response).errorCode())
                        .collect(Collectors.toSet()),
                "an error code has been added: add one to ReleasedFrames.responses(), at the end");

        for (Fixture fixture : fixtures()) {
            // Of the kinds that existed when it was written.
            Set<Class<?>> commands = kinds(Command.class);
            Set<Class<?>> responses = kinds(Response.class);
            if (fixture.protocol() < Protocol.REQUEUE_SINCE) {
                commands.remove(Command.Requeue.class);
                responses.remove(Response.Requeued.class);
            }
            assertEquals(commands, kindsOf(fixture.commands().stream()
                    .map(frame -> decodedCommand(frame, fixture.protocol())).toList()), fixture.release());
            assertEquals(responses, kindsOf(fixture.responses().stream()
                    .map(frame -> decodedResponse(frame, fixture.protocol())).toList()), fixture.release());
        }
    }

    @Test
    @DisplayName("every older version this build says it speaks was spoken by a release it can be held to")
    void everyOlderVersionHasAFixture() throws Exception {
        Set<Integer> held = fixtures().stream().map(Fixture::protocol).collect(Collectors.toSet());
        for (int version = Protocol.OLDEST_VERSION; version < Protocol.VERSION; version++) {
            assertTrue(held.contains(version), "protocol version " + version + " is spoken and no"
                    + " fixture shows what a release of that version writes; see ReleasedFrames");
        }
        assertEquals(12, Protocol.OLDEST_VERSION, "this shuts out every client and broker older"
                + " than the new number: say so in CHANGELOG.md, name the release to upgrade"
                + " through, and only then change this line");
    }

    private static Set<Class<?>> kinds(Class<?> sealed) {
        return new LinkedHashSet<>(List.of(sealed.getPermittedSubclasses()));
    }

    private static Set<Class<?>> kindsOf(List<?> frames) {
        return frames.stream().map(Object::getClass)
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }
}
