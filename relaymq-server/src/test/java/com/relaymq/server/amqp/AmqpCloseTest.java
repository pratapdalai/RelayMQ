package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.SaslPerformative;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.QueueManager;
import com.relaymq.server.InboundBacklog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What happens to the socket after this broker closes a connection with an error.
 *
 * <p>The error is the whole of what a refused client is told, and it is only told if it gets to
 * read it. A broker that writes a close and shuts the socket in the same breath has, whenever the
 * client had already sent its next frame, reset the connection instead: the client's frame arrives
 * at a socket nobody holds, a reset goes back, and on Windows the reset discards whatever the client
 * had received and not yet read. A Qpid client refused for the connection limit reported an aborted
 * connection, once, in a build on Windows, and that is where this came from.
 *
 * <p>So the broker goes on reading until the client's own close arrives, as AMQP says it should,
 * and gives up after {@link AmqpChannelHandler#CLOSE_LINGER_MILLIS}. Two halves, tested apart: what
 * the connection asks of its output, frame by frame and with no clock in it; and what a real socket
 * then does, where the only assertion about time is a lower bound, which a slow machine cannot
 * break.
 */
class AmqpCloseTest {

    // Static, because a per-instance one is not injected until after @BeforeAll has run.
    @TempDir
    static Path directory;

    private static QueueManager manager;
    private static RelayMqServer server;

    @BeforeAll
    static void startBroker() throws Exception {
        manager = QueueManager.open(directory);
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());
    }

    @AfterAll
    static void stopBroker() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private static Performative.Open open() {
        return new Performative.Open("close-test", null, UInt.of(AmqpConnection.MAX_FRAME_SIZE),
                UShort.of(16), null, null, null, null, null, null);
    }

    private static Performative.Begin begin() {
        return new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024), UInt.of(16),
                null, null, null);
    }

    // ----------------------------------------------------------------------------------------
    // What the connection asks of its output
    // ----------------------------------------------------------------------------------------

    /** Records which kind of close the connection asked for. */
    private static class Driver implements AmqpConnection.Output {

        private final List<Performative> written = new ArrayList<>();
        private boolean closed;
        private boolean waitingForPeer;

        @Override
        public ByteBufAllocator alloc() {
            return UnpooledByteBufAllocator.DEFAULT;
        }

        @Override
        public void write(ByteBuf frame) {
            try {
                if (frame.readableBytes() == AmqpFraming.PROTOCOL_HEADER_BYTES
                        && frame.getByte(frame.readerIndex()) == 'A') {
                    return;
                }
                if (!AmqpFraming.readHeader(frame).isHeartbeat()) {
                    written.add(PerformativeCodec.read(frame));
                }
            } finally {
                frame.release();
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void closeWhenFlushed() {
            closed = true;
        }

        @Override
        public void closeOncePeerHasClosed() {
            waitingForPeer = true;
        }

        @Override
        public void expectProtocolHeader() {
        }

        List<Performative.Close> closes() {
            return written.stream().filter(Performative.Close.class::isInstance)
                    .map(Performative.Close.class::cast).toList();
        }
    }

    private static AmqpConnection connectionOn(Driver driver) {
        AmqpConnection connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(),
                driver, false, "test", new AmqpLinkRegistry(), Runnable::run, Runnable::run);
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        return connection;
    }

    private static void perform(AmqpConnection connection, Performative performative) {
        connection.onPerformative(0, performative, Unpooled.EMPTY_BUFFER);
    }

    @Test
    @DisplayName("a close this broker starts waits for the peer's, and the peer's ends the wait")
    void aCloseWithAnErrorWaitsForThePeersClose() {
        Driver driver = new Driver();
        AmqpConnection connection = connectionOn(driver);
        perform(connection, open());

        connection.closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED, "refused, for the test"));

        assertEquals(1, driver.closes().size());
        assertEquals("refused, for the test", driver.closes().get(0).error().description());
        assertTrue(connection.isClosed(), "closed to the broker: nothing more is acted on");
        assertTrue(driver.waitingForPeer, "the socket is to be left for the peer to finish with");
        assertFalse(driver.closed, "and not closed under a peer that has yet to read the reason");

        // What the peer had sent before it saw the close. Read, because reading it is what keeps
        // the close from becoming a reset, and dropped.
        perform(connection, begin());
        assertFalse(driver.closed, "a frame that is not a close ends nothing");
        assertEquals(1, driver.written.stream().filter(Performative.Close.class::isInstance).count());
        assertTrue(driver.written.stream().noneMatch(Performative.Begin.class::isInstance),
                "and is not answered: this connection is over");

        perform(connection, new Performative.Close(null));
        assertTrue(driver.closed, "the peer has read the close and said so; there is nothing to wait for");
        assertEquals(1, driver.closes().size(), "a close is answered once, and this side already has");
    }

    @Test
    @DisplayName("an error before any open closes at once, because nothing was written to be read")
    void anErrorBeforeOpenClosesAtOnce() {
        Driver driver = new Driver();
        AmqpConnection connection = connectionOn(driver);

        connection.closeWithError(AmqpError.of(AmqpError.NOT_ALLOWED, "never opened"));

        assertTrue(driver.closes().isEmpty(), "a close means nothing to a peer that has seen no open");
        assertTrue(driver.closed);
        assertFalse(driver.waitingForPeer);
    }

    @Test
    @DisplayName("a close the peer starts is answered and closed at once: the peer has finished")
    void aCloseThePeerStartsIsNotWaitedOn() {
        Driver driver = new Driver();
        AmqpConnection connection = connectionOn(driver);
        perform(connection, open());

        perform(connection, new Performative.Close(null));

        assertEquals(1, driver.closes().size());
        assertTrue(driver.closed);
        assertFalse(driver.waitingForPeer);
    }

    // ----------------------------------------------------------------------------------------
    // What a socket then does
    // ----------------------------------------------------------------------------------------

    /** A client that speaks just enough AMQP to be refused. */
    private static final class RawClient implements AutoCloseable {

        private final Socket socket;
        private final DataInputStream in;
        private final OutputStream out;

        RawClient() throws IOException {
            socket = new Socket("127.0.0.1", server.amqpPort());
            socket.setSoTimeout((int) Duration.ofSeconds(20).toMillis());
            in = new DataInputStream(socket.getInputStream());
            out = socket.getOutputStream();

            out.write(AmqpFraming.AMQP_PROTOCOL_HEADER);
            out.flush();
            byte[] reply = new byte[AmqpFraming.PROTOCOL_HEADER_BYTES];
            in.readFully(reply);
            assertArrayEquals(AmqpFraming.AMQP_PROTOCOL_HEADER, reply);
        }

        /** Several frames in one write, as a client that does not wait for answers sends them. */
        void send(Performative... performatives) throws IOException {
            ByteBuf frames = Unpooled.buffer();
            try {
                for (Performative performative : performatives) {
                    int size = AmqpFraming.beginFrame(frames, AmqpFraming.TYPE_AMQP, 0);
                    PerformativeCodec.write(frames, performative);
                    AmqpFraming.endFrame(frames, size);
                }
                byte[] bytes = new byte[frames.readableBytes()];
                frames.readBytes(bytes);
                out.write(bytes);
                out.flush();
            } finally {
                frames.release();
            }
        }

        Performative read() throws IOException {
            while (true) {
                int size = in.readInt();
                byte[] rest = new byte[size - Integer.BYTES];
                in.readFully(rest);
                ByteBuf frame = Unpooled.buffer(size);
                try {
                    frame.writeInt(size);
                    frame.writeBytes(rest);
                    if (!AmqpFraming.readHeader(frame).isHeartbeat()) {
                        return PerformativeCodec.read(frame);
                    }
                } finally {
                    frame.release();
                }
            }
        }

        /** Opens, then opens again, which this broker refuses, with a begin sent on its heels. */
        Performative.Close getRefused() throws IOException {
            send(open());
            assertInstanceOf(Performative.Open.class, read());
            send(open(), begin());
            Performative.Close close = assertInstanceOf(Performative.Close.class, read());
            assertNotNull(close.error(), "the broker closed without saying why");
            assertEquals(AmqpError.NOT_ALLOWED, close.error().condition());
            return close;
        }

        /** Blocks until the broker closes the socket; an exception means it was not a clean close. */
        void awaitEndOfStream(Duration atMost) throws IOException {
            socket.setSoTimeout((int) atMost.toMillis());
            assertEquals(-1, in.read(), "the broker sent something after its close");
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    @Test
    @DisplayName("a refused client that answers the close is let go, cleanly")
    void aRefusedClientThatAnswersIsClosedCleanly() throws Exception {
        try (RawClient client = new RawClient()) {
            client.getRefused();
            client.send(new Performative.Close(null));
            client.awaitEndOfStream(Duration.ofSeconds(20));
        }
    }

    @Test
    @DisplayName("a client whose frame is too large is told so, however much of it follows")
    void aFrameThatIsTooLargeIsExplained() throws Exception {
        try (RawClient client = new RawClient()) {
            client.send(open());
            assertInstanceOf(Performative.Open.class, client.read());

            // The size alone is enough to refuse. Its body goes on arriving, a piece at a time, each
            // of which would be read as the same frame again if the stream had not been given up.
            byte[] piece = new byte[4_096];
            java.util.Arrays.fill(piece, (byte) 0x7F);
            for (int i = 0; i < 20; i++) {
                client.out.write(piece);
                client.out.flush();
                Thread.sleep(10);
            }
            Performative.Close close = assertInstanceOf(Performative.Close.class, client.read());
            assertEquals(AmqpError.DECODE_ERROR, close.error().condition());
            assertTrue(close.error().description().contains("exceeds the negotiated maximum"),
                    close.error().description());
            client.awaitEndOfStream(Duration.ofSeconds(20));
        }
    }

    // ----------------------------------------------------------------------------------------
    // What is kept, and for whom
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("after a framing error nothing that arrives is kept, or complained of again")
    void nothingIsKeptAfterAFramingError() {
        EmbeddedChannel channel = new EmbeddedChannel(new AmqpFrameDecoder(1_000));
        channel.writeInbound(Unpooled.copiedBuffer(AmqpFraming.AMQP_PROTOCOL_HEADER));
        ByteBuf tooLarge = Unpooled.buffer().writeInt(1_001).writeZero(500);
        assertThrows(DecoderException.class, () -> channel.writeInbound(tooLarge));
        assertEquals(0, tooLarge.refCnt());

        ByteBuf more = Unpooled.buffer().writeZero(500);
        channel.writeInbound(more);
        assertEquals(0, more.refCnt());
        channel.finishAndReleaseAll();
    }

    @Test
    @DisplayName("reading stops while a peer has more waiting than anybody may before a login")
    void whatIsWaitingIsBounded() {
        AmqpFrameDecoder decoder = new AmqpFrameDecoder(AmqpConnection.MAX_FRAME_SIZE);
        EmbeddedChannel channel = new EmbeddedChannel(decoder);
        channel.writeInbound(Unpooled.copiedBuffer(AmqpFraming.AMQP_PROTOCOL_HEADER));
        channel.readInbound();
        int frames = 0;
        while (channel.config().isAutoRead() && frames < 100_000) {
            // A heartbeat, which is the least there can be in a frame.
            channel.writeInbound(Unpooled.buffer().writeInt(8).writeInt(0x02000000));
            frames++;
        }
        assertTrue(frames > 100 && frames < 5_000, "stopped after " + frames);

        List<Integer> sizes = new ArrayList<>();
        for (AmqpFrameDecoder.Frame frame; (frame = channel.readInbound()) != null; ) {
            sizes.add(frame.body().readableBytes());
            frame.body().release();
        }
        for (int size : sizes) {
            decoder.backlog().handled(channel, size);
        }
        channel.runPendingTasks();
        assertTrue(channel.config().isAutoRead(), "and starts again when they have been dealt with");
        channel.finishAndReleaseAll();
    }

    @Test
    @DisplayName("a peer that has not opened a connection in time is closed, and one that has is not")
    void aSilentPeerIsClosed() {
        EmbeddedChannel silent = pipeline();
        silent.writeInbound(Unpooled.copiedBuffer(AmqpFraming.AMQP_PROTOCOL_HEADER));
        silent.advanceTimeBy(InboundBacklog.LOGIN_DEADLINE_SECONDS - 1, TimeUnit.SECONDS);
        silent.runScheduledPendingTasks();
        assertTrue(silent.isOpen());
        silent.advanceTimeBy(2, TimeUnit.SECONDS);
        silent.runScheduledPendingTasks();
        assertFalse(silent.isOpen());
        silent.finishAndReleaseAll();

        EmbeddedChannel polite = pipeline();
        polite.writeInbound(Unpooled.copiedBuffer(AmqpFraming.AMQP_PROTOCOL_HEADER));
        ByteBuf frame = Unpooled.buffer();
        int size = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_AMQP, 0);
        PerformativeCodec.write(frame, open());
        AmqpFraming.endFrame(frame, size);
        polite.writeInbound(frame);
        // Eight bytes each, and more of them than may ever be waiting: these have been dealt with.
        ByteBuf heartbeats = Unpooled.buffer();
        for (int i = 0; i < 80_000; i++) {
            heartbeats.writeInt(8).writeInt(0x02000000);
        }
        polite.writeInbound(heartbeats);
        polite.runPendingTasks();
        assertTrue(polite.config().isAutoRead());
        polite.advanceTimeBy(InboundBacklog.LOGIN_DEADLINE_SECONDS + 1, TimeUnit.SECONDS);
        polite.runScheduledPendingTasks();
        assertTrue(polite.isOpen());
        polite.finishAndReleaseAll();
    }

    @Test
    @DisplayName("a peer that has logged in may take its time over opening")
    void aPeerThatHasLoggedInIsNotHurried() {
        // As Qpid's JMS client does: a connection is logged in when it is created, and opened when it
        // is first started or given a session.
        EmbeddedChannel channel = pipeline();
        channel.writeInbound(Unpooled.copiedBuffer(AmqpFraming.SASL_PROTOCOL_HEADER));
        ByteBuf frame = Unpooled.buffer();
        int size = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_SASL, 0);
        SaslPerformative.write(frame, new SaslPerformative.Init(Symbol.of("ANONYMOUS"), null, null));
        AmqpFraming.endFrame(frame, size);
        channel.writeInbound(frame);
        channel.advanceTimeBy(InboundBacklog.LOGIN_DEADLINE_SECONDS * 20, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        assertTrue(channel.isOpen());
        channel.finishAndReleaseAll();
    }

    private static EmbeddedChannel pipeline() {
        AmqpFrameDecoder decoder = new AmqpFrameDecoder(AmqpConnection.MAX_FRAME_SIZE);
        return new EmbeddedChannel(decoder, new AmqpChannelHandler(manager,
                SecurityConfig.insecureDevelopment(), decoder, false, Runnable::run));
    }

    @Test
    @DisplayName("a message its sender gave up on partway leaves nothing behind")
    void anAbandonedMessageIsLetGo() throws Exception {
        manager.defineQueue(com.relaymq.core.queue.QueueConfig.persistent("ABANDONED"));
        UnpooledByteBufAllocator counted = new UnpooledByteBufAllocator(false);
        Driver driver = new Driver() {
            @Override
            public ByteBufAllocator alloc() {
                return counted;
            }
        };
        AmqpConnection connection = connectionOn(driver);
        perform(connection, open());
        perform(connection, begin());
        perform(connection, new Performative.Attach("sender", UInt.of(1), Boolean.FALSE,
                UByte.of(0), UByte.of(0), Terminus.of(true, null), Terminus.of(false, "ABANDONED"),
                null, null, UInt.ZERO, null, null, null, null));
        long held = counted.metric().usedHeapMemory() + counted.metric().usedDirectMemory();

        for (int i = 0; i < 3; i++) {
            ByteBuf payload = Unpooled.buffer().writeZero(1_000);
            connection.onPerformative(0, transfer(i, true, false), payload);
            payload.release();
            assertTrue(counted.metric().usedHeapMemory() + counted.metric().usedDirectMemory() > held,
                    "the first half is kept until the second comes");
            perform(connection, transfer(i, false, true));
            assertEquals(held, counted.metric().usedHeapMemory()
                    + counted.metric().usedDirectMemory());
        }
        assertEquals(0, manager.queueStats("ABANDONED").orElseThrow().depth());
    }

    private static Performative.Transfer transfer(int delivery, boolean more, boolean aborted) {
        return new Performative.Transfer(UInt.of(1), UInt.of(delivery), Binary.of((byte) delivery),
                UInt.ZERO, null, more, null, null, null, aborted, null);
    }

    @Test
    @DisplayName("a refused client that never answers is held for the wait and no longer")
    void aRefusedClientThatNeverAnswersIsHeldForTheWaitAndNoLonger() throws Exception {
        try (RawClient client = new RawClient()) {
            // Before the frame that gets it refused, so before the broker can have started
            // counting: whatever this measures is at least as long as the broker waited.
            long before = System.nanoTime();
            client.getRefused();

            client.awaitEndOfStream(Duration.ofMillis(AmqpChannelHandler.CLOSE_LINGER_MILLIS)
                    .plusSeconds(20));
            long heldMillis = Duration.ofNanos(System.nanoTime() - before).toMillis();

            assertTrue(heldMillis >= AmqpChannelHandler.CLOSE_LINGER_MILLIS,
                    "the socket was closed after " + heldMillis + " ms, under a client that had "
                            + "been given " + AmqpChannelHandler.CLOSE_LINGER_MILLIS
                            + " ms to read why it was refused");
        }
    }
}
