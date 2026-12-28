package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.core.QueueManager;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
    private static final class Driver implements AmqpConnection.Output {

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
