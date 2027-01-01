package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Authenticator;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TestCertificates;
import com.relaymq.server.security.TlsConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a connection settles before anything else: which protocol version, who is asking, and that it
 * settles them once.
 *
 * <p>Over a real socket, because most of what can go wrong here is in what the client had already
 * sent by the time the broker had made up its mind.
 */
class HandshakeTest {

    private static final String QUEUE = "ORDERS.NEW";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @AfterEach
    void stopBroker() throws IOException {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private void start(VersionRange spoken) throws Exception {
        start(spoken, SecurityConfig.insecureDevelopment());
    }

    private void start(VersionRange spoken, SecurityConfig security) throws Exception {
        manager = QueueManager.open(tempDir.resolve("data"));
        manager.defineQueue(new QueueConfig(QUEUE, true, 5, null, Duration.ofSeconds(30)));
        // One thread for every connection, so that what is asked on a second connection is answered
        // after everything the first had sent has been dealt with.
        server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withBrokerThreads(1).withSecurity(security), spoken);
    }

    private TestClient open() throws IOException {
        return TestClient.open(server.bindAddress(), server.port());
    }

    private static Command.Connect offering(int oldest, int newest) {
        return Command.Connect.anonymous(new VersionRange(oldest, newest), "handshake");
    }

    /** Puts one message and finds it alone: a wrongly accepted one before it would be there too. */
    private void assertNothingWasPut() throws IOException {
        try (TestClient client = open()) {
            assertInstanceOf(Response.Connected.class, client.send(offering(12, 13)));
            assertInstanceOf(Response.PutAccepted.class, client.send(put("the only one")));
        }
        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    private static Response.Error refusal(Response response) {
        return assertInstanceOf(Response.Error.class, response, "expected a refusal, got " + response);
    }

    private static Command.Put put(String body) {
        return new Command.Put(QUEUE, (byte) 4, 0L, Command.NO_TRANSACTION, Map.of(),
                body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    /** Everything given, as one run of bytes, the way a client that does not wait would send it. */
    private static byte[] inOneWrite(Command... commands) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            for (int i = 0; i < commands.length; i++) {
                FrameCodec.at(Protocol.OLDEST_VERSION).encodeCommand(buffer, i + 1, commands[i]);
            }
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        } finally {
            buffer.release();
        }
    }

    // ----------------------------------------------------------------------------------------
    // Which version
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("the version agreed is the newest that both ends speak")
    void agreesOnTheNewestInCommon() throws Exception {
        start(new VersionRange(12, 13));

        assertEquals(13, agreed(offering(12, 13)));
        assertEquals(12, agreed(offering(12, 12)), "a client of the release before");
        assertEquals(13, agreed(offering(13, 13)));
        assertEquals(13, agreed(offering(13, 15)), "a client of a later release, that still speaks this");
        assertEquals(12, agreed(offering(1, 12)));
        assertEquals(13, agreed(offering(1, Integer.MAX_VALUE)));
    }

    @Test
    @DisplayName("a broker that speaks only the version before agrees on that")
    void anOlderBrokerSettlesForItsOwn() throws Exception {
        start(VersionRange.only(12));

        assertEquals(12, agreed(offering(12, 13)));
        try (TestClient client = open()) {
            assertEquals(ErrorCode.UNSUPPORTED_VERSION,
                    refusal(client.send(offering(13, 13))).errorCode());
        }
    }

    private int agreed(Command.Connect connect) throws IOException {
        try (TestClient client = open()) {
            int version = assertInstanceOf(Response.Connected.class, client.send(connect))
                    .protocolVersion();
            // At 12 the answer has no place for the oldest, and the reader takes the one version it
            // is told for both.
            Response.BrokerInfo info = assertInstanceOf(Response.BrokerInfo.class,
                    client.send(new Command.BrokerInfo()));
            assertEquals(version == 12 ? info.protocolVersion() : 12, info.oldestProtocolVersion());
            return version;
        }
    }

    @Test
    @DisplayName("a client with no version in common is told both ranges and which end to upgrade")
    void namesBothRanges() throws Exception {
        start(new VersionRange(12, 13));

        try (TestClient client = open()) {
            Response.Error error = refusal(client.send(offering(14, 16)));
            assertEquals(ErrorCode.UNSUPPORTED_VERSION, error.errorCode());
            assertEquals("this broker speaks protocol versions 12 to 13 and the client speaks "
                    + "versions 14 to 16; upgrade the broker, or use an older client", error.message());
            assertTrue(client.isClosedByServer(), "a refused handshake ends the connection");
        }
        try (TestClient client = open()) {
            assertEquals("this broker speaks protocol versions 12 to 13 and the client speaks "
                    + "version 11; upgrade the client", refusal(client.send(offering(11, 11))).message());
            assertTrue(client.isClosedByServer());
        }
    }

    @Test
    @DisplayName("a version no release ever had is refused like any other, not reported as a fault")
    void refusesNonsenseVersionsPolitely() throws Exception {
        start(VersionRange.SPOKEN);

        for (int version : new int[] {0, -1, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
            try (TestClient client = open()) {
                assertEquals(ErrorCode.UNSUPPORTED_VERSION,
                        refusal(client.send(offering(version, version))).errorCode(),
                        "version " + version);
            }
        }
    }

    @Test
    @DisplayName("a handshake that arrives a byte at a time is a handshake")
    void aConnectInPiecesIsAnswered() throws Exception {
        start(VersionRange.SPOKEN);

        try (TestClient client = open()) {
            for (byte b : inOneWrite(offering(12, 13))) {
                client.sendRawBytes(new byte[] {b});
            }
            assertEquals(13, assertInstanceOf(Response.Connected.class,
                    client.receive().response()).protocolVersion());
        }
    }

    // ----------------------------------------------------------------------------------------
    // Once
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("two hundred guesses in one write are one guess")
    void onlyTheFirstGuessIsTried() throws Exception {
        AtomicInteger tried = new AtomicInteger();
        Authenticator counting = credentials -> {
            tried.incrementAndGet();
            if (credentials instanceof Credentials.Password password
                    && java.util.Arrays.equals("right".toCharArray(), password.password())) {
                return new Principal("admin", Set.of("admin"));
            }
            throw new AuthenticationException("wrong password");
        };
        start(VersionRange.SPOKEN,
                new SecurityConfig(counting, AccessPolicy.allowEverything(), null, true));

        Command[] guesses = new Command[200];
        for (int i = 0; i < guesses.length; i++) {
            guesses[i] = new Command.Connect(VersionRange.SPOKEN, "guesser",
                    Credentials.password("admin", (i == 199 ? "right" : "wrong" + i).toCharArray()));
        }
        try (TestClient client = open()) {
            client.sendRawBytes(inOneWrite(guesses));

            assertEquals(ErrorCode.AUTHENTICATION_FAILED,
                    refusal(client.receive().response()).errorCode());
            assertTrue(client.isClosedByServer(), "one answer, and then nothing");
        }
        // Another connection's handshake, so that the broker has certainly finished with the first.
        try (TestClient client = open()) {
            client.send(guesses[199]);
        }
        assertEquals(2, tried.get(), "one for each connection");
    }

    @Test
    @DisplayName("nothing sent behind a refused handshake is carried out")
    void commandsBehindARefusalAreNotCarriedOut() throws Exception {
        start(VersionRange.SPOKEN);

        try (TestClient client = open()) {
            client.sendRawBytes(inOneWrite(
                    offering(99, 99), offering(12, 13), put("from a client that was turned away")));

            assertEquals(ErrorCode.UNSUPPORTED_VERSION,
                    refusal(client.receive().response()).errorCode());
            assertTrue(client.isClosedByServer());
        }
        assertNothingWasPut();
    }

    @Test
    @DisplayName("a client that goes on sending after it was refused still gets to read why")
    void theReasonSurvivesWhatTheClientSendsNext() throws Exception {
        start(VersionRange.SPOKEN);

        try (TestClient client = open()) {
            client.sendWithoutWaiting(offering(99, 99));
            client.awaitAnswerUnread();
            // Closing the socket outright would answer each of these with a reset, and on Windows a
            // reset throws away what had arrived and not been read.
            for (int i = 0; i < 20; i++) {
                client.sendWithoutWaiting(put("still talking"));
                Thread.sleep(5);
            }
            assertEquals(ErrorCode.UNSUPPORTED_VERSION,
                    refusal(client.receive().response()).errorCode());
            assertTrue(client.isClosedByServer());
        }
        assertNothingWasPut();
    }

    @Test
    @DisplayName("a refusal the decoder makes is heard as well as one the handshake makes")
    void theReasonSurvivesFromTheDecoderToo() throws Exception {
        start(VersionRange.SPOKEN);

        byte[] connect = inOneWrite(offering(12, 12));
        // How it says who it is, which comes last when it offers one version: some way no release
        // has had.
        connect[connect.length - 1] = 99;
        try (TestClient client = open()) {
            client.sendRawBytes(connect);
            client.awaitAnswerUnread();
            for (int i = 0; i < 20; i++) {
                client.sendWithoutWaiting(put("still talking"));
                Thread.sleep(5);
            }
            refusal(client.receive().response());
            assertTrue(client.isClosedByServer());
        }
    }

    @Test
    @DisplayName("a client that is refused and does not hang up is hung up on")
    void aRefusedClientCannotStay() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("tls"));
        start(VersionRange.SPOKEN);
        Duration inTheClear;
        Duration overTls;
        try (QueueManager secondManager = QueueManager.open(tempDir.resolve("second"));
             RelayMqServer second = RelayMqServer.start(secondManager, ServerConfig.ephemeral()
                     .withSecurity(new SecurityConfig(credentials -> {
                         throw new AuthenticationException("nobody");
                     }, AccessPolicy.allowEverything(),
                             TlsConfig.of(issued.serverCertificate(), issued.serverKey()), true)));
             java.net.Socket plain = new java.net.Socket(server.bindAddress(), server.port());
             java.net.Socket raw = new java.net.Socket(second.bindAddress(), second.port());
             java.net.Socket tls = trusting(issued.caCertificate()).createSocket(
                     raw, "localhost", second.port(), true)) {
            long start = System.nanoTime();
            plain.getOutputStream().write(inOneWrite(offering(99, 99)));
            tls.getOutputStream().write(inOneWrite(offering(99, 99)));

            overTls = untilHungUpOn(tls, raw, start);
            inTheClear = untilHungUpOn(plain, plain, start);
        }
        Duration least = Duration.ofMillis(BrokerChannelHandler.LINGER_MILLIS);
        assertTrue(inTheClear.compareTo(least) >= 0, "hung up on after " + inTheClear);
        assertTrue(overTls.compareTo(least) >= 0, "hung up on after " + overTls);
    }

    private static javax.net.ssl.SSLSocketFactory trusting(Path authority) throws Exception {
        java.security.KeyStore trusted =
                java.security.KeyStore.getInstance(java.security.KeyStore.getDefaultType());
        trusted.load(null, null);
        try (java.io.InputStream in = java.nio.file.Files.newInputStream(authority)) {
            trusted.setCertificateEntry("ca", java.security.cert.CertificateFactory
                    .getInstance("X.509").generateCertificate(in));
        }
        javax.net.ssl.TrustManagerFactory managers = javax.net.ssl.TrustManagerFactory
                .getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trusted);
        javax.net.ssl.SSLContext context = javax.net.ssl.SSLContext.getInstance("TLS");
        context.init(null, managers.getTrustManagers(), null);
        return context.getSocketFactory();
    }

    /**
     * Reads the refusal and the end of the stream, and then writes until the socket under it breaks.
     *
     * <p>The end of the stream says only that the broker has closed its half. Whether it still holds
     * the other can only be found out by sending something, more than once: the first write after a
     * full close is what provokes the reset that the next one reports.
     */
    private static Duration untilHungUpOn(java.net.Socket client, java.net.Socket underneath,
                                          long start) throws Exception {
        client.setSoTimeout(10_000);
        assertTrue(client.getInputStream().readAllBytes().length > 0, "a reason, and then the end");
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                underneath.getOutputStream().write(0);
            } catch (IOException e) {
                return Duration.ofNanos(System.nanoTime() - start);
            }
            Thread.sleep(50);
        }
        throw new AssertionError("still connected 20 seconds after being refused");
    }

    @Test
    @DisplayName("a client that reads no answers is not read from, and loses none when it does")
    void aClientThatDoesNotReadIsNotReadFrom() throws Exception {
        start(VersionRange.SPOKEN);
        byte[] ping = inOneWrite(new Command.Ping());
        int perWrite = 4_096;
        ByteBuffer pings = ByteBuffer.allocate(ping.length * perWrite);
        for (int i = 0; i < perWrite; i++) {
            pings.put(ping);
        }
        // More than every buffer between the two ends holds, and little enough to survive being
        // held in this process if the broker does take it all.
        long most = 48L * 1024 * 1024;

        try (SocketChannel client = SocketChannel.open()) {
            client.setOption(java.net.StandardSocketOptions.SO_RCVBUF, 64 * 1024);
            client.connect(new java.net.InetSocketAddress(server.bindAddress(), server.port()));
            client.configureBlocking(false);

            long sent = 0;
            long lastProgress = System.nanoTime();
            while (sent < most && System.nanoTime() - lastProgress < 2_000_000_000L) {
                if (!pings.hasRemaining()) {
                    pings.rewind();
                }
                int written = client.write(pings);
                sent += written;
                if (written > 0) {
                    lastProgress = System.nanoTime();
                } else {
                    Thread.sleep(5);
                }
            }
            assertTrue(sent < most, "the broker went on reading, and holds an answer to each of "
                    + sent / ping.length + " requests nobody had logged in to make");

            // Reading again is all it takes. Each whole ping is owed one answer, and all of those
            // answers are the same length, which one more ping on its own connection measures.
            long answers = sent / ping.length;
            int answerLength = lengthOfAnAnswerToPing();
            ByteBuffer in = ByteBuffer.allocate(1 << 16);
            long received = 0;
            lastProgress = System.nanoTime();
            while (received < answers * answerLength
                    && System.nanoTime() - lastProgress < 10_000_000_000L) {
                in.clear();
                int read = client.read(in);
                if (read > 0) {
                    received += read;
                    lastProgress = System.nanoTime();
                } else {
                    assertEquals(0, read, "hung up on");
                    Thread.sleep(1);
                }
            }
            assertEquals(answers * answerLength, received);
        }
    }

    private int lengthOfAnAnswerToPing() throws IOException {
        try (java.net.Socket socket = new java.net.Socket(server.bindAddress(), server.port())) {
            socket.getOutputStream().write(inOneWrite(new Command.Ping()));
            return 4 + new java.io.DataInputStream(socket.getInputStream()).readInt();
        }
    }

    @Test
    @DisplayName("a client that is hung up on gives back what it held before its socket goes")
    void aSessionEndsWhenItIsHungUpOn() throws Exception {
        start(VersionRange.SPOKEN);
        try (TestClient broken = open(); TestClient other = open()) {
            assertInstanceOf(Response.Connected.class, broken.send(offering(12, 13)));
            assertInstanceOf(Response.Connected.class, other.send(offering(12, 13)));
            assertInstanceOf(Response.PutAccepted.class, other.send(put("leased")));
            assertInstanceOf(Response.Delivered.class, broken.send(new Command.Get(QUEUE, 0, null)));
            broken.sendWithoutWaiting(new Command.Get(QUEUE, 60_000, null));

            // A whole frame that says nothing any release has said. The client is told, and its
            // socket is held open for a while so that it can read it.
            broken.sendRawBytes(new byte[] {0, 0, 0, 6, 0x7E, 0, 0, 0, 0, 1});
            Response answer = broken.receive().response();
            if (answer instanceof Response.NoMessage) {
                answer = broken.receive().response(); // the Get it left waiting, which is over too
            }
            refusal(answer);

            long asked = System.nanoTime();
            assertInstanceOf(Response.Delivered.class, other.send(new Command.Get(QUEUE, 20_000, null)));
            assertInstanceOf(Response.PutAccepted.class, other.send(put("not for one that is gone")));
            assertInstanceOf(Response.Delivered.class, other.send(new Command.Get(QUEUE, 20_000, null)));
            assertTrue(System.nanoTime() - asked < Duration.ofMillis(
                            BrokerChannelHandler.LINGER_MILLIS).minusMillis(500).toNanos(),
                    "and not once the socket had been closed");
        }
    }

    @Test
    @DisplayName("an authenticator that breaks ends the connection too")
    void aBrokenAuthenticatorIsARefusal() throws Exception {
        AtomicInteger tried = new AtomicInteger();
        start(VersionRange.SPOKEN, new SecurityConfig(credentials -> {
            tried.incrementAndGet();
            throw new IllegalStateException("the user store has gone away");
        }, AccessPolicy.allowEverything(), null, true));

        try (TestClient client = open()) {
            client.sendRawBytes(inOneWrite(offering(12, 13), offering(12, 13), offering(12, 13)));

            refusal(client.receive().response());
            assertTrue(client.isClosedByServer());
        }
        assertEquals(1, tried.get());
    }

    @Test
    @DisplayName("a second handshake on an open session is refused and changes nothing")
    void aSecondConnectLeavesTheSessionAsItWas() throws Exception {
        start(VersionRange.SPOKEN);

        try (TestClient client = open()) {
            assertInstanceOf(Response.Connected.class, client.send(offering(13, 13)));

            assertEquals(ErrorCode.PROTOCOL_ERROR,
                    refusal(client.send(offering(12, 12))).errorCode());
            assertEquals(ErrorCode.PROTOCOL_ERROR,
                    refusal(client.send(offering(99, 99))).errorCode(),
                    "it is a second handshake before it is a bad one");

            // Still connected, and still in version 13: at 12 this answer ends before the field.
            Response.BrokerInfo info = assertInstanceOf(Response.BrokerInfo.class,
                    client.send(new Command.BrokerInfo()));
            assertEquals(12, info.oldestProtocolVersion());
            assertEquals(Protocol.VERSION, info.protocolVersion());
        }
    }
}
