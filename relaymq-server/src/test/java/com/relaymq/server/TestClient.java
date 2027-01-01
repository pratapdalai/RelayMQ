package com.relaymq.server;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

/**
 * A blocking client, just enough to drive the server over a real socket.
 *
 * <p>Deliberately plain: a socket, a length prefix and the shared codec. The integration tests are
 * meant to exercise the server's framing and threading, so the client must not be the sophisticated
 * part — anything clever here could hide a server bug behind it.
 *
 * <p>Sends one command and waits for its answer. Real clients will pipeline, which is what the
 * correlation id is for; {@link #sendWithoutWaiting} exists so a test can check that.
 */
final class TestClient implements AutoCloseable {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private int nextCorrelationId = 1;

    /** The oldest version until the server has answered a Connect, as a real client has it. */
    private FrameCodec codec = FrameCodec.at(Protocol.OLDEST_VERSION);

    private TestClient(Socket socket) throws IOException {
        this.socket = socket;
        this.in = new DataInputStream(socket.getInputStream());
        this.out = new DataOutputStream(socket.getOutputStream());
    }

    static TestClient open(String host, int port) throws IOException {
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), 5_000);
        return over(socket);
    }

    /** Speaks down a socket that is connected already, such as an encrypted one. */
    static TestClient over(Socket socket) throws IOException {
        socket.setSoTimeout(10_000);
        socket.setTcpNoDelay(true);
        return new TestClient(socket);
    }

    /**
     * Gives this client longer to wait for one answer.
     *
     * <p>For the few tests about a broker that deliberately holds a request -- a write waiting for
     * replicas it will not get, for instance -- where the default would time out on the socket
     * before the broker gave its answer, and the test would be measuring the socket.
     */
    void readTimeout(int millis) throws IOException {
        socket.setSoTimeout(millis);
    }

    /** Opens a socket and completes the handshake, which is what most tests want. */
    static TestClient openAndConnect(String host, int port, String clientId) throws IOException {
        TestClient client = TestClient.open(host, port);
        Response response = client.send(
                new Command.Connect(VersionRange.SPOKEN, clientId, Credentials.anonymous()));
        if (!(response instanceof Response.Connected)) {
            client.close();
            throw new IOException("handshake refused: " + response);
        }
        return client;
    }

    /** Sends a command and returns its response. */
    Response send(Command command) throws IOException {
        int correlationId = sendWithoutWaiting(command);
        Received received = receive();
        if (received.correlationId() != correlationId) {
            throw new IOException("expected correlation id " + correlationId
                    + " but the server answered " + received.correlationId());
        }
        return received.response();
    }

    /** Sends without reading the answer, so a test can have several requests outstanding. */
    int sendWithoutWaiting(Command command) throws IOException {
        int correlationId = nextCorrelationId++;
        ByteBuf buffer = Unpooled.buffer();
        try {
            codec.encodeCommand(buffer, correlationId, command);
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            out.write(bytes);
            out.flush();
        } finally {
            buffer.release();
        }
        return correlationId;
    }

    /** Writes bytes straight to the socket, for testing what the server does with rubbish. */
    void sendRawBytes(byte[] bytes) throws IOException {
        out.write(bytes);
        out.flush();
    }

    /** Waits until something has arrived, and leaves it where it is. */
    void awaitAnswerUnread() throws IOException, InterruptedException {
        for (int i = 0; i < 1_000 && in.available() == 0; i++) {
            Thread.sleep(10);
        }
        if (in.available() == 0) {
            throw new IOException("the server has answered nothing");
        }
    }

    record Received(int correlationId, Response response) {
    }

    /** Reads one response frame. */
    Received receive() throws IOException {
        int frameLength = in.readInt();
        if (frameLength < 0 || frameLength > Protocol.MAX_FRAME_BYTES) {
            throw new IOException("server announced an implausible frame of " + frameLength + " bytes");
        }
        byte[] frame = new byte[frameLength];
        in.readFully(frame);
        ByteBuf buffer = Unpooled.wrappedBuffer(frame);
        try {
            FrameCodec.ResponseEnvelope envelope = codec.decodeResponse(buffer);
            if (envelope.response() instanceof Response.Connected connected) {
                codec = FrameCodec.at(connected.protocolVersion());
            }
            return new Received(envelope.correlationId(), envelope.response());
        } finally {
            buffer.release();
        }
    }

    /** Whether the server has closed the connection, which it does after a protocol error. */
    boolean isClosedByServer() {
        try {
            in.readInt();
            return false;
        } catch (EOFException e) {
            return true;
        } catch (java.net.SocketTimeoutException e) {
            // Nothing arrived and nothing closed: the server is still holding the connection open.
            // This used to fall into the case below and count as closed, which made every "the
            // broker hangs up" assertion pass, ten seconds late, against a broker that did not.
            return false;
        } catch (IOException e) {
            // A reset counts as closed: the server hung up, however abruptly.
            return true;
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
