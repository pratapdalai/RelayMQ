package com.relaymq.server.replication;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Collection;

/**
 * A follower's connection to its leader: one socket, one request at a time.
 *
 * <h2>Why a plain socket and not the client library</h2>
 *
 * <p>A follower's needs are a handshake and a loop, on one connection, with nothing pipelined. A
 * blocking socket expresses that in a few lines; the asynchronous client exists for applications
 * with many requests in flight and would be the wrong tool here. It would also make the server
 * module depend on the client module, which depends on the server module for its tests — a cycle
 * the build could not order.
 *
 * <p>Not thread-safe, and deliberately not made so: one {@link FollowerLoop} owns one of these and
 * uses it from one thread. A replication link with concurrent users would interleave frames on a
 * protocol whose answers are matched by order.
 */
final class ReplicationLink implements AutoCloseable {

    private final ReplicationConfig config;
    private final Socket socket;
    private final DataInputStream in;
    private final OutputStream out;
    private final String sessionId;

    private int correlationId;

    private ReplicationLink(ReplicationConfig config, Socket socket, String sessionId)
            throws IOException {
        this.config = config;
        this.socket = socket;
        this.in = new DataInputStream(socket.getInputStream());
        this.out = socket.getOutputStream();
        this.sessionId = sessionId;
    }

    /**
     * Connects to the leader and completes the handshake.
     *
     * <p>Authenticates as an ordinary client, so a replica is subject to the same authentication,
     * authorization and audit as anything else that connects. There is no second door.
     */
    static ReplicationLink connect(ReplicationConfig config, int connectTimeoutMillis,
                                   int readTimeoutMillis) throws IOException {
        return connect(config, config.leaderHost(), config.leaderPort(), connectTimeoutMillis,
                readTimeoutMillis);
    }

    /** Connects to a named broker, which in a cluster is any peer rather than a fixed leader. */
    static ReplicationLink connect(ReplicationConfig config, String host, int port,
                                   int connectTimeoutMillis, int readTimeoutMillis)
            throws IOException {
        Socket socket = config.isLeaderTlsConfigured()
                ? tlsSocket(config)
                : new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), connectTimeoutMillis);
            socket.setSoTimeout(readTimeoutMillis);
            socket.setTcpNoDelay(true);
            if (socket instanceof SSLSocket tls) {
                tls.startHandshake();
            }
        } catch (IOException e) {
            closeQuietly(socket);
            throw e;
        }

        ReplicationLink link = new ReplicationLink(config, socket, "");
        try {
            Response response = link.exchange(new Command.Connect(
                    Protocol.VERSION, "replica:" + config.brokerId(), link.credentials()));
            if (response instanceof Response.Error error) {
                throw new IOException("the leader refused this replica: "
                        + error.errorCode() + ": " + error.message());
            }
            if (!(response instanceof Response.Connected connected)) {
                throw new IOException("the leader answered a handshake with "
                        + response.getClass().getSimpleName());
            }
            return new ReplicationLink(config, socket, connected.sessionId());
        } catch (IOException | RuntimeException e) {
            link.close();
            throw e;
        }
    }

    private Credentials credentials() {
        if (config.replicaUser() == null) {
            return Credentials.anonymous();
        }
        return new Credentials.Password(config.replicaUser(), config.replicaPassword());
    }

    private static Socket tlsSocket(ReplicationConfig config) throws IOException {
        try {
            KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
            trust.load(null, null);
            CertificateFactory certificates = CertificateFactory.getInstance("X.509");
            try (var stream = Files.newInputStream(config.leaderTrustCertificates())) {
                Collection<? extends java.security.cert.Certificate> chain =
                        certificates.generateCertificates(stream);
                int index = 0;
                for (java.security.cert.Certificate certificate : chain) {
                    trust.setCertificateEntry("leader-" + index++, certificate);
                }
                if (index == 0) {
                    throw new IOException(config.leaderTrustCertificates()
                            + " holds no certificates, so nothing would be trusted");
                }
            }
            TrustManagerFactory trustManagers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagers.init(trust);

            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trustManagers.getTrustManagers(), null);
            SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket();
            socket.setEnabledProtocols(
                    com.relaymq.server.security.TlsConfig.PROTOCOLS.toArray(new String[0]));
            if (config.verifyLeaderHostname()) {
                // Without this the certificate is only checked for being signed by the authority,
                // not for naming the host it was served from, and any certificate that authority
                // ever issued would do.
                SSLParameters parameters = socket.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                socket.setSSLParameters(parameters);
            }
            return socket;
        } catch (IOException e) {
            throw e;
        } catch (java.security.GeneralSecurityException e) {
            throw new IOException("could not build the replication TLS context: " + e.getMessage(), e);
        }
    }

    /**
     * Asks the leader for records, and returns whatever it says.
     *
     * <p>{@code lastEpoch} is the epoch this replica holds at {@code fromSequence - 1}. The leader
     * ships nothing until it agrees, which is what stops a replica splicing a superseded leadership's
     * records onto the end of a log that has moved on.
     */
    Response fetch(long fromSequence, long lastEpoch, int maxRecords, long waitMillis)
            throws IOException {
        return exchange(new Command.FetchRecords(
                config.brokerId(), fromSequence, lastEpoch, maxRecords, waitMillis));
    }

    /** Asks this peer for its vote. */
    Response requestVote(long epoch, long lastSequence, long lastEpoch, boolean preVote)
            throws IOException {
        return exchange(new Command.RequestVote(
                config.brokerId(), epoch, lastSequence, lastEpoch, preVote));
    }

    private Response exchange(Command command) throws IOException {
        int correlation = ++correlationId;
        ByteBuf frame = Unpooled.buffer();
        try {
            FrameCodec.encodeCommand(frame, correlation, command);
            byte[] bytes = new byte[frame.readableBytes()];
            frame.readBytes(bytes);
            out.write(bytes);
            out.flush();
        } finally {
            frame.release();
        }

        int length = in.readInt();
        if (length < Protocol.HEADER_BYTES || length > Protocol.MAX_FRAME_BYTES) {
            throw new IOException("the leader declared a frame of " + length + " bytes");
        }
        byte[] payload = new byte[length];
        in.readFully(payload);
        ByteBuf answer = Unpooled.wrappedBuffer(payload);
        try {
            FrameCodec.ResponseEnvelope envelope = FrameCodec.decodeResponse(answer);
            if (envelope.correlationId() != correlation) {
                throw new IOException("the leader answered correlation " + envelope.correlationId()
                        + " to request " + correlation + "; this link is out of step");
            }
            return envelope.response();
        } finally {
            answer.release();
        }
    }

    /** Whether an error means this replica is not allowed to replicate, rather than merely unlucky. */
    static boolean isPermanent(ErrorCode code) {
        return code == ErrorCode.AUTHENTICATION_FAILED
                || code == ErrorCode.NOT_AUTHORIZED
                || code == ErrorCode.TLS_REQUIRED
                || code == ErrorCode.UNSUPPORTED_VERSION;
    }

    String sessionId() {
        return sessionId;
    }

    @Override
    public void close() {
        closeQuietly(socket);
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Closing a socket that is already broken is the ordinary case here.
        }
    }
}
