package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.ServedTls;
import com.relaymq.server.security.TestCertificates;
import com.relaymq.server.security.TlsConfig;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A certificate renewed under a broker that goes on running: what each port presents then, and what
 * becomes of a connection made before.
 */
class RenewedCertificateTest {

    @TempDir
    Path tempDir;

    private Path chain;
    private Path key;
    private SSLContext trusting;
    private QueueManager manager;

    @BeforeEach
    void setUp() throws Exception {
        chain = tempDir.resolve("broker.crt");
        key = tempDir.resolve("broker.key");
        install("first");
        // Any certificate will do, since the question is which one is presented.
        trusting = SSLContext.getInstance("TLS");
        trusting.init(null, InsecureTrustManagerFactory.INSTANCE.getTrustManagers(), null);
        manager = QueueManager.open(tempDir.resolve("data"));
    }

    @AfterEach
    void tearDown() throws IOException {
        manager.close();
    }

    private void install(String name) throws Exception {
        Instant now = Instant.now();
        TestCertificates.selfSigned(name, now.minus(Duration.ofDays(1)), now.plus(Duration.ofDays(1)),
                chain, key);
    }

    private SSLSocket connect(int port) throws IOException {
        SSLSocket socket = (SSLSocket) trusting.getSocketFactory().createSocket("127.0.0.1", port);
        socket.setSoTimeout(10_000);
        socket.startHandshake();
        return socket;
    }

    private String presentedOn(int port) throws IOException {
        try (SSLSocket socket = connect(port)) {
            return ((X509Certificate) socket.getSession().getPeerCertificates()[0])
                    .getSubjectX500Principal().getName();
        }
    }

    private void awaitPresented(String name, int port) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!presentedOn(port).equals(name) && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertEquals(name, presentedOn(port));
    }

    @Test
    @DisplayName("every port presents the new certificate by itself, and an open connection is kept")
    void everyPort() throws Exception {
        int adminPort = TestPorts.next();
        try (RelayMqServer server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(SecurityConfig.insecureDevelopment().withTls(TlsConfig.of(chain, key)))
                .withAdmin(AdminConfig.on(adminPort)));
             TestClient before = TestClient.over(connect(server.port()))) {
            for (int port : new int[] {server.port(), server.amqpPort(), adminPort}) {
                assertEquals("CN=first", presentedOn(port));
            }
            assertInstanceOf(Response.Connected.class,
                    before.send(Command.Connect.anonymous(Protocol.VERSION, "before")));

            install("second");
            awaitPresented("CN=second", server.port());
            assertEquals("CN=second", presentedOn(server.amqpPort()));
            assertEquals("CN=second", presentedOn(adminPort));

            assertInstanceOf(Response.Pong.class, before.send(new Command.Ping()));
            try (TestClient after = TestClient.over(connect(server.port()))) {
                assertInstanceOf(Response.Connected.class,
                        after.send(Command.Connect.anonymous(Protocol.VERSION, "after")));
            }
            try (SSLSocket console = connect(adminPort)) {
                assertEquals("TLSv1.3", console.getSession().getProtocol());
                console.getOutputStream().write(("GET / HTTP/1.1\r\nHost: localhost\r\n"
                        + "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                String page = new String(console.getInputStream().readAllBytes(),
                        StandardCharsets.UTF_8);
                assertTrue(page.startsWith("HTTP/1.1 200"), page);
            }
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (isLooking() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertFalse(isLooking(), "a broker that has been closed goes on looking");
    }

    private static boolean isLooking() {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(thread -> thread.getName().equals("relaymq-certificates"));
    }

    @Test
    @DisplayName("a running broker that is asked presents it to the very next connection")
    void askedOverTheWire() throws Exception {
        ServerConfig config = ServerConfig.ephemeral().withSecurity(
                SecurityConfig.insecureDevelopment().withTls(TlsConfig.of(chain, key)));
        // So long between two looks that nothing here is their doing.
        config = new ServerConfig(config.bindAddress(), config.port(), config.amqpPort(),
                config.acceptorThreads(), config.ioThreads(), config.brokerThreads(),
                Duration.ofHours(1), config.prunePeriod(), config.maxFrameBytes(),
                config.maxGetWait(), config.security(), config.replication(), config.metricsPort(),
                config.admin(), config.maxConnections());
        try (RelayMqServer server = RelayMqServer.start(manager, config);
             TestClient admin = TestClient.over(connect(server.port()))) {
            assertInstanceOf(Response.Connected.class,
                    admin.send(Command.Connect.anonymous(Protocol.VERSION, "admin")));
            install("second");
            assertEquals("CN=first", presentedOn(server.port()));
            assertInstanceOf(Response.Ok.class, admin.send(new Command.ReloadSecurity()));
            assertEquals("CN=second", presentedOn(server.port()));
            assertEquals("CN=second", presentedOn(server.amqpPort()));
            assertInstanceOf(Response.Pong.class, admin.send(new Command.Ping()));
        }
    }

    private static Session operator() {
        Session session = new Session();
        session.markConnected("test", new Principal("operator", Set.of("operator")));
        return session;
    }

    @Test
    @DisplayName("reload-security takes a new certificate at once, and says what it did in the audit log")
    void asked() throws Exception {
        Path policy = Files.writeString(tempDir.resolve("policy"), "operator:$broker:admin\n");
        TlsConfig config = TlsConfig.of(chain, key);
        CommandHandler handler = new CommandHandler(manager, new SecurityConfig(
                credentials -> Principal.anonymous(), AccessPolicy.load(policy), config, false));
        handler.presents(new ServedTls(config));

        try (LogLines audit = new LogLines(Audit.LOGGER_NAME)) {
            install("second");
            assertInstanceOf(Response.Ok.class,
                    handler.handle(operator(), new Command.ReloadSecurity()));
            assertEquals(1, audit.with("operation=reload-security",
                    "outcome=no user file, 1 rule(s), certificate renewed, CN=second valid until ")
                    .size(), audit::toString);

            // Each is read whatever became of the other, and the answer says what became of both.
            Files.writeString(policy, "not a rule\n");
            install("third");
            String said = assertInstanceOf(Response.Error.class,
                    handler.handle(operator(), new Command.ReloadSecurity())).message();
            assertTrue(said.startsWith("a security file could not be reloaded, and what was in force"
                    + " from it still is: ") && said.contains("policy:1")
                    && said.contains("; reloaded: certificate renewed, CN=third valid until "), said);
            assertEquals(1, audit.with("operation=reload-security",
                    "outcome=certificate renewed, CN=third valid until ").size(), audit::toString);

            Files.writeString(policy, "operator:$broker:admin\noperator:*:put\n");
            Files.writeString(key, "nonsense");
            Response.Error refused = assertInstanceOf(Response.Error.class,
                    handler.handle(operator(), new Command.ReloadSecurity()));
            assertEquals(ErrorCode.INVALID_ARGUMENT, refused.errorCode());
            assertEquals("the certificate could not be reloaded, and the one that was in use still is:"
                    + " TLS private key file holds no PEM private key: " + key
                    + "; reloaded: no user file, 2 rule(s)", refused.message());
            assertEquals(1, audit.with("operation=reload-security", "outcome=no user file, 2 rule(s)")
                    .size(), audit::toString);
            assertEquals(1, audit.with("refused ",
                    "reason=certificate reload failed: TLS private key file").size(), audit::toString);
        }
    }

    @Test
    @DisplayName("a broker with a certificate and no files of users or rules has something to reload")
    void nothingButACertificate() throws Exception {
        TlsConfig config = TlsConfig.of(chain, key);
        CommandHandler handler = new CommandHandler(manager,
                SecurityConfig.insecureDevelopment().withTls(config));
        assertInstanceOf(Response.Error.class,
                handler.handle(operator(), new Command.ReloadSecurity()));
        handler.presents(new ServedTls(config));
        assertInstanceOf(Response.Ok.class,
                handler.handle(operator(), new Command.ReloadSecurity()));
        Files.delete(chain);
        assertEquals("the certificate could not be reloaded, and the one that was in use still is: TLS"
                        + " certificate chain is not a file: " + chain
                        + "; reloaded: no user file, no policy file",
                assertInstanceOf(Response.Error.class,
                        handler.handle(operator(), new Command.ReloadSecurity())).message());
    }
}
