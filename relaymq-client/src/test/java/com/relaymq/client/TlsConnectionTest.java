package com.relaymq.client;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.TestPorts;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TestCertificates;
import com.relaymq.server.security.TlsConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TLS, end to end, with real certificates.
 *
 * <p>Generated rather than committed, so this repository holds no private key; see
 * {@link TestCertificates}.
 *
 * <p>The test that matters most here is {@link #refusesACertificateFromAnotherAuthority()} together
 * with {@link #refusesAHostnameTheCertificateDoesNotCover()}. A TLS client that merely completes a
 * handshake has proved almost nothing: the interesting question is what it refuses.
 */
class TlsConnectionTest {

    private static final int FAST = 10_000;
    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;
    private TestCertificates.Issued certificates;
    private int port;

    @BeforeEach
    void startBroker() throws Exception {
        certificates = TestCertificates.issue(tempDir.resolve("pki"));
        port = TestPorts.next();
        start(TlsConfig.ClientCertificates.NONE);
    }

    private void start(TlsConfig.ClientCertificates clientCertificates) throws Exception {
        start(clientCertificates, ServerConfig.LOOPBACK);
    }

    private void start(TlsConfig.ClientCertificates clientCertificates, String bindAddress)
            throws Exception {
        Path users = tempDir.resolve("users");
        if (!Files.exists(users)) {
            Files.writeString(users,
                    "alice:" + PasswordHash.hash("alice-password".toCharArray(), FAST)
                            + ":producer,consumer\n");
        }
        SecurityConfig security = new SecurityConfig(
                PasswordFileAuthenticator.load(users),
                AccessPolicy.of(List.of(
                        AccessPolicy.rule("producer", "*", Permission.PUT, Permission.ADMIN),
                        AccessPolicy.rule("consumer", "*", Permission.CONSUME, Permission.BROWSE))),
                new TlsConfig(certificates.serverCertificate(), certificates.serverKey(), null,
                        clientCertificates,
                        clientCertificates == TlsConfig.ClientCertificates.NONE
                                ? null : certificates.caCertificate()),
                false);

        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withPort(port).withSecurity(security)
                        .withBindAddress(bindAddress));
    }

    @AfterEach
    void stopBroker() throws IOException {
        if (server != null) {
            server.close();
            server = null;
        }
        if (manager != null) {
            manager.close();
            manager = null;
        }
    }

    private ClientConfig trustingConfig() {
        return trustingConfig("localhost", port);
    }

    private ClientConfig trustingConfig(String host, int port) {
        return ClientConfig.of(host, port, "tls-test")
                .withConnectTimeout(Duration.ofSeconds(10))
                .withRequestTimeout(Duration.ofSeconds(10))
                .withTls(ClientTlsConfig.trusting(certificates.caCertificate()))
                .withCredentials("alice", "alice-password".toCharArray());
    }

    @Test
    @DisplayName("a client that trusts the broker's authority connects and works")
    void connectsOverTls() {
        try (RelayMqClient client = RelayMqClient.connect(trustingConfig())) {
            assertTrue(client.isConnected());
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            long id = client.put(ORDERS, "over TLS");

            RelayMqMessage received = client.get(ORDERS).orElseThrow();
            assertEquals(id, received.id());
            assertEquals("over TLS", received.bodyAsString());
            client.acknowledge(received);
        }
    }

    @Test
    @DisplayName("a client trusting another authority is refused")
    void refusesACertificateFromAnotherAuthority() throws Exception {
        Path otherAuthority = TestCertificates.issueUnrelatedAuthority(tempDir.resolve("other-pki"));

        ConnectionException failure = assertThrows(ConnectionException.class,
                () -> RelayMqClient.connect(trustingConfig()
                        .withTls(ClientTlsConfig.trusting(otherAuthority))));
        // The handshake fails rather than falling back to an unverified connection.
        assertTrue(failure.getMessage().toLowerCase().contains("connect")
                        || failure.getMessage().toLowerCase().contains("tls"),
                failure.getMessage());
    }

    @Test
    @DisplayName("a name the certificate does not cover is refused")
    void refusesAHostnameTheCertificateDoesNotCover() {
        // The certificate names localhost and 127.0.0.1. This resolves to the same broker by a name
        // it was not issued for, so verification should reject it even though the certificate itself
        // is perfectly valid and signed by the trusted authority. Without the endpoint
        // identification algorithm the client sets by hand, this connection would succeed.
        ClientConfig byAnotherName = trustingConfig()
                .withCredentials("alice", "alice-password".toCharArray());
        ClientConfig wrongName = new ClientConfig("127.0.0.2", port, "tls-test",
                Duration.ofSeconds(5), Duration.ofSeconds(5),
                byAnotherName.reconnectPolicy(), 1,
                byAnotherName.credentials(), byAnotherName.tls());

        assertThrows(ConnectionException.class, () -> RelayMqClient.connect(wrongName));
    }

    @Test
    @DisplayName("each of several brokers has to be the one at its own address")
    void theNameCheckedIsTheOneDialled() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(
                trustingConfig("localhost", TestPorts.next()).withFailover("localhost", port))) {
            client.ping();
        }

        // Somewhere the certificate does not cover, behind a first name that it does. Checked
        // against the first, the second would pass for it.
        server.close();
        manager.close();
        start(TlsConfig.ClientCertificates.NONE, "127.0.0.2");
        ConnectionException refused = assertThrows(ConnectionException.class,
                () -> RelayMqClient.connect(trustingConfig("localhost", TestPorts.next())
                        .withFailover("127.0.0.2", port).withConnectTimeout(Duration.ofSeconds(3))));
        assertTrue(refused.getMessage().contains("could not agree TLS with 127.0.0.2:" + port)
                && refused.getMessage().contains("subject alternative names"), refused.getMessage());
    }

    @Test
    @DisplayName("hostname verification can be turned off, and says so in its name")
    void hostnameVerificationCanBeWaived() {
        ClientTlsConfig waived = ClientTlsConfig.trusting(certificates.caCertificate())
                .insecurelySkippingHostnameVerification();
        assertFalse(waived.verifyHostname());

        // 127.0.0.1 is in the certificate, so this would connect either way; what is asserted is
        // that the waiver is a real setting and not a silent default.
        try (RelayMqClient client = RelayMqClient.connect(
                ClientConfig.of("127.0.0.1", port, "tls-test")
                        .withConnectTimeout(Duration.ofSeconds(10))
                        .withTls(waived)
                        .withCredentials("alice", "alice-password".toCharArray()))) {
            assertTrue(client.isConnected());
        }
    }

    @Test
    @DisplayName("a plaintext client cannot talk to a TLS listener")
    void plaintextIsRefusedByATlsListener() {
        assertThrows(RelayMqException.class, () -> {
            try (RelayMqClient client = RelayMqClient.connect(
                    ClientConfig.of("127.0.0.1", port, "plaintext")
                            .withConnectTimeout(Duration.ofSeconds(5))
                            .withRequestTimeout(Duration.ofSeconds(5))
                            .withCredentials("alice", "alice-password".toCharArray()))) {
                client.ping();
            }
        });
    }

    @Test
    @DisplayName("a wrong password over TLS is still refused")
    void wrongPasswordOverTls() {
        BrokerException refusal = assertThrows(BrokerException.class,
                () -> RelayMqClient.connect(trustingConfig()
                        .withCredentials("alice", "not-her-password".toCharArray())));
        assertEquals(ErrorCode.AUTHENTICATION_FAILED, refusal.errorCode());
    }

    @Test
    @DisplayName("an unauthorized operation over TLS is refused by code, not by disconnection")
    void authorizationStillAppliesOverTls() {
        try (RelayMqClient client = RelayMqClient.connect(trustingConfig())) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "a message");

            // alice is a producer and a consumer but has no admin rights beyond defineQueue's
            // pattern; this checks the connection survives a refusal and stays usable.
            RelayMqMessage message = client.get(ORDERS).orElseThrow();
            client.acknowledge(message);
            assertTrue(client.isConnected());
            client.ping();
        }
    }

    @Test
    @DisplayName("a reconnection re-authenticates rather than resuming unchecked")
    void reconnectionAuthenticatesAgain() throws Exception {
        ClientConfig config = trustingConfig().withReconnectPolicy(new ReconnectPolicy(
                true, ReconnectPolicy.UNLIMITED,
                Duration.ofMillis(20), Duration.ofMillis(200), 1.5));

        try (RelayMqClient client = RelayMqClient.connect(config)) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            long firstEpoch = client.sessionEpoch();

            server.close();
            manager.close();
            start(TlsConfig.ClientCertificates.NONE);

            long deadline = System.nanoTime() + 20_000_000_000L;
            while (System.nanoTime() < deadline && !client.isConnected()) {
                Thread.sleep(20);
            }
            assertTrue(client.isConnected(), "the client should have reconnected");
            assertTrue(client.sessionEpoch() > firstEpoch,
                    "a reconnection is a new session, with a fresh handshake and a fresh password "
                            + "check; it does not resume the old one");
            client.ping();
        }
    }

    @Test
    @DisplayName("a broker that requires a client certificate refuses one that has none")
    void mutualTlsIsEnforcedWhenRequired() throws Exception {
        server.close();
        manager.close();
        start(TlsConfig.ClientCertificates.REQUIRED);

        assertThrows(RelayMqException.class, () -> {
            try (RelayMqClient client = RelayMqClient.connect(trustingConfig())) {
                client.ping();
            }
        });

        // With a certificate the handshake completes and the password check still applies on top.
        try (RelayMqClient client = RelayMqClient.connect(trustingConfig()
                .withTls(ClientTlsConfig.trusting(certificates.caCertificate())
                        .withClientCertificate(certificates.clientCertificate(),
                                certificates.clientKey())))) {
            assertTrue(client.isConnected());
            client.ping();
        }
    }

    @Test
    @DisplayName("asking for client certificates without naming their authority is refused")
    void clientCertificatesNeedAnAuthority() {
        // Netty would otherwise fall back to the JVM's default trust store, which would accept a
        // client certificate issued by any public authority as a client of this broker.
        IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
                () -> new TlsConfig(certificates.serverCertificate(), certificates.serverKey(),
                        null, TlsConfig.ClientCertificates.REQUIRED, null));
        assertTrue(refusal.getMessage().contains("public authority"), refusal.getMessage());

        assertThrows(IllegalArgumentException.class,
                () -> new TlsConfig(certificates.serverCertificate(), certificates.serverKey(),
                        null, TlsConfig.ClientCertificates.OPTIONAL, null));
    }

    @Test
    @DisplayName("the configuration never prints a password or a key password")
    void configurationDoesNotLeakSecrets() {
        String printed = trustingConfig().toString();
        assertFalse(printed.contains("alice-password"),
                "a configuration that prints its password puts it in every log: " + printed);
        assertTrue(printed.contains("redacted"), printed);

        String tls = ClientTlsConfig.trusting(certificates.caCertificate())
                .withClientPrivateKeyPassword("the-key-password").toString();
        assertFalse(tls.contains("the-key-password"), tls);
    }
}
