package com.relaymq.jms;

import com.relaymq.client.ClientTlsConfig;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.QueueDefinition;
import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.TestPorts;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.LoginLimit;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TestCertificates;
import com.relaymq.server.security.TlsConfig;
import jakarta.jms.Connection;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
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
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A JMS application against a broker that authenticates.
 *
 * <p>{@code createConnection(user, password)} is the method a JMS application actually calls, and
 * until the broker could check a password it was refused outright. These tests are what make the
 * difference real: the credentials have to reach the broker, be verified, and come back as the
 * exception type the specification has for the purpose.
 */
class JmsSecurityTest {

    private static final int FAST = 10_000;
    private static final String ORDERS = "ORDERS.EU";
    private static final String PAYROLL = "PAYROLL";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;
    private RelayMqConnectionFactory factory;
    private int port;

    @BeforeEach
    void startBroker() throws Exception {
        TestCertificates.Issued certificates = TestCertificates.issue(tempDir.resolve("pki"));
        port = TestPorts.next();

        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "alice:" + PasswordHash.hash("alice-password".toCharArray(), FAST) + ":orders",
                "bob:" + PasswordHash.hash("bob-password".toCharArray(), FAST) + ":",
                ""));

        SecurityConfig security = new SecurityConfig(
                PasswordFileAuthenticator.load(users),
                AccessPolicy.of(List.of(AccessPolicy.rule("orders", "ORDERS.*",
                        Permission.PUT, Permission.CONSUME, Permission.BROWSE, Permission.ADMIN))),
                TlsConfig.of(certificates.serverCertificate(), certificates.serverKey()),
                false)
                // Stopped, so that waiting out a refusal is not something a slow machine does.
                .withLoginLimit(new LoginLimit(LoginLimit.DEFAULT_FAILURES,
                        Clock.fixed(Instant.EPOCH, ZoneOffset.UTC)));

        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withPort(port).withSecurity(security));

        // The queues are defined by an administrator, which is how a real deployment does it.
        try (RelayMqClient admin = RelayMqClient.connect(
                com.relaymq.client.ClientConfig.of("localhost", port, "jms-security-admin")
                        .withTls(ClientTlsConfig.trusting(certificates.caCertificate()))
                        .withCredentials("alice", "alice-password".toCharArray()))) {
            admin.defineQueue(QueueDefinition.persistent(ORDERS));
        }
        manager.defineQueue(new com.relaymq.core.queue.QueueConfig(
                PAYROLL, true, 5, null, Duration.ofSeconds(30)));

        factory = new RelayMqConnectionFactory("localhost", port)
                .withTls(ClientTlsConfig.trusting(certificates.caCertificate()))
                .withRequestTimeout(Duration.ofSeconds(10));
    }

    @AfterEach
    void stopBroker() throws IOException {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    @Test
    @DisplayName("createConnection with a user name and password works")
    void credentialsAtTheCallSite() throws Exception {
        try (Connection connection = factory.createConnection("alice", "alice-password")) {
            connection.start();
            try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
                Queue orders = session.createQueue(ORDERS);
                session.createProducer(orders).send(session.createTextMessage("authenticated"));

                TextMessage received = (TextMessage) session.createConsumer(orders).receive(5_000);
                assertNotNull(received);
                assertEquals("authenticated", received.getText());
            }
        }
    }

    @Test
    @DisplayName("credentials configured on the factory work too")
    void credentialsOnTheFactory() throws Exception {
        RelayMqConnectionFactory configured =
                factory.withCredentials("alice", "alice-password".toCharArray());
        try (Connection connection = configured.createConnection()) {
            connection.start();
            try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
                session.createProducer(session.createQueue(ORDERS))
                        .send(session.createTextMessage("from the factory"));
            }
        }
    }

    @Test
    @DisplayName("a wrong password is a JMSSecurityException")
    void wrongPasswordIsASecurityException() {
        JMSSecurityException refusal = assertThrows(JMSSecurityException.class,
                () -> factory.createConnection("alice", "not-her-password"));
        assertEquals(JmsSupport.CODE_SECURITY, refusal.getErrorCode());
    }

    @Test
    @DisplayName("so is being wrong too often, and it says when to try again")
    void tooManyAttemptsIsASecurityException() {
        for (int i = 0; i < 5; i++) {
            assertThrows(JMSSecurityException.class,
                    () -> factory.createConnection("alice", "not-her-password"));
        }
        JMSSecurityException refusal = assertThrows(JMSSecurityException.class,
                () -> factory.createConnection("alice", "alice-password"));
        assertTrue(refusal.getMessage().contains("try again in 1 second"), refusal.getMessage());
    }

    @Test
    @DisplayName("no credentials at all is a JMSSecurityException")
    void anonymousIsASecurityException() {
        assertThrows(JMSSecurityException.class, factory::createConnection);
    }

    @Test
    @DisplayName("an unauthorized send is a JMSSecurityException, and the session survives it")
    void unauthorizedSendIsASecurityException() throws Exception {
        try (Connection connection = factory.createConnection("alice", "alice-password")) {
            connection.start();
            try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
                MessageProducer toPayroll = session.createProducer(session.createQueue(PAYROLL));

                JMSSecurityException refusal = assertThrows(JMSSecurityException.class,
                        () -> toPayroll.send(session.createTextMessage("not mine to send")));
                assertEquals(JmsSupport.CODE_SECURITY, refusal.getErrorCode());
                assertEquals(0, manager.queueStats(PAYROLL).orElseThrow().depth());

                // A refusal is an answer, not a broken connection: the session keeps working.
                session.createProducer(session.createQueue(ORDERS))
                        .send(session.createTextMessage("this one is mine"));
                assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            }
        }
    }

    @Test
    @DisplayName("an authenticated user with no roles is permitted nothing")
    void authenticatedButUnauthorized() throws Exception {
        try (Connection connection = factory.createConnection("bob", "bob-password")) {
            connection.start();
            try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
                Queue orders = session.createQueue(ORDERS);
                assertThrows(JMSSecurityException.class,
                        () -> session.createProducer(orders)
                                .send(session.createTextMessage("nope")));
                assertThrows(JMSSecurityException.class,
                        () -> session.createConsumer(orders).receiveNoWait());
            }
        }
    }

    @Test
    @DisplayName("the factory never prints the password it was given")
    void factoryDoesNotLeakThePassword() {
        String printed = factory.withCredentials("alice", "alice-password".toCharArray()).toString();
        assertFalse(printed.contains("alice-password"), printed);
        assertTrue(printed.contains("redacted"), printed);
    }
}
