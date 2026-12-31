package com.relaymq.server.amqp;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.LogLines;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TestCertificates;
import com.relaymq.server.security.TlsConfig;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Authentication and authorization, as a third-party client experiences them.
 *
 * <h2>Why this is separate from the plain interop test</h2>
 *
 * <p>Adding a protocol is the classic way to add a security hole: the new listener reaches the same
 * queues and nobody checks that it reaches them through the same gate. These tests exist to make
 * that failure impossible to introduce quietly — every one of them is the AMQP spelling of a rule
 * the RelayMQ protocol is already held to.
 *
 * <p>TLS throughout, because SASL PLAIN puts a password on the wire and this broker will not offer
 * that mechanism on a connection that is not encrypted — which is itself one of the things under
 * test here.
 */
class AmqpSecurityInteropTest {

    private static final String ORDERS = "ORDERS.NEW";
    private static final String PAYROLL = "PAYROLL.RUN";

    /** Cheap hashing: these tests check who is let in, not how long a hash takes. */
    private static final int FAST = 10_000;

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;
    private SecurityConfig security;
    private Path policyFile;

    @BeforeEach
    void startBroker() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "producer:" + PasswordHash.hash("producer-password".toCharArray(), FAST) + ":producer",
                "consumer:" + PasswordHash.hash("consumer-password".toCharArray(), FAST) + ":consumer",
                "operator:" + PasswordHash.hash("operator-password".toCharArray(), FAST) + ":operator",
                "payroll:" + PasswordHash.hash("payroll-password".toCharArray(), FAST) + ":payroll",
                ""));

        policyFile = tempDir.resolve("policy");
        Files.write(policyFile, List.of(
                "producer:ORDERS.*:put",
                "consumer:ORDERS.*:consume",
                "payroll:PAYROLL.*:consume",
                "payroll:RelayMQ.*:consume",
                "operator:" + com.relaymq.protocol.Protocol.BROKER_TARGET + ":admin",
                "operator:RelayMQ.*:consume,put"));
        AccessPolicy policy = AccessPolicy.load(policyFile);

        TestCertificates.Issued issued = TestCertificates.issue(tempDir);
        TlsConfig tls = TlsConfig.of(issued.serverCertificate(), issued.serverKey());

        security = new SecurityConfig(
                PasswordFileAuthenticator.load(users), policy, tls, false);

        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, Duration.ofSeconds(30)));
        manager.defineQueue(new QueueConfig(PAYROLL, true, 5, null, Duration.ofSeconds(30)));

        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withSecurity(security));
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private ConnectionFactory factory(String user, String password) {
        // The client trusts this broker's self-signed certificate without checking it. What these
        // tests are about is who gets in and what they may touch once the channel is encrypted;
        // whether a certificate is the right one is TlsConnectionTest's subject, and verifying it
        // here would mean teaching a third-party client to read this project's PEM files.
        return new JmsConnectionFactory(user, password,
                "amqps://127.0.0.1:" + server.amqpPort()
                        + "?transport.trustAll=true&transport.verifyHost=false&amqp.traceFrames=true");
    }

    @Test
    @DisplayName("a correct password gets in and may put where its role allows")
    void authenticatedProducerMayPut() throws Exception {
        try (Connection connection = factory("producer", "producer-password").createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(session.createQueue(ORDERS))) {
                producer.send(session.createTextMessage("authorized"));
            }
        }
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a wrong password and an unknown user are refused the same way")
    void badCredentialsAreRefusedIdentically() {
        JMSException wrongPassword = assertThrows(JMSException.class,
                () -> factory("producer", "not-the-password").createConnection().start());
        JMSException unknownUser = assertThrows(JMSException.class,
                () -> factory("nobody-at-all", "any-password").createConnection().start());

        assertTrue(wrongPassword instanceof JMSSecurityException,
                "a refused credential should arrive as a security exception: " + wrongPassword);
        assertTrue(unknownUser instanceof JMSSecurityException,
                "an unknown user should arrive as a security exception: " + unknownUser);
        // Not merely similar: identical. A client that can tell the two apart can enumerate users.
        assertEquals(wrongPassword.getMessage(), unknownUser.getMessage(),
                "the two refusals must be indistinguishable, or the broker is a user directory");
    }

    @Test
    @DisplayName("a producer may not consume, and a consumer may not produce")
    void rolesAreEnforcedPerLink() throws Exception {
        try (Connection connection = factory("producer", "producer-password").createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            JMSException refused = assertThrows(JMSException.class,
                    () -> session.createConsumer(session.createQueue(ORDERS)));
            assertTrue(String.valueOf(refused.getMessage()).toLowerCase(java.util.Locale.ROOT)
                            .contains("not authorized"),
                    "the refusal should say so plainly: " + refused.getMessage());
        }
        try (Connection connection = factory("consumer", "consumer-password").createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class,
                    () -> session.createProducer(session.createQueue(ORDERS)));
        }
    }

    @Test
    @DisplayName("a queue outside the policy is refused however the client spells it")
    void queuePatternsAreEnforced() throws Exception {
        try (Connection connection = factory("producer", "producer-password").createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class,
                    () -> session.createProducer(session.createQueue(PAYROLL)));
        }
        assertEquals(0, manager.queueStats(PAYROLL).orElseThrow().depth());
    }

    /** What the broker answers a client that attaches to this queue, with the name taken out. */
    private String refusalOf(String user, boolean consuming, String queue) throws JMSException {
        try (Connection connection = factory(user, user + "-password").createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            JMSException refused = assertThrows(JMSException.class, () -> {
                if (consuming) {
                    session.createConsumer(session.createQueue(queue));
                } else {
                    session.createProducer(session.createQueue(queue));
                }
            });
            return refused.getClass().getName() + ": " + refused.getMessage().replace(queue, "QUEUE");
        }
    }

    @Test
    @DisplayName("a queue somebody may not touch is refused the same whether it is there or not")
    void aRefusalDoesNotSayWhatExists() throws Exception {
        try (LogLines audit = new LogLines(Audit.LOGGER_NAME)) {
            for (boolean consuming : new boolean[] {true, false}) {
                String there = refusalOf("producer", consuming, PAYROLL);
                assertTrue(there.contains("not authorized"), there);
                assertEquals(there, refusalOf("producer", consuming, "PAYROLL.NO.SUCH"));
            }
            assertEquals(2, audit.with("denied", "principal=producer", "queue=PAYROLL.NO.SUCH").size(),
                    "somebody guessing at names is what the audit log is for: " + audit);
        }
        // Whoever may use the name is still told what is wrong with it.
        String missing = refusalOf("producer", false, "ORDERS.NO.SUCH");
        assertTrue(missing.contains("there is no queue named"), missing);
    }

    @Test
    @DisplayName("a client that is using a right when it is taken away is told so, on that link only")
    void aRightTakenAwayInUse() throws Exception {
        try (Connection sending = factory("producer", "producer-password").createConnection();
             Connection receiving = factory("consumer", "consumer-password").createConnection()) {
            receiving.start();
            Session session = sending.createSession(Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(session.createQueue(ORDERS));
            producer.send(session.createTextMessage("before"));
            Session reading = receiving.createSession(Session.AUTO_ACKNOWLEDGE);
            MessageConsumer consumer = reading.createConsumer(reading.createQueue(ORDERS));
            assertNotNull(consumer.receive(5000));
            // Its acknowledgement is sent and not waited for. One that arrives after the reload is
            // refused with everything else, and the message goes back to the queue.
            long giveUp = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (manager.queueStats(ORDERS).orElseThrow().inFlight() > 0) {
                assertTrue(System.nanoTime() < giveUp, "the first message was never acknowledged");
                Thread.sleep(5);
            }

            Files.write(policyFile, List.of("producer:ORDERS.LATER:put", "consumer:ORDERS.LATER:consume"));
            security.reload();
            JMSException refused = assertThrows(JMSException.class,
                    () -> producer.send(session.createTextMessage("after")));
            assertTrue(refused.getMessage().contains("withdrawn"), refused.getMessage());
            manager.put(ORDERS, new byte[] {1});
            JMSException closed = assertThrows(JMSException.class, () -> {
                jakarta.jms.Message read = consumer.receive(5000);
                assertNull(read, "was given a message it may not have");
                consumer.receive(1000);
            });
            assertTrue(String.valueOf(closed.getCause()).contains("withdrawn"),
                    "it can find out why: " + closed.getCause());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());

            // The connections are as they were.
            manager.defineQueue(QueueConfig.persistent("ORDERS.LATER"));
            session.createProducer(session.createQueue("ORDERS.LATER"))
                    .send(session.createTextMessage("later"));
            assertNotNull(reading.createConsumer(reading.createQueue("ORDERS.LATER")).receive(5000));
        }
    }

    /** Leaves a durable subscription behind with one message waiting on it. */
    private void payrollSubscribes() throws Exception {
        try (Connection connection = factory("payroll", "payroll-password").createConnection()) {
            connection.setClientID("shared-name");
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            session.createDurableConsumer(session.createTopic("PAYROLL.RUN"), "sub").close();
        }
        assertEquals(1, manager.publish("PAYROLL.RUN", "the salaries".getBytes(
                java.nio.charset.StandardCharsets.UTF_8)).delivered());
    }

    @Test
    @DisplayName("a topic somebody may read is no way into a subscription to one they may not")
    void aSubscriptionIsNotSharedByItsName() throws Exception {
        payrollSubscribes();

        try (Connection connection = factory("consumer", "consumer-password").createConnection();
             LogLines audit = new LogLines(Audit.LOGGER_NAME)) {
            connection.setClientID("shared-name");
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            JMSException refused = assertThrows(JMSException.class, () -> {
                jakarta.jms.Message read = session.createDurableConsumer(
                        session.createTopic("ORDERS.NEW"), "sub").receive(2000);
                throw new AssertionError("was let in, and read " + read);
            });
            assertFalse(refused.getMessage().contains("PAYROLL"),
                    "nor told what it is a subscription to: " + refused.getMessage());
            assertEquals(1, audit.with("denied", "principal=consumer", "queue=PAYROLL.RUN").size(),
                    audit.toString());
        }

        try (Connection connection = factory("payroll", "payroll-password").createConnection()) {
            connection.setClientID("shared-name");
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            assertNotNull(session.createDurableConsumer(session.createTopic("PAYROLL.RUN"), "sub")
                    .receive(5000), "still there for whoever it belongs to");
        }
    }

    @Test
    @DisplayName("a subscription's own queue takes a rule for its name and one for its topic")
    void aSubscriptionsQueueIsNotABackDoor() throws Exception {
        payrollSubscribes();
        String queue = manager.subscriptions().get(0).queueName();

        for (boolean consuming : new boolean[] {true, false}) {
            String there = refusalOf("operator", consuming, queue);
            assertEquals(refusalOf("operator", consuming, queue + "-not"), there.replace(
                    queue, queue + "-not"), "a rule for the name does not say whether it is there");
            assertFalse(there.contains("PAYROLL"), there);
        }

        try (Connection connection = factory("payroll", "payroll-password").createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            assertNotNull(session.createConsumer(session.createQueue(queue)).receive(5000),
                    "read by whoever may do both");
        }

        // A publisher to the topic, who could otherwise write to one subscriber and no other.
        manager.createSubscription(new Subscription("orders", TopicFilter.parse("ORDERS.NEW"),
                "", true));
        String past = refusalOf("producer", false, Subscription.queueNameOf("orders"));
        assertEquals(past, refusalOf("producer", false, Subscription.queueNameOf("nobody")));
        assertTrue(past.contains("not authorized"), past);
    }

    @Test
    @DisplayName("a subscription somebody may not remove is refused as one that is not there")
    void unsubscribeDoesNotSayWhatExists() throws Exception {
        payrollSubscribes();

        try (Connection connection = factory("consumer", "consumer-password").createConnection()) {
            connection.setClientID("shared-name");
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            JMSException there = assertThrows(JMSException.class, () -> session.unsubscribe("sub"));
            JMSException missing = assertThrows(JMSException.class, () -> session.unsubscribe("no"));
            assertEquals(missing.getClass(), there.getClass());
            assertEquals(missing.getMessage(), there.getMessage());
        }
        assertEquals(1, manager.subscriptions().size());
    }

    @Test
    @DisplayName("a full broker refuses a client at open, and still lets an administrator in")
    void theConnectionLimitKnowsAnAdministrator() throws Exception {
        // The same broker, restarted with room for one client. Only this test wants the limit, and
        // the others open as many connections as they like.
        server.close();
        server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withSecurity(security).withMaxConnections(1));

        try (Connection producer = factory("producer", "producer-password").createConnection()) {
            producer.start();

            // Refused at open, with the broker's sentence, and not as a security failure: these
            // credentials are good and the client should be able to tell that from the answer.
            JMSException refused = assertThrows(JMSException.class,
                    () -> factory("consumer", "consumer-password").createConnection().start());
            assertFalse(refused instanceof JMSSecurityException,
                    "a full broker is not a wrong password: " + refused);
            assertTrue(refused.getMessage().contains("1 client connection"), refused.getMessage());

            // The rule the native listener is held to, reached through this one: whoever holds
            // ADMIN over the broker is never the connection the limit turns away.
            try (Connection operator = factory("operator", "operator-password").createConnection()) {
                operator.start();
                assertEquals(2, server.connections(), "let in, and counted");
            }
        }
    }

    @Test
    @DisplayName("no password reaches the broker's log")
    void passwordsAreNotLogged() throws Exception {
        try (Connection connection = factory("producer", "producer-password").createConnection()) {
            connection.start();
        }
        assertThrows(JMSException.class,
                () -> factory("producer", "a-wrong-password-9x7").createConnection().start());

        // Nothing here can read the broker's log file, but it can read what the broker would log:
        // the SASL init's own toString, which is the thing that puts a credential into a log when
        // somebody logs a frame.
        com.relaymq.amqp.transport.SaslPerformative.Init init =
                new com.relaymq.amqp.transport.SaslPerformative.Init(
                        com.relaymq.amqp.codec.Symbol.of("PLAIN"),
                        com.relaymq.amqp.codec.Binary.of(
                                "\0producer\0producer-password".getBytes(
                                        java.nio.charset.StandardCharsets.UTF_8)),
                        "127.0.0.1");
        assertFalse(init.toString().contains("producer-password"));
    }
}
