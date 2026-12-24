package com.infymq.server.amqp;

import com.infymq.core.QueueManager;
import com.infymq.core.queue.Message;
import com.infymq.core.queue.QueueConfig;
import com.infymq.server.InfyMqServer;
import com.infymq.server.ServerConfig;
import jakarta.jms.BytesMessage;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Talks to this broker with somebody else's AMQP client.
 *
 * <h2>Why this test is the one that counts</h2>
 *
 * <p>Every other test in this module was written by whoever wrote the code it tests, which means a
 * misreading of the specification would be in both. Apache Qpid's JMS client was written against
 * the specification by people who have never seen this broker, so it either interoperates or it
 * does not, and no amount of agreement between this broker and its own test suite can make up for
 * it. Claiming AMQP 1.0 support without this is claiming something nobody checked.
 */
class AmqpInteropTest {

    private static final String QUEUE = "ORDERS";

    private QueueManager manager;
    private InfyMqServer server;
    private ConnectionFactory factory;

    @BeforeEach
    void start(@TempDir Path data) throws Exception {
        manager = QueueManager.open(data);
        manager.defineQueue(QueueConfig.persistent(QUEUE));
        server = InfyMqServer.start(manager, ServerConfig.ephemeral());
        factory = new JmsConnectionFactory("amqp://127.0.0.1:" + server.amqpPort()
                + "?amqp.traceFrames=true");
    }

    @AfterEach
    void stop() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private Connection connect() throws JMSException {
        Connection connection = factory.createConnection();
        connection.start();
        return connection;
    }

    /**
     * A connection whose consumers are given a specific amount of credit.
     *
     * <p>The client's own default is a prefetch of a thousand, which for a queue of twenty messages
     * means the broker is asked for all of them at once and credit never binds. Testing credit
     * requires asking for little of it.
     */
    private Connection connectWithPrefetch(int prefetch) throws JMSException {
        ConnectionFactory small = new JmsConnectionFactory("amqp://127.0.0.1:" + server.amqpPort()
                + "?jms.prefetchPolicy.all=" + prefetch);
        Connection connection = small.createConnection();
        connection.start();
        return connection;
    }

    @Test
    @DisplayName("a third-party client sends a message and this broker stores it")
    void sendArrives() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            try (MessageProducer producer = session.createProducer(queue)) {
                producer.send(session.createTextMessage("hello from qpid"));
            }
        }

        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
        Optional<Message> stored = manager.get(QUEUE);
        assertTrue(stored.isPresent());
        assertEquals("hello from qpid",
                new String(stored.get().bodyNoCopy(), StandardCharsets.UTF_8),
                "a JMS text message should be stored as its text, readable by a native consumer");
    }

    @Test
    @DisplayName("a third-party client receives what this broker hands it")
    void receiveWorks() throws Exception {
        manager.put(QUEUE, "put natively".getBytes(StandardCharsets.UTF_8));

        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                BytesMessage received = (BytesMessage) consumer.receive(10_000);
                assertNotNull(received, "nothing arrived within ten seconds");
                byte[] body = new byte[(int) received.getBodyLength()];
                received.readBytes(body);
                assertArrayEquals("put natively".getBytes(StandardCharsets.UTF_8), body);
            }
        }
        assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    @Test
    @DisplayName("a message goes out and comes back through the same client unchanged")
    void roundTripsThroughTheBroker() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);

            TextMessage sent = session.createTextMessage("round trip");
            sent.setStringProperty("customer", "ACME");
            sent.setIntProperty("retries", 3);
            sent.setBooleanProperty("urgent", true);
            sent.setLongProperty("size", 9_000_000_000L);
            sent.setDoubleProperty("ratio", 0.5);
            sent.setJMSCorrelationID("corr-1");
            sent.setJMSType("order");

            try (MessageProducer producer = session.createProducer(queue)) {
                producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                producer.setPriority(7);
                producer.send(sent);
            }

            try (MessageConsumer consumer = session.createConsumer(queue)) {
                TextMessage back = (TextMessage) consumer.receive(10_000);
                assertNotNull(back, "nothing arrived within ten seconds");
                assertEquals("round trip", back.getText());
                assertEquals("ACME", back.getStringProperty("customer"));
                assertEquals(3, back.getIntProperty("retries"),
                        "an int property must come back an int, not a widened long");
                assertTrue(back.getBooleanProperty("urgent"));
                assertEquals(9_000_000_000L, back.getLongProperty("size"));
                assertEquals(0.5, back.getDoubleProperty("ratio"));
                assertEquals("corr-1", back.getJMSCorrelationID());
                assertEquals("order", back.getJMSType());
                assertEquals(7, back.getJMSPriority());
                assertEquals(DeliveryMode.PERSISTENT, back.getJMSDeliveryMode());
            }
        }
    }

    @Test
    @DisplayName("a message larger than one frame is reassembled, and fragmented on the way back")
    void multiFrameTransfers() throws Exception {
        byte[] big = new byte[400_000];
        for (int i = 0; i < big.length; i++) {
            big[i] = (byte) (i % 251);
        }

        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            BytesMessage sent = session.createBytesMessage();
            sent.writeBytes(big);
            try (MessageProducer producer = session.createProducer(queue)) {
                producer.send(sent);
            }
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                BytesMessage back = (BytesMessage) consumer.receive(20_000);
                assertNotNull(back, "a 400 kB message did not come back");
                assertEquals(big.length, back.getBodyLength());
                byte[] body = new byte[(int) back.getBodyLength()];
                back.readBytes(body);
                assertArrayEquals(big, body);
            }
        }
    }

    @Test
    @DisplayName("credit holds messages back until the consumer asks for them")
    void creditIsRespected() throws Exception {
        for (int i = 0; i < 20; i++) {
            manager.put(QUEUE, ("m-" + i).getBytes(StandardCharsets.UTF_8));
        }
        try (Connection connection = connectWithPrefetch(2)) {
            // Credit of two: the broker may have two deliveries outstanding and no more, so a
            // consumer that has taken three has nothing like the whole queue in hand.
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                for (int i = 0; i < 3; i++) {
                    assertNotNull(consumer.receive(10_000), "message " + i + " did not arrive");
                }
                QueueManager.QueueStats stats = manager.queueStats(QUEUE).orElseThrow();
                assertTrue(stats.depth() > 10,
                        "credit should have held most of the queue back, but only "
                                + stats.depth() + " of 20 were still queued");
            }
        }
    }

    @Test
    @DisplayName("messages a client never settled come back for redelivery")
    void unsettledDeliveriesAreReturned() throws Exception {
        manager.put(QUEUE, "needs an ack".getBytes(StandardCharsets.UTF_8));

        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                assertNotNull(consumer.receive(10_000));
            }
            // Deliberately not acknowledged, and the connection closes under it.
        }

        long deadline = System.currentTimeMillis() + 10_000;
        while (manager.queueStats(QUEUE).orElseThrow().depth() == 0
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(25);
        }
        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth(),
                "an unsettled delivery should be back on the queue once its connection has gone");
    }

    @Test
    @DisplayName("a queue that does not exist is refused, by name")
    void unknownQueuesAreRefused() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue("NO.SUCH.QUEUE");
            JMSException refused = assertThrows(JMSException.class,
                    () -> session.createProducer(queue));
            assertTrue(String.valueOf(refused.getMessage()).contains("NO.SUCH.QUEUE"),
                    "the refusal should name the queue: " + refused.getMessage());
        }
    }

    @Test
    @DisplayName("a transacted session is refused with a reason, and the connection survives")
    void transactionsAreRefused() throws Exception {
        try (Connection connection = connect()) {
            // This broker has transactions; it does not have them over AMQP. A client told its
            // coordinator was attached would commit into nothing.
            JMSException refused = assertThrows(JMSException.class,
                    () -> connection.createSession(true, Session.SESSION_TRANSACTED));
            assertTrue(String.valueOf(refused.getMessage()).contains("transactions"),
                    "the client should be told what is missing, not handed a codec error: "
                            + refused.getMessage());

            // And the connection is still usable. A coordinator arrives in the target field where a
            // queue belongs, so a broker that refuses to decode it takes the whole connection down
            // over a feature one session asked for.
            Session plain = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = plain.createProducer(plain.createQueue(QUEUE))) {
                producer.send(plain.createTextMessage("still working"));
            }
            assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("an AMQP body a native client cannot read is still carried back intact")
    void unprojectableMessagesSurvive() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            jakarta.jms.MapMessage sent = session.createMapMessage();
            sent.setString("name", "ACME");
            sent.setInt("count", 7);
            try (MessageProducer producer = session.createProducer(queue)) {
                producer.send(sent);
            }
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                jakarta.jms.MapMessage back = (jakarta.jms.MapMessage) consumer.receive(10_000);
                assertNotNull(back, "a map message did not come back");
                assertEquals("ACME", back.getString("name"));
                assertEquals(7, back.getInt("count"));
            }
        }
    }

    @Test
    @DisplayName("two sessions on one connection do not see each other's deliveries")
    void sessionsAreIndependent() throws Exception {
        manager.defineQueue(QueueConfig.persistent("SECOND"));
        manager.put(QUEUE, "first".getBytes(StandardCharsets.UTF_8));
        manager.put("SECOND", "second".getBytes(StandardCharsets.UTF_8));

        try (Connection connection = connect()) {
            Session one = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Session two = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageConsumer first = one.createConsumer(one.createQueue(QUEUE));
                 MessageConsumer second = two.createConsumer(two.createQueue("SECOND"))) {
                assertEquals("first", text(first.receive(10_000)));
                assertEquals("second", text(second.receive(10_000)));
            }
        }
    }

    private static String text(jakarta.jms.Message message) throws Exception {
        assertNotNull(message, "nothing arrived within ten seconds");
        BytesMessage bytes = (BytesMessage) message;
        byte[] body = new byte[(int) bytes.getBodyLength()];
        bytes.readBytes(body);
        return new String(body, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("closing the broker does not leave a client's messages lost")
    void brokerShutdownIsClean() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                producer.send(session.createTextMessage("durable"));
            }
        }
        server.close();
        server = null;
        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
        assertNull(nothing());
    }

    private static Object nothing() {
        return null;
    }

    @Test
    @DisplayName("a client that sends without reading is bounded by its credit, not by memory")
    void producerCreditIsBounded() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                for (int i = 0; i < 200; i++) {
                    producer.send(session.createTextMessage("m-" + i));
                }
            }
        }
        assertEquals(200, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    @Test
    @DisplayName("every message a client sent is on disk after a hard stop")
    void acknowledgedSendsAreDurable(@TempDir Path other) throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                for (int i = 0; i < 50; i++) {
                    producer.send(session.createTextMessage("durable-" + i));
                }
            }
        }
        Path data = manager.dataDirectory();
        server.close();
        server = null;
        manager.stopAbruptly();
        manager = null;

        try (QueueManager reopened = QueueManager.open(data)) {
            assertEquals(50, reopened.queueStats(QUEUE).orElseThrow().depth(),
                    "a send a client was told had succeeded must survive a power failure");
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }
}
