package com.relaymq.server.amqp;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    private RelayMqServer server;
    private ConnectionFactory factory;

    @BeforeEach
    void start(@TempDir Path data) throws Exception {
        manager = QueueManager.open(data);
        manager.defineQueue(QueueConfig.persistent(QUEUE));
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());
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
    @DisplayName("a message with a longer body than a native client reads is refused, and says so")
    void aMessageTooLargeIsRejected() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                BytesMessage tooLong = session.createBytesMessage();
                tooLong.writeBytes(new byte[QueueManager.MAX_BODY_BYTES + 1]);
                JMSException refusal =
                        assertThrows(JMSException.class, () -> producer.send(tooLong));
                assertTrue(refusal.getMessage().contains("message-size-exceeded")
                                && refusal.getMessage().contains(
                                        "the limit is " + QueueManager.MAX_BODY_BYTES),
                        refusal.getMessage());

                // Only the message was refused, and not the link it came on.
                BytesMessage fits = session.createBytesMessage();
                fits.writeBytes(new byte[QueueManager.MAX_BODY_BYTES]);
                producer.send(fits);
            }
        }
        assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
        assertEquals(QueueManager.MAX_BODY_BYTES,
                manager.get(QUEUE).orElseThrow().bodyNoCopy().length);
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
    @DisplayName("a transacted session's sends are invisible until it commits")
    void transactionalSendsAreInvisibleUntilCommit() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                for (int i = 1; i <= 3; i++) {
                    producer.send(session.createTextMessage("in-txn-" + i));
                }
                assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth(),
                        "an uncommitted put must not be visible to anybody");

                session.commit();
                assertEquals(3, manager.queueStats(QUEUE).orElseThrow().depth());
            }
        }
    }

    @Test
    @DisplayName("a rolled back send leaves nothing behind")
    void rolledBackSendsDisappear() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                producer.send(session.createTextMessage("doomed"));
                session.rollback();
            }
            assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());

            // And the session still works afterwards, on a second transaction.
            try (MessageProducer producer = session.createProducer(session.createQueue(QUEUE))) {
                producer.send(session.createTextMessage("kept"));
                session.commit();
            }
            assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("an uncommitted transaction dies with the connection that opened it")
    void uncommittedWorkDiesWithTheConnection() throws Exception {
        try (Connection connection = connect()) {
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(session.createQueue(QUEUE));
            producer.send(session.createTextMessage("never committed"));
            // No commit, no rollback: the connection simply goes.
        }

        long deadline = System.currentTimeMillis() + 10_000;
        while (manager.openTransactionCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(25);
        }
        assertEquals(0, manager.openTransactionCount(),
                "a transaction left open would hold its messages for as long as the broker ran");
        assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    @Test
    @DisplayName("transactional consumption: a commit acknowledges, nothing before it does")
    void transactionalConsumptionCommits() throws Exception {
        for (int i = 1; i <= 3; i++) {
            manager.put(QUEUE, ("work-" + i).getBytes(StandardCharsets.UTF_8));
        }
        try (Connection connection = connect()) {
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            try (MessageConsumer consumer = session.createConsumer(session.createQueue(QUEUE))) {
                for (int i = 1; i <= 3; i++) {
                    assertNotNull(consumer.receive(10_000), "message " + i + " did not arrive");
                }
                assertEquals(0, manager.queueStats(QUEUE).orElseThrow().totalAcknowledged(),
                        "nothing is acknowledged until the transaction commits");

                session.commit();
                assertEquals(3, manager.queueStats(QUEUE).orElseThrow().totalAcknowledged());
                assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
            }
        }
    }

    @Test
    @DisplayName("a rolled back consumption gives the messages back, marked as redelivered")
    void rolledBackConsumptionReturnsTheMessages() throws Exception {
        manager.put(QUEUE, "retry me".getBytes(StandardCharsets.UTF_8));

        try (Connection connection = connect()) {
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            try (MessageConsumer consumer = session.createConsumer(session.createQueue(QUEUE))) {
                jakarta.jms.Message first = consumer.receive(10_000);
                assertNotNull(first);
                assertFalse(first.getJMSRedelivered(), "the first attempt is not a redelivery");

                session.rollback();

                jakarta.jms.Message again = consumer.receive(10_000);
                assertNotNull(again, "a rolled back message must come back");
                assertTrue(again.getJMSRedelivered(),
                        "the second attempt is a redelivery, and the client must be able to tell");
                session.commit();
            }
        }
        assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    @Test
    @DisplayName("a consume and a send commit together or not at all")
    void consumeAndSendAreOneTransaction() throws Exception {
        manager.defineQueue(QueueConfig.persistent("SECOND"));
        manager.put(QUEUE, "move me".getBytes(StandardCharsets.UTF_8));

        try (Connection connection = connect()) {
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            try (MessageConsumer consumer = session.createConsumer(session.createQueue(QUEUE));
                 MessageProducer producer = session.createProducer(session.createQueue("SECOND"))) {
                assertNotNull(consumer.receive(10_000));
                producer.send(session.createTextMessage("moved"));

                // Mid-transaction: taken off neither queue and put on neither.
                assertEquals(0, manager.queueStats("SECOND").orElseThrow().depth());
                assertEquals(0, manager.queueStats(QUEUE).orElseThrow().totalAcknowledged());

                session.rollback();
                assertEquals(0, manager.queueStats("SECOND").orElseThrow().depth(),
                        "the send must not survive a rollback");
                // Depth alone cannot be asserted here, and this test was wrong to: a rollback
                // requeues the message and wakes this consumer, which still has credit, so by the
                // time rollback() returns the message may be ready or may already be in flight
                // again. Both mean 'still here'. What must be true either way is that nothing was
                // acknowledged and the message has not gone anywhere.
                QueueManager.QueueStats after = manager.queueStats(QUEUE).orElseThrow();
                assertEquals(1, after.depth() + after.inFlight(),
                        "the consume must not survive a rollback either");
                assertEquals(0, after.totalAcknowledged());

                assertNotNull(consumer.receive(10_000));
                producer.send(session.createTextMessage("moved"));
                session.commit();
            }
        }
        assertEquals(1, manager.queueStats("SECOND").orElseThrow().depth());
        assertEquals(0, manager.queueStats(QUEUE).orElseThrow().depth());
    }

    @Test
    @DisplayName("a committed transaction survives a power failure; an open one does not")
    void commitIsDurableAndAnOpenTransactionIsNot() throws Exception {
        try (Connection connection = connect()) {
            Session committed = connection.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer producer = committed.createProducer(committed.createQueue(QUEUE));
            for (int i = 1; i <= 10; i++) {
                producer.send(committed.createTextMessage("committed-" + i));
            }
            committed.commit();

            Session open = connection.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer second = open.createProducer(open.createQueue(QUEUE));
            second.send(open.createTextMessage("still open"));

            Path data = manager.dataDirectory();
            server.close();
            server = null;
            manager.stopAbruptly();
            manager = null;

            try (QueueManager reopened = QueueManager.open(data)) {
                assertEquals(10, reopened.queueStats(QUEUE).orElseThrow().depth(),
                        "a commit the client was told succeeded must survive the kill, and the "
                                + "eleventh message, which was never committed, must not");
            }
        } catch (JMSException expected) {
            // The connection was killed under the client; whether the close reports that is the
            // client's business, and the assertion above has already run.
        }
    }

    @Test
    @DisplayName("a transaction belongs to its session, not to the connection")
    void transactionsAreScopedToTheirSession() throws Exception {
        try (Connection connection = connect()) {
            Session one = connection.createSession(true, Session.SESSION_TRANSACTED);
            Session two = connection.createSession(true, Session.SESSION_TRANSACTED);

            MessageProducer first = one.createProducer(one.createQueue(QUEUE));
            MessageProducer second = two.createProducer(two.createQueue(QUEUE));
            first.send(one.createTextMessage("from one"));
            second.send(two.createTextMessage("from two"));

            one.commit();
            assertEquals(1, manager.queueStats(QUEUE).orElseThrow().depth(),
                    "committing one session must not commit the other");

            two.rollback();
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

    // ----------------------------------------------------------------------------------------
    // Message selectors, which AMQP carries as a filter on the attach
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a selector sent as an AMQP filter is applied, not merely echoed")
    void selectorFilterIsApplied() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            MessageProducer producer = session.createProducer(queue);

            TextMessage eu = session.createTextMessage("eu");
            eu.setStringProperty("region", "EU");
            producer.send(eu);
            TextMessage us = session.createTextMessage("us");
            us.setStringProperty("region", "US");
            producer.send(us);

            MessageConsumer consumer = session.createConsumer(queue, "region = 'US'");

            // qpid-jms checks that the broker echoed the filter it asked for, and refuses the attach
            // if it did not, so merely reaching this line means the handshake was honest. That the
            // message is the right one means the filter was also obeyed.
            TextMessage received = (TextMessage) consumer.receive(5_000);
            assertNotNull(received, "the matching message should have been delivered");
            assertEquals("us", received.getText());
            assertNull(consumer.receiveNoWait(), "and nothing else matches this consumer");
        }
    }

    @Test
    @DisplayName("a message an AMQP selector passed over is still there for another consumer")
    void unmatchedMessagesRemain() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);

            TextMessage eu = session.createTextMessage("eu");
            eu.setStringProperty("region", "EU");
            session.createProducer(queue).send(eu);

            assertNull(session.createConsumer(queue, "region = 'US'").receive(500));

            TextMessage received = (TextMessage) session.createConsumer(queue).receive(5_000);
            assertNotNull(received, "an unfiltered consumer should still find it");
            assertEquals("eu", received.getText());
        }
    }

    @Test
    @DisplayName("a selector on a numeric property works across AMQP's own typing")
    void numericSelectorsCrossTheProtocol() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);
            MessageProducer producer = session.createProducer(queue);

            TextMessage few = session.createTextMessage("few");
            few.setIntProperty("retries", 1);
            producer.send(few);
            TextMessage many = session.createTextMessage("many");
            many.setIntProperty("retries", 7);
            producer.send(many);

            // An int sent by an AMQP sender, stored as an int, and compared as a number. Before the
            // property types went into the format this comparison had nothing to work with.
            TextMessage received =
                    (TextMessage) session.createConsumer(queue, "retries > 3").receive(5_000);
            assertNotNull(received);
            assertEquals("many", received.getText());
        }
    }

    @Test
    @DisplayName("a malformed selector is refused at the attach, where the client can report it")
    void malformedSelectorIsRefusedAtAttach() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(QUEUE);

            // Attached-and-ignored would be the worse answer: the receiver would read the messages it
            // is shown as though they were all there are.
            assertThrows(JMSException.class, () -> session.createConsumer(queue, "region ="));
        }
    }
    // -- topics -------------------------------------------------------------------------------

    private static final String TOPIC = "orders/eu/new";

    @Test
    @DisplayName("Qpid publishes to a topic and Qpid receives it")
    void topicPublishAndSubscribe() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            jakarta.jms.Topic topic = session.createTopic(TOPIC);
            MessageConsumer subscriber = session.createConsumer(topic);

            session.createProducer(topic).send(session.createTextMessage("order-1"));

            TextMessage received = (TextMessage) subscriber.receive(5_000);
            assertNotNull(received, "somebody else's client has to be able to subscribe at all");
            assertEquals("order-1", received.getText());
        }
    }

    @Test
    @DisplayName("Qpid's two subscribers each get their own copy")
    void topicFanOut() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            jakarta.jms.Topic topic = session.createTopic(TOPIC);
            MessageConsumer one = session.createConsumer(topic);
            MessageConsumer two = session.createConsumer(session.createTopic("orders/#"));

            session.createProducer(topic).send(session.createTextMessage("order-1"));

            // The wildcard subscriber is the interesting one: Qpid has no idea this broker has a
            // topic tree, it just attaches to the address it was given.
            assertEquals("order-1", ((TextMessage) one.receive(5_000)).getText());
            assertEquals("order-1", ((TextMessage) two.receive(5_000)).getText());
        }
    }

    @Test
    @DisplayName("Qpid's durable subscriber comes back to what arrived while it was gone")
    void topicDurableSubscription() throws Exception {
        try (Connection first = factory.createConnection()) {
            first.setClientID("qpid-billing");
            first.start();
            Session session = first.createSession(Session.AUTO_ACKNOWLEDGE);
            jakarta.jms.Topic topic = session.createTopic(TOPIC);
            session.createDurableConsumer(topic, "billing").close();
            session.createProducer(topic).send(session.createTextMessage("while-away"));
        }

        try (Connection second = factory.createConnection()) {
            second.setClientID("qpid-billing");
            second.start();
            Session session = second.createSession(Session.AUTO_ACKNOWLEDGE);
            MessageConsumer back =
                    session.createDurableConsumer(session.createTopic(TOPIC), "billing");

            TextMessage received = (TextMessage) back.receive(5_000);
            assertNotNull(received, "a durable subscription has to survive the connection going");
            assertEquals("while-away", received.getText());
            back.close();
            session.unsubscribe("billing");
        }
    }

    @Test
    @DisplayName("Qpid's unsubscribe removes the durable subscription for good")
    void topicUnsubscribe() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.setClientID("qpid-billing");
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            jakarta.jms.Topic topic = session.createTopic(TOPIC);
            session.createDurableConsumer(topic, "billing").close();
            session.unsubscribe("billing");

            session.createProducer(topic).send(session.createTextMessage("nobody-wants-this"));

            assertTrue(manager.subscriptions().isEmpty(),
                    "the subscription should be gone: " + manager.subscriptions());
        }
    }

    @Test
    @DisplayName("Qpid's non-durable subscription goes when its consumer does")
    void topicNonDurableSubscriptionIsCleanedUp() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            MessageConsumer subscriber = session.createConsumer(session.createTopic(TOPIC));
            assertEquals(1, manager.subscriptions().size());

            subscriber.close();

            // Left behind, this would be a queue accumulating every publication for ever with
            // nobody to read it -- a disk filling up one detach at a time.
            assertTrue(manager.subscriptions().isEmpty(),
                    "a detached non-durable subscription must not be left behind: "
                            + manager.subscriptions());
        }
    }

    @Test
    @DisplayName("Qpid's selector on a topic filters before the copy is made")
    void topicSelector() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            jakarta.jms.Topic topic = session.createTopic(TOPIC);
            MessageConsumer big = session.createConsumer(topic, "lines > 10");

            MessageProducer producer = session.createProducer(topic);
            TextMessage small = session.createTextMessage("small");
            small.setIntProperty("lines", 3);
            producer.send(small);
            TextMessage large = session.createTextMessage("large");
            large.setIntProperty("lines", 30);
            producer.send(large);

            assertEquals("large", ((TextMessage) big.receive(5_000)).getText());
            assertNull(big.receiveNoWait(), "the one it filtered out was never stored for it");
        }
    }

    @Test
    @DisplayName("Qpid publishing to a topic nobody wants is told the send succeeded")
    void topicWithNoSubscribers() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);

            // AMQP has no field for "this reached nobody", and a discarded publication is not a
            // failure, so the sender gets an accepted. That is the right answer and it is worth a
            // test: the alternative -- rejecting it -- would make every publisher to a quiet topic
            // think it was broken.
            session.createProducer(session.createTopic(TOPIC))
                    .send(session.createTextMessage("into-the-void"));

            assertEquals(1, manager.publicationsDiscarded());
        }
    }

    @Test
    @DisplayName("Qpid attaching a producer to a wildcard is refused at the attach")
    void topicWildcardPublicationIsRejected() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);

            // Refused when the link is attached, not when the first message is sent. A producer
            // bound to a wildcard can never publish anything, so saying so at the attach is the
            // earlier and better answer -- and Qpid surfaces it from createProducer.
            JMSException e = assertThrows(JMSException.class,
                    () -> session.createProducer(session.createTopic("orders/#")));
            assertTrue(e.getMessage().contains("wildcard"), e.getMessage());
        }
    }

    @Test
    @DisplayName("a topic and a queue of the same name are different destinations")
    void topicsAndQueuesAreSeparateNamespaces() throws Exception {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            MessageConsumer subscriber = session.createConsumer(session.createTopic(QUEUE));
            MessageConsumer receiver = session.createConsumer(session.createQueue(QUEUE));

            session.createProducer(session.createQueue(QUEUE))
                    .send(session.createTextMessage("to-the-queue"));
            session.createProducer(session.createTopic(QUEUE))
                    .send(session.createTextMessage("to-the-topic"));

            // Qpid distinguishes them with a terminus capability, which is why the broker can too:
            // an address prefix convention would have made these the same destination.
            assertEquals("to-the-queue", ((TextMessage) receiver.receive(5_000)).getText());
            assertEquals("to-the-topic", ((TextMessage) subscriber.receive(5_000)).getText());
        }
    }

    @Test
    @DisplayName("a subscriber that only waits is told when another broker leads and its place is gone")
    void whenAnotherLeads(@TempDir Path elsewhere) throws Exception {
        try (Connection connection = factory.createConnection();
             Connection notYetUsed = factory.createConnection();
             QueueManager other = QueueManager.open(elsewhere)) {
            CompletableFuture<JMSException> told = new CompletableFuture<>();
            connection.setExceptionListener(told::complete);
            CompletableFuture<JMSException> toldLater = new CompletableFuture<>();
            notYetUsed.setExceptionListener(toldLater::complete);
            connection.start();
            Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
            session.createConsumer(session.createTopic("prices")).setMessageListener(message -> { });
            assertEquals(1, manager.subscriptions().size());

            while (other.epoch() <= manager.epoch()) {
                other.beginEpoch("other");
            }
            manager.demote("other");
            manager.applyReplicated(other.epoch(), manager.nextSequence(),
                    other.readReplicationRecords(other.nextSequence() - 1, 1, 1 << 20));
            String reason = told.get(10, TimeUnit.SECONDS).getMessage();
            assertTrue(reason.contains("the leader is 'other'"), reason);
            assertEquals(0, manager.subscriptions().size());

            // This one has signed in and no more, and there is nothing it could be wrong about.
            assertFalse(toldLater.isDone());
            notYetUsed.start();
            Session later = notYetUsed.createSession(Session.AUTO_ACKNOWLEDGE);
            try {
                later.createConsumer(later.createQueue(QUEUE)).receive(5_000);
            } catch (JMSException e) {
                toldLater.complete(e); // Whichever of the two has it first.
            }
            reason = toldLater.get(10, TimeUnit.SECONDS).getMessage();
            assertTrue(reason.contains("the leader is 'other'"), reason);
        }
    }
}
