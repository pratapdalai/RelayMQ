package com.relaymq.jms;

import com.relaymq.client.RelayMqMessage;
import jakarta.jms.BytesMessage;
import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.Destination;
import jakarta.jms.InvalidDestinationException;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageNotWriteableException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What an application sends and receives through the JMS interfaces. */
class JmsMessagingTest extends JmsTestBase {

    @Test
    @DisplayName("a text message survives the round trip")
    void textRoundTrip() throws Exception {
        definePersistent("orders");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue orders = session.createQueue("orders");
            session.createProducer(orders).send(session.createTextMessage("order 42"));

            Message received = session.createConsumer(orders).receive(5_000);
            assertNotNull(received, "the message should have been delivered");
            assertEquals("order 42", ((TextMessage) received).getText());
            assertEquals("order 42", received.getBody(String.class));
        }
    }

    @Test
    @DisplayName("a byte body keeps every primitive it was given")
    void bytesRoundTrip() throws Exception {
        definePersistent("blobs");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue blobs = session.createQueue("blobs");

            BytesMessage sent = session.createBytesMessage();
            sent.writeBoolean(true);
            sent.writeInt(7);
            sent.writeLong(-9_000_000_000L);
            sent.writeDouble(2.5);
            sent.writeUTF("tail");
            session.createProducer(blobs).send(sent);

            BytesMessage received = (BytesMessage) session.createConsumer(blobs).receive(5_000);
            assertNotNull(received);
            assertTrue(received.readBoolean());
            assertEquals(7, received.readInt());
            assertEquals(-9_000_000_000L, received.readLong());
            assertEquals(2.5, received.readDouble());
            assertEquals("tail", received.readUTF());
        }
    }

    @Test
    @DisplayName("a message with no body type marker arrives as a byte message")
    void foreignBodyBecomesBytes() throws Exception {
        definePersistent("raw");
        admin.put("raw", "written by the raw client");

        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Message received = session.createConsumer(session.createQueue("raw")).receive(5_000);
            assertNotNull(received);
            assertTrue(received instanceof BytesMessage, "nothing is lost by reading it as bytes");
            byte[] body = received.getBody(byte[].class);
            assertEquals("written by the raw client", new String(body));
        }
    }

    @Test
    @DisplayName("the provider sets the headers it owns")
    void providerSetsHeaders() throws Exception {
        definePersistent("headers");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("headers");
            TextMessage sent = session.createTextMessage("body");

            long before = System.currentTimeMillis();
            MessageProducer producer = session.createProducer(queue);
            producer.send(sent, DeliveryMode.PERSISTENT, 7, 60_000);

            assertTrue(sent.getJMSMessageID().startsWith("ID:"),
                    "the specification requires the ID: prefix, got " + sent.getJMSMessageID());
            assertEquals(7, sent.getJMSPriority());
            assertEquals(DeliveryMode.PERSISTENT, sent.getJMSDeliveryMode());
            assertTrue(sent.getJMSTimestamp() >= before);
            assertTrue(sent.getJMSExpiration() >= before + 60_000);
            assertEquals(queue, sent.getJMSDestination());

            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertEquals(sent.getJMSMessageID(), received.getJMSMessageID(),
                    "the id the sender was given must be the id the receiver sees");
            assertEquals(7, received.getJMSPriority());
            assertEquals(DeliveryMode.PERSISTENT, received.getJMSDeliveryMode());
            assertFalse(received.getJMSRedelivered());
        }
    }

    @Test
    @DisplayName("a time to live too long to count is no expiration in the past, and the message arrives")
    void aVeryLongTimeToLive() throws Exception {
        definePersistent("for-ever");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("for-ever");
            TextMessage sent = session.createTextMessage("body");
            session.createProducer(queue).send(sent, DeliveryMode.PERSISTENT, 4, Long.MAX_VALUE);
            assertEquals(Long.MAX_VALUE, sent.getJMSExpiration());

            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received, "it was accepted, and must not have expired as it arrived");
            assertEquals(Long.MAX_VALUE, received.getJMSExpiration());
        }
    }

    @Test
    @DisplayName("properties and the headers that travel as properties come back")
    void propertiesRoundTrip() throws Exception {
        definePersistent("props");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("props");
            Queue replies = session.createQueue("replies");

            TextMessage sent = session.createTextMessage("body");
            sent.setStringProperty("customer", "acme");
            sent.setIntProperty("attempt", 3);
            sent.setBooleanProperty("urgent", true);
            sent.setJMSCorrelationID("corr-1");
            sent.setJMSType("Order");
            sent.setJMSReplyTo(replies);
            session.createProducer(queue).send(sent);

            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertEquals("acme", received.getStringProperty("customer"));
            assertEquals(3, received.getIntProperty("attempt"));
            assertTrue(received.getBooleanProperty("urgent"));
            assertEquals("corr-1", received.getJMSCorrelationID());
            assertEquals("Order", received.getJMSType());
            assertEquals(replies, received.getJMSReplyTo());

            assertFalse(received.propertyExists(AbstractJmsMessage.PROPERTY_BODY_TYPE),
                    "the provider's own markers must not show up as application properties");
            assertFalse(received.propertyExists("JMSCorrelationID"));
        }
    }

    @Test
    @DisplayName("a reply-to that is a topic comes back as that topic")
    void replyToATopic() throws Exception {
        definePersistent("asking");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("asking");
            Topic replies = session.createTopic("replies/orders");
            MessageProducer producer = session.createProducer(queue);

            TextMessage sent = session.createTextMessage("question");
            sent.setJMSReplyTo(replies);
            producer.send(sent);
            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertEquals(replies, received.getJMSReplyTo());
            assertFalse(received.getPropertyNames().hasMoreElements(),
                    "the provider's own markers must not show up as application properties");

            // Passed on as it is, and from another provider's message, it is the same topic still.
            producer.send(received);
            ForeignTextMessage foreign = new ForeignTextMessage("question");
            foreign.setJMSReplyTo((Topic) () -> "replies/orders");
            producer.send(foreign);

            // What an earlier release reads. It takes JMSReplyTo for the name of a queue, so it has to
            // find none there rather than one that would send its answer to the wrong place.
            for (int i = 0; i < 2; i++) {
                RelayMqMessage wire = admin.get("asking").orElseThrow();
                assertTrue(wire.property("JMSReplyTo").isEmpty(), wire.properties().toString());
                assertEquals("replies/orders",
                        wire.propertyText(AbstractJmsMessage.PROPERTY_REPLY_TO_TOPIC).orElseThrow());
                admin.acknowledge(wire);
            }
        }
    }

    @Test
    @DisplayName("a reply-to that nobody could answer is refused rather than dropped")
    void anUnusableReplyToIsRefused() throws Exception {
        definePersistent("asking");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageProducer producer = session.createProducer(session.createQueue("asking"));
            Destination neither = new Destination() { };
            for (Destination unusable : new Destination[] {(Topic) () -> "a//b", (Topic) () -> null,
                    (Topic) () -> "a#b", session.createTopic("replies/#"),
                    session.createTopic("replies/+/mine"), (Queue) () -> " ", (Queue) () -> null, neither}) {
                TextMessage message = session.createTextMessage("question");
                message.setJMSReplyTo(unusable);
                assertThrows(InvalidDestinationException.class, () -> producer.send(message));
            }
            assertEquals(0, stats("asking").totalEnqueued());
        }
    }

    @Test
    @DisplayName("a time to live too long to add up expires at the end of time and not in the past")
    void aHugeTimeToLiveDoesNotOverflow() throws Exception {
        definePersistent("for-ever");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageProducer producer = session.createProducer(session.createQueue("for-ever"));
            TextMessage sent = session.createTextMessage("body");
            producer.setTimeToLive(Long.MAX_VALUE);
            producer.send(sent);
            assertEquals(Long.MAX_VALUE, sent.getJMSExpiration());
        }
    }

    @Test
    @DisplayName("a received message is read-only until its body is cleared")
    void receivedMessageIsReadOnly() throws Exception {
        definePersistent("readonly");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("readonly");
            session.createProducer(queue).send(session.createTextMessage("original"));

            TextMessage received = (TextMessage) session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertThrows(MessageNotWriteableException.class, () -> received.setText("changed"));
            assertThrows(MessageNotWriteableException.class,
                    () -> received.setStringProperty("new", "value"));

            received.clearBody();
            received.setText("changed");
            assertEquals("changed", received.getText());
        }
    }

    @Test
    @DisplayName("higher priority is delivered first")
    void priorityOrdersDelivery() throws Exception {
        definePersistent("priority");
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("priority");
            MessageProducer producer = session.createProducer(queue);
            producer.send(session.createTextMessage("low"), DeliveryMode.PERSISTENT, 1, 0);
            producer.send(session.createTextMessage("high"), DeliveryMode.PERSISTENT, 9, 0);
            producer.send(session.createTextMessage("middle"), DeliveryMode.PERSISTENT, 5, 0);

            connection.start();
            MessageConsumer consumer = session.createConsumer(queue);
            assertEquals("high", ((TextMessage) consumer.receive(5_000)).getText());
            assertEquals("middle", ((TextMessage) consumer.receive(5_000)).getText());
            assertEquals("low", ((TextMessage) consumer.receive(5_000)).getText());
        }
    }

    @Test
    @DisplayName("a persistent send to a queue that will not keep it is refused")
    void persistentSendToNonPersistentQueueIsRefused() throws Exception {
        defineNonPersistent("volatile-queue");
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("volatile-queue");
            MessageProducer producer = session.createProducer(queue);

            JMSException refusal = assertThrows(JMSException.class,
                    () -> producer.send(session.createTextMessage("important")));
            assertEquals(JmsSupport.CODE_DURABILITY, refusal.getErrorCode());
            assertTrue(refusal.getMessage().contains("non-persistent"), refusal.getMessage());

            // The sender is told, rather than being given a false promise, and nothing was stored.
            assertEquals(0, stats("volatile-queue").depth());
        }
    }

    @Test
    @DisplayName("a non-persistent send to a durable queue is accepted")
    void nonPersistentSendToPersistentQueueIsAccepted() throws Exception {
        definePersistent("durable-queue");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("durable-queue");
            MessageProducer producer = session.createProducer(queue);
            producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
            producer.send(session.createTextMessage("best effort"));

            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received, "being stored more durably than asked for harms nobody");
            assertEquals(DeliveryMode.NON_PERSISTENT, received.getJMSDeliveryMode());
        }
    }

    @Test
    @DisplayName("an empty queue gives nothing, and says so promptly")
    void emptyQueueReturnsNothing() throws Exception {
        definePersistent("empty");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageConsumer consumer = session.createConsumer(session.createQueue("empty"));
            assertNull(consumer.receiveNoWait());

            long start = System.nanoTime();
            assertNull(consumer.receive(300));
            Duration waited = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(waited.toMillis() >= 250,
                    "receive must wait the time it was given, waited " + waited.toMillis() + "ms");
            assertTrue(waited.toMillis() < 4_000,
                    "and must not wait much longer, waited " + waited.toMillis() + "ms");
        }
    }

    @Test
    @DisplayName("nothing is delivered until the connection is started")
    void stoppedConnectionDeliversNothing() throws Exception {
        definePersistent("gated");
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("gated");
            session.createProducer(queue).send(session.createTextMessage("waiting"));

            MessageConsumer consumer = session.createConsumer(queue);
            assertNull(consumer.receiveNoWait(), "a stopped connection delivers nothing");
            assertNull(consumer.receive(300));
            assertEquals(1, stats("gated").depth(), "the message is still on the queue");

            connection.start();
            Message received = consumer.receive(5_000);
            assertNotNull(received, "starting the connection releases delivery");
            assertEquals("waiting", ((TextMessage) received).getText());

            connection.stop();
            session.createProducer(queue).send(session.createTextMessage("held again"));
            assertNull(consumer.receive(300), "stopping holds delivery back again");
        }
    }

    @Test
    @DisplayName("a message from another provider is copied rather than refused")
    void foreignMessageIsCopied() throws Exception {
        definePersistent("foreign");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("foreign");

            ForeignTextMessage foreign = new ForeignTextMessage("from elsewhere");
            foreign.setStringProperty("origin", "another provider");
            session.createProducer(queue).send(foreign);

            assertTrue(foreign.getJMSMessageID().startsWith("ID:"),
                    "the sender's own message must come back with the headers we assigned");

            TextMessage received = (TextMessage) session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertEquals("from elsewhere", received.getText());
            assertEquals("another provider", received.getStringProperty("origin"));
        }
    }

    @Test
    @DisplayName("a password is refused on an unencrypted connection")
    void passwordNeedsEncryption() {
        // The test broker is plaintext, which is the configuration in which sending a password
        // would hand it to anything on the path. The broker refuses rather than verify a credential
        // it has just helped leak.
        JMSSecurityException refusal = assertThrows(JMSSecurityException.class,
                () -> factory.createConnection("admin", "secret"));
        assertTrue(refusal.getMessage().contains("unencrypted connection"), refusal.getMessage());
        assertEquals(JmsSupport.CODE_SECURITY, refusal.getErrorCode());
    }

    @Test
    @DisplayName("a full queue is a ResourceAllocationException, and the session is still good")
    void aFullQueueIsAResourceAllocationException() throws Exception {
        definePersistent("bounded");
        manager.limitQueueDepth(1);
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue bounded = session.createQueue("bounded");
            MessageProducer producer = session.createProducer(bounded);
            producer.send(session.createTextMessage("fills it"));

            // The type the specification has for a provider that is out of something. A framework
            // deciding whether to retry reads the type, and the bare JMSException every other
            // refusal becomes says "do not".
            jakarta.jms.ResourceAllocationException refusal = assertThrows(
                    jakarta.jms.ResourceAllocationException.class,
                    () -> producer.send(session.createTextMessage("one too many")));
            assertEquals(JmsSupport.CODE_RESOURCE, refusal.getErrorCode());
            assertTrue(refusal.getMessage().contains("is full"), refusal.getMessage());
            com.relaymq.client.BrokerException cause = (com.relaymq.client.BrokerException)
                    refusal.getLinkedException();
            assertEquals(com.relaymq.protocol.ErrorCode.QUEUE_FULL, cause.errorCode());
            assertTrue(cause.isResourceLimit(),
                    "the native client's caller should be able to ask the same question");

            // Nothing is broken: once a consumer has made room, the same producer sends again.
            assertEquals("fills it",
                    ((TextMessage) session.createConsumer(bounded).receive(5_000)).getText());
            awaitTrue("the acknowledgement to free the place",
                    () -> stats("bounded").depth() + stats("bounded").inFlight() == 0);
            producer.send(session.createTextMessage("now there is room"));
        }
    }

    @Test
    @DisplayName("a selector is accepted and filters what the consumer receives")
    void selectorsFilterDeliveries() throws Exception {
        definePersistent("orders");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue orders = session.createQueue("orders");
            MessageProducer producer = session.createProducer(orders);

            TextMessage ordinary = session.createTextMessage("ordinary");
            ordinary.setIntProperty("attempt", 1);
            producer.send(ordinary);
            TextMessage retried = session.createTextMessage("retried");
            retried.setIntProperty("attempt", 7);
            producer.send(retried);

            MessageConsumer consumer = session.createConsumer(orders, "attempt > 3");
            assertEquals("attempt > 3", consumer.getMessageSelector());

            Message received = consumer.receive(5_000);
            assertNotNull(received, "the matching message should have been delivered");
            assertEquals("retried", ((TextMessage) received).getText());

            assertNull(consumer.receiveNoWait(),
                    "the message that did not match should not reach this consumer");
            assertNotNull(session.createConsumer(orders).receive(5_000),
                    "but it is still on the queue for a consumer that wants it");
        }
    }

    @Test
    @DisplayName("a malformed selector fails where the consumer is created")
    void malformedSelectorFailsAtCreateConsumer() throws Exception {
        definePersistent("orders");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue orders = session.createQueue("orders");

            // The specification requires this call to fail. A consumer that instead received nothing
            // for ever would be a far harder thing to diagnose than an exception at the point of the
            // mistake, which is why the client parses the selector itself as well as the broker.
            InvalidSelectorException refused = assertThrows(InvalidSelectorException.class,
                    () -> session.createConsumer(orders, "attempt >"));
            assertTrue(refused.getMessage().contains("character"), refused.getMessage());
        }
    }

    @Test
    @DisplayName("a consumer with no selector reports null, not an empty string")
    void noSelectorReportsNull() throws Exception {
        definePersistent("orders");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue orders = session.createQueue("orders");

            assertNull(session.createConsumer(orders).getMessageSelector());
            assertNull(session.createConsumer(orders, "   ").getMessageSelector(),
                    "a blank selector is no selector");
        }
    }

    @Test
    @DisplayName("what the provider cannot do, it refuses with a reason")
    void unsupportedFeaturesExplainThemselves() throws Exception {
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("anything");

            assertRefused(() -> session.createBrowser(queue), "leasing");
            assertRefused(session::createObjectMessage, "deserialisation");
            assertRefused(session::createMapMessage, "BytesMessage");
            assertRefused(session::createTemporaryQueue, "connection");
            // Topics, durable subscriptions and temporary queues used to be on this list. The
            // first two are supported now; a temporary topic still is not, and for the reason a
            // temporary queue is not rather than for anything to do with topics.
            assertRefused(session::createTemporaryTopic, "connection");
            assertRefused(() -> session.createProducer(queue).setDeliveryDelay(1_000), "scheduled");

            assertThrows(jakarta.jms.JMSRuntimeException.class, factory::createContext);
        }
    }

    private static void assertRefused(ThrowingCall call, String expectedInReason) {
        JMSException refusal = assertThrows(JMSException.class, call::run);
        assertEquals(JmsSupport.CODE_UNSUPPORTED, refusal.getErrorCode(),
                "an unsupported feature should carry the unsupported code: " + refusal.getMessage());
        assertTrue(refusal.getMessage().contains(expectedInReason),
                "the refusal should say why; got: " + refusal.getMessage());
    }

    @FunctionalInterface
    private interface ThrowingCall {
        void run() throws Exception;
    }
}
