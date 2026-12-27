package com.relaymq.jms;

import jakarta.jms.Connection;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TopicSubscriber;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Publish and subscribe through the JMS interfaces.
 *
 * <p>Against a real broker, like the rest of the JMS tests, because what a provider gets wrong about
 * topics is where its own naming meets the broker's: which subscription a name composes to, when a
 * non-durable one is removed, and what a second consumer on an unshared subscription is told.
 */
class JmsTopicTest extends JmsTestBase {

    private static final String ORDERS = "orders/eu/new";

    private static Topic topic(Session session, String name) throws JMSException {
        return session.createTopic(name);
    }

    private static void publish(Session session, Topic topic, String body) throws JMSException {
        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage(body));
    }

    private static String textOf(Message message) throws JMSException {
        assertNotNull(message, "a message should have been delivered");
        return ((TextMessage) message).getText();
    }

    // -- the basics --------------------------------------------------------------------------

    @Test
    @DisplayName("a subscriber receives what is published after it subscribed")
    void publishAndSubscribe() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer subscriber = session.createConsumer(orders);

            publish(session, orders, "order-1");

            assertEquals("order-1", textOf(subscriber.receive(5_000)));
        }
    }

    @Test
    @DisplayName("every subscriber gets its own copy")
    void fanOut() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer one = session.createConsumer(orders);
            MessageConsumer two = session.createConsumer(session.createTopic("orders/#"));

            publish(session, orders, "order-1");

            assertEquals("order-1", textOf(one.receive(5_000)));
            assertEquals("order-1", textOf(two.receive(5_000)));
        }
    }

    @Test
    @DisplayName("a publication before anybody subscribed reaches nobody")
    void nothingIsKeptForALaterSubscriber() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            publish(session, orders, "too-early");

            MessageConsumer subscriber = session.createConsumer(orders);
            assertNull(subscriber.receiveNoWait(),
                    "a topic holds nothing, so there was nobody to keep it for");
        }
    }

    @Test
    @DisplayName("a received message says which topic it was published to")
    void destinationIsTheTopic() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            // Subscribed with a wildcard, so the subscription's own name says nothing about which
            // topic this message came from. The broker records it on the copy for exactly this.
            MessageConsumer subscriber = session.createConsumer(session.createTopic("orders/#"));
            publish(session, topic(session, ORDERS), "order-1");

            Message received = subscriber.receive(5_000);
            assertNotNull(received);
            Topic from = (Topic) received.getJMSDestination();
            assertEquals(ORDERS, from.getTopicName());
        }
    }

    @Test
    @DisplayName("a published message is given an id, and it is not a stored message's")
    void publicationsCarryTheirOwnId() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            session.createConsumer(orders);

            TextMessage sent = session.createTextMessage("order-1");
            session.createProducer(orders).send(sent);

            // One send became one stored message here and would become five with five subscribers,
            // so the sent message's id cannot be any of theirs. It is still unique, which is what
            // the specification requires.
            assertNotNull(sent.getJMSMessageID());
            assertTrue(sent.getJMSMessageID().startsWith("ID:pub-"), sent.getJMSMessageID());
        }
    }

    // -- durable subscriptions ---------------------------------------------------------------

    @Test
    @DisplayName("a durable subscription keeps messages while its subscriber is away")
    void durableSubscriptionAccumulates() throws Exception {
        Connection first = openConnection();
        first.setClientID("billing-app");
        first.start();
        try (Session session = first.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            session.createDurableConsumer(orders, "billing").close();
            publish(session, orders, "while-away");
        }
        first.close();

        Connection second = openConnection();
        second.setClientID("billing-app");
        second.start();
        try (Session session = second.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageConsumer back = session.createDurableConsumer(topic(session, ORDERS), "billing");
            assertEquals("while-away", textOf(back.receive(5_000)),
                    "this is the whole point of a durable subscription");
            back.close();
            session.unsubscribe("billing");
        }
    }

    @Test
    @DisplayName("a non-durable subscription is gone when its consumer closes")
    void nonDurableSubscriptionEndsWithItsConsumer() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer subscriber = session.createConsumer(orders);
            subscriber.close();

            publish(session, orders, "after-the-close");

            MessageConsumer fresh = session.createConsumer(orders);
            assertNull(fresh.receiveNoWait(),
                    "the closed subscription did not keep it, and the new one did not exist yet");
        }
    }

    @Test
    @DisplayName("an unshared durable subscription needs a client identifier")
    void durableSubscriptionNeedsAClientId() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);

            // Without one, two applications using the same subscription name would be one
            // subscription and would take each other's messages.
            jakarta.jms.IllegalStateException e = assertThrows(
                    jakarta.jms.IllegalStateException.class,
                    () -> session.createDurableConsumer(orders, "billing"));
            assertTrue(e.getMessage().contains("client identifier"), e.getMessage());
        }
    }

    @Test
    @DisplayName("two clients may use the same durable subscription name without colliding")
    void durableNamesAreScopedByClientId() throws Exception {
        Connection one = openConnection();
        one.setClientID("app-one");
        one.start();
        Connection two = openConnection();
        two.setClientID("app-two");
        two.start();

        try (Session sessionOne = one.createSession(Session.AUTO_ACKNOWLEDGE);
             Session sessionTwo = two.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(sessionOne, ORDERS);
            MessageConsumer first = sessionOne.createDurableConsumer(orders, "billing");
            MessageConsumer second = sessionTwo.createDurableConsumer(
                    topic(sessionTwo, ORDERS), "billing");

            publish(sessionOne, orders, "order-1");

            // Two subscriptions, so two copies: the client id is part of the identity.
            assertEquals("order-1", textOf(first.receive(5_000)));
            assertEquals("order-1", textOf(second.receive(5_000)));

            first.close();
            second.close();
            sessionOne.unsubscribe("billing");
            sessionTwo.unsubscribe("billing");
        }
    }

    @Test
    @DisplayName("unsubscribing is refused while a consumer of this session is still on it")
    void unsubscribeWithAConsumerAttached() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageConsumer subscriber =
                    session.createDurableConsumer(topic(session, ORDERS), "billing");

            jakarta.jms.IllegalStateException e = assertThrows(
                    jakarta.jms.IllegalStateException.class,
                    () -> session.unsubscribe("billing"));
            assertTrue(e.getMessage().contains("close it"), e.getMessage());

            subscriber.close();
            session.unsubscribe("billing");
        }
    }

    @Test
    @DisplayName("unsubscribing something that was never subscribed says so")
    void unsubscribeUnknown() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            assertThrows(JMSException.class, () -> session.unsubscribe("never-existed"));
        }
    }

    @Test
    @DisplayName("a second consumer on an unshared subscription is refused")
    void unsharedSubscriptionAllowsOneConsumer() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer first = session.createDurableConsumer(orders, "billing");

            jakarta.jms.IllegalStateException e = assertThrows(
                    jakarta.jms.IllegalStateException.class,
                    () -> session.createDurableConsumer(orders, "billing"));
            assertTrue(e.getMessage().contains("unshared"), e.getMessage());

            first.close();
            // Released on close, so the name is usable again.
            session.createDurableConsumer(orders, "billing").close();
            session.unsubscribe("billing");
        }
    }

    @Test
    @DisplayName("a shared durable subscription takes two consumers, and splits the messages")
    void sharedDurableSubscription() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer one = session.createSharedDurableConsumer(orders, "shared-billing");
            MessageConsumer two = session.createSharedDurableConsumer(orders, "shared-billing");

            publish(session, orders, "order-1");
            publish(session, orders, "order-2");

            // One subscription with two consumers, so two messages between them rather than two
            // each: sharing is the opposite of fan-out, and it works because a subscription is a
            // queue and a queue already splits between its consumers.
            String first = textOf(one.receive(5_000));
            String second = textOf(two.receive(5_000));
            assertEquals("order-1", first);
            assertEquals("order-2", second);

            one.close();
            two.close();
            session.unsubscribe("shared-billing");
        }
    }

    @Test
    @DisplayName("an unshared and a shared durable subscription of one name are two subscriptions")
    void theKindIsPartOfTheName() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer unshared = session.createDurableConsumer(orders, "billing");
            MessageConsumer shared = session.createSharedDurableConsumer(orders, "billing");

            publish(session, orders, "order-1");

            // The specification makes these two different subscriptions even though the name and the
            // client identifier are the same, so one publication becomes two copies. That falls out
            // of composing the kind into the broker-wide name rather than being enforced anywhere:
            // drop the kind and the second call joins the first subscription instead, which turns a
            // fan-out into a split and hands the message to whichever consumer asks first.
            assertEquals("order-1", textOf(unshared.receive(5_000)));
            assertEquals("order-1", textOf(shared.receive(5_000)));

            unshared.close();
            shared.close();
            session.unsubscribe("billing");
        }
    }

    @Test
    @DisplayName("a shared durable subscription needs no client identifier")
    void sharedDurableWithoutAClientId() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer shared = session.createSharedDurableConsumer(orders, "anon-shared");
            publish(session, orders, "order-1");

            assertEquals("order-1", textOf(shared.receive(5_000)));
            shared.close();
            session.unsubscribe("anon-shared");
        }
    }

    // -- selectors ----------------------------------------------------------------------------

    @Test
    @DisplayName("a subscriber's selector filters what reaches it")
    void selector() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            MessageConsumer big = session.createConsumer(orders, "lines > 10");

            MessageProducer producer = session.createProducer(orders);
            TextMessage small = session.createTextMessage("small");
            small.setIntProperty("lines", 3);
            producer.send(small);
            TextMessage large = session.createTextMessage("large");
            large.setIntProperty("lines", 30);
            producer.send(large);

            assertEquals("large", textOf(big.receive(5_000)));
            assertNull(big.receiveNoWait(), "the one it did not want was never stored for it");
        }
    }

    @Test
    @DisplayName("a subscriber reports the selector it asked for")
    void selectorIsReported() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageConsumer big = session.createConsumer(topic(session, ORDERS), "lines > 10");

            // The broker spent the selector when it routed, so this consumer sends none with its
            // gets -- but it still asked for one, and that is what it is asked about.
            assertEquals("lines > 10", big.getMessageSelector());
            assertNull(session.createConsumer(topic(session, "orders/au")).getMessageSelector());
        }
    }

    @Test
    @DisplayName("a malformed selector fails where the subscriber was created")
    void malformedSelector() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            assertThrows(InvalidSelectorException.class,
                    () -> session.createConsumer(orders, "lines >"));
        }
    }

    @Test
    @DisplayName("an asynchronous listener honours the selector it was created with")
    void listenerHonoursTheSelector() throws Exception {
        // The bug this pins: the listener loop asked the broker for any message rather than for the
        // ones matching, so a MessageListener with a selector was handed everything. It was the one
        // delivery path that ignored its own selector.
        definePersistent("selected");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            jakarta.jms.Queue queue = session.createQueue("selected");
            MessageProducer producer = session.createProducer(queue);
            TextMessage small = session.createTextMessage("small");
            small.setIntProperty("lines", 3);
            producer.send(small);
            TextMessage large = session.createTextMessage("large");
            large.setIntProperty("lines", 30);
            producer.send(large);

            CountDownLatch arrived = new CountDownLatch(1);
            AtomicReference<String> seen = new AtomicReference<>();
            MessageConsumer big = session.createConsumer(queue, "lines > 10");
            big.setMessageListener(message -> {
                try {
                    seen.set(((TextMessage) message).getText());
                } catch (JMSException e) {
                    seen.set("failed: " + e.getMessage());
                }
                arrived.countDown();
            });

            assertTrue(arrived.await(10, TimeUnit.SECONDS), "the listener was never called");
            assertEquals("large", seen.get(),
                    "an asynchronous consumer must not be handed what it filtered out");
        }
    }

    // -- the pre-2.0 interfaces -----------------------------------------------------------------

    @Test
    @DisplayName("the TopicSession interfaces work as the modern ones do")
    void topicSessionInterfaces() throws Exception {
        jakarta.jms.TopicConnection connection = factory.createTopicConnection();
        connection.start();
        try (jakarta.jms.TopicSession session =
                     connection.createTopicSession(false, Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = session.createTopic(ORDERS);
            TopicSubscriber subscriber = session.createSubscriber(orders);
            jakarta.jms.TopicPublisher publisher = session.createPublisher(orders);

            publisher.publish(session.createTextMessage("order-1"));

            assertEquals("order-1", textOf(subscriber.receive(5_000)));
            assertEquals(ORDERS, subscriber.getTopic().getTopicName());
            assertEquals(ORDERS, publisher.getTopic().getTopicName());
            assertFalse(subscriber.getNoLocal());
        } finally {
            connection.close();
        }
    }

    @Test
    @DisplayName("createDurableSubscriber makes the same subscription createDurableConsumer does")
    void durableSubscriberAndConsumerAgree() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            TopicSubscriber subscriber = session.createDurableSubscriber(orders, "billing");
            publish(session, orders, "order-1");
            assertEquals("order-1", textOf(subscriber.receive(5_000)));
            subscriber.close();

            // The same name, so the same subscription: the two calls differ in what they return,
            // not in what they create.
            MessageConsumer consumer = session.createDurableConsumer(orders, "billing");
            publish(session, orders, "order-2");
            assertEquals("order-2", textOf(consumer.receive(5_000)));
            consumer.close();
            session.unsubscribe("billing");
        }
    }

    // -- refusals --------------------------------------------------------------------------------

    @Test
    @DisplayName("noLocal is refused rather than quietly ignored")
    void noLocalIsRefused() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            JMSException e = assertThrows(JMSException.class,
                    () -> session.createDurableConsumer(orders, "billing", null, true));
            assertTrue(e.getMessage().contains("which connection published"), e.getMessage());
        }
    }

    @Test
    @DisplayName("publishing to a wildcard is refused at the send")
    void publishingToAWildcardIsRefused() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            // Creating the destination is fine -- a consumer may subscribe to it. Sending is not.
            Topic wildcard = topic(session, "orders/#");
            MessageProducer producer = session.createProducer(wildcard);

            assertThrows(RuntimeException.class,
                    () -> producer.send(session.createTextMessage("x")));
        }
    }

    @Test
    @DisplayName("a topic name that is not a filter at all is refused when it is created")
    void malformedTopicName() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            assertThrows(com.relaymq.api.topic.TopicException.class,
                    () -> session.createTopic("orders//eu"));
            assertThrows(com.relaymq.api.topic.TopicException.class,
                    () -> session.createTopic("orders/#/new"));
        }
    }

    @Test
    @DisplayName("a subscription name holding the separator this provider uses is refused")
    void separatorInASubscriptionName() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("billing-app");
        connection.start();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Topic orders = topic(session, ORDERS);
            JMSException e = assertThrows(JMSException.class,
                    () -> session.createDurableConsumer(orders, "bill|ing"));
            assertTrue(e.getMessage().contains("client id"), e.getMessage());
        }
    }

    @Test
    @DisplayName("a producer created for one topic cannot send to another")
    void producerIsBoundToItsTopic() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageProducer producer = session.createProducer(topic(session, ORDERS));
            JMSException e = assertThrows(JMSException.class, () -> producer.send(
                    session.createTopic("orders/us/new"), session.createTextMessage("x")));
            assertTrue(e.getMessage().contains("orders/us/new"), e.getMessage());
        }
    }

    // -- transactions ----------------------------------------------------------------------------

    @Test
    @DisplayName("a publication in a transaction reaches nobody until it commits")
    void transactionalPublish() throws Exception {
        Connection connection = startedConnection();
        try (Session consuming = connection.createSession(Session.AUTO_ACKNOWLEDGE);
             Session sending = connection.createSession(true, Session.SESSION_TRANSACTED)) {
            Topic orders = topic(consuming, ORDERS);
            MessageConsumer subscriber = consuming.createConsumer(orders);

            publish(sending, orders, "pending");
            assertNull(subscriber.receiveNoWait(), "it is logged, not delivered");

            sending.commit();
            assertEquals("pending", textOf(subscriber.receive(5_000)));
        }
    }

    @Test
    @DisplayName("a rolled back publication reaches nobody at all")
    void rolledBackPublish() throws Exception {
        Connection connection = startedConnection();
        try (Session consuming = connection.createSession(Session.AUTO_ACKNOWLEDGE);
             Session sending = connection.createSession(true, Session.SESSION_TRANSACTED)) {
            Topic orders = topic(consuming, ORDERS);
            MessageConsumer subscriber = consuming.createConsumer(orders);

            publish(sending, orders, "doomed");
            sending.rollback();

            publish(sending, orders, "kept");
            sending.commit();

            assertEquals("kept", textOf(subscriber.receive(5_000)),
                    "the rolled back publication must not be in front of it");
            assertNull(subscriber.receiveNoWait());
        }
    }
}
