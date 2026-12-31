package com.relaymq.jms;

import com.relaymq.client.PutOptions;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What does not stop a listener, and what a session keeps of the messages it failed on. */
class JmsListenerFailureTest extends JmsTestBase {

    private static final String QUEUE = "listened";

    private static PutOptions carrying(String property, String value) {
        return PutOptions.defaults().withProperty(property, value);
    }

    /** One message for each thing a sender can say that names no destination. */
    private void putWhatCannotBeRead() {
        admin.put(QUEUE, "topic".getBytes(), carrying("RELAYMQ_Topic", "a//b"));
        admin.put(QUEUE, "empty topic".getBytes(), carrying("RELAYMQ_Topic", ""));
        admin.put(QUEUE, "reply-to".getBytes(), carrying("JMSReplyTo", " "));
        admin.put(QUEUE, "reply-to topic".getBytes(),
                carrying(AbstractJmsMessage.PROPERTY_REPLY_TO_TOPIC, "a//b"));
        admin.put(QUEUE, "reply-to every topic".getBytes(),
                carrying(AbstractJmsMessage.PROPERTY_REPLY_TO_TOPIC, "replies/#"));
    }

    @Test
    @DisplayName("a message with a destination that is none is delivered like any other")
    void whatCannotBeReadStopsNoListener() throws Exception {
        definePersistent(QUEUE);
        Connection connection = startedConnection();
        List<JMSException> reported = new CopyOnWriteArrayList<>();
        connection.setExceptionListener(reported::add);
        putWhatCannotBeRead();

        List<Message> received = new CopyOnWriteArrayList<>();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        session.createConsumer(session.createQueue(QUEUE)).setMessageListener(received::add);

        awaitTrue("all five to be delivered", () -> received.size() == 5);
        for (Message message : received) {
            assertEquals(new RelayMqQueue(QUEUE), message.getJMSDestination());
            assertNull(message.getJMSReplyTo());
        }
        awaitTrue("all five to be settled", () -> stats(QUEUE).outstanding() == 0);
        assertEquals(List.of(), reported);
    }

    @Test
    @DisplayName("nor does it fail the receive that gets it")
    void whatCannotBeReadIsReceived() throws Exception {
        definePersistent(QUEUE);
        Connection connection = startedConnection();
        putWhatCannotBeRead();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = session.createConsumer(session.createQueue(QUEUE));
        for (int i = 0; i < 5; i++) {
            assertNotNull(consumer.receive(5_000));
        }
        assertEquals(0, stats(QUEUE).outstanding());
    }

    @Test
    @DisplayName("an Error from a listener is reported, and the listener gets the next message")
    void anErrorDoesNotEndTheListener() throws Exception {
        definePersistent(QUEUE);
        Connection connection = startedConnection();
        Error thrown = new NoClassDefFoundError("something the application lacks");
        List<JMSException> reported = new CopyOnWriteArrayList<>();
        connection.setExceptionListener(e -> {
            reported.add(e);
            throw new AssertionError("and an exception listener that is no better");
        });

        List<String> handled = new CopyOnWriteArrayList<>();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        session.createConsumer(session.createQueue(QUEUE)).setMessageListener(message -> {
            String text = text(message);
            if (text.equals("one")) {
                throw thrown;
            }
            handled.add(text);
        });
        session.createProducer(session.createQueue(QUEUE)).send(session.createTextMessage("one"));
        session.createProducer(session.createQueue(QUEUE)).send(session.createTextMessage("two"));

        awaitTrue("the next message", () -> handled.equals(List.of("two")));
        assertEquals(1, reported.size());
        assertSame(thrown, reported.get(0).getCause());
        awaitTrue("only the failed one to be left", () -> stats(QUEUE).outstanding() == 1);
        assertEquals(1, stats(QUEUE).inFlight(), "left to its lease, as for any other failure");
    }

    @Test
    @DisplayName("a failure of the provider's own is reported, and the delivery thread goes on")
    void anUnexpectedFailureIsReported() throws Exception {
        definePersistent(QUEUE);
        Connection connection = startedConnection();
        List<JMSException> reported = new CopyOnWriteArrayList<>();
        connection.setExceptionListener(reported::add);
        RelayMqSession session =
                (RelayMqSession) connection.createSession(Session.AUTO_ACKNOWLEDGE);
        Queue queue = session.createQueue(QUEUE);

        // Made past the check createConsumer makes, so that every pass fails with an exception the
        // loop has no name for.
        MessageConsumer broken = new RelayMqMessageConsumer(session, queue, QUEUE, "not ( a selector");
        broken.setMessageListener(message -> { });

        awaitTrue("a second pass to have been made", () -> reported.size() >= 2);
        assertInstanceOf(RuntimeException.class, reported.get(0).getCause());
        broken.close();
    }

    @Test
    @DisplayName("a listener that leaves its thread interrupted gets the next message all the same")
    void anInterruptIsNotCarriedOver() throws Exception {
        definePersistent(QUEUE);
        Connection connection = startedConnection();
        AtomicInteger calls = new AtomicInteger();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        session.createConsumer(session.createQueue(QUEUE)).setMessageListener(message -> {
            calls.incrementAndGet();
            Thread.currentThread().interrupt();
        });
        admin.put(QUEUE, "one");
        admin.put(QUEUE, "two");

        awaitTrue("both to be settled", () -> stats(QUEUE).outstanding() == 0);
        assertEquals(2, calls.get());
    }

    @Test
    @DisplayName("a session keeps nothing of a message its listener failed on, however often")
    void aFailedMessageIsNotKept() throws Exception {
        defineWithShortLease(QUEUE, Duration.ofMillis(200));
        Connection connection = startedConnection();
        RelayMqSession session =
                (RelayMqSession) connection.createSession(Session.AUTO_ACKNOWLEDGE);
        CountDownLatch attempts = new CountDownLatch(3);
        session.createConsumer(session.createQueue(QUEUE)).setMessageListener(message -> {
            attempts.countDown();
            throw new RuntimeException("this listener cannot handle it");
        });
        admin.put(QUEUE, "poison");

        assertTrue(attempts.await(20, TimeUnit.SECONDS));
        awaitTrue("nothing to be kept between deliveries", () -> session.remembered() == 0);
    }

    @Test
    @DisplayName("a session that must be able to acknowledge a failed message keeps it once")
    void aFailedMessageIsKeptOnceUntilAcknowledged() throws Exception {
        defineWithShortLease(QUEUE, Duration.ofMillis(200));
        Connection connection = startedConnection();
        RelayMqSession session =
                (RelayMqSession) connection.createSession(Session.CLIENT_ACKNOWLEDGE);
        MessageConsumer consumer = session.createConsumer(session.createQueue(QUEUE));
        CountDownLatch attempts = new CountDownLatch(4);
        consumer.setMessageListener(message -> {
            attempts.countDown();
            throw new RuntimeException("this listener cannot handle it");
        });
        admin.put(QUEUE, "poison");

        assertTrue(attempts.await(20, TimeUnit.SECONDS));
        assertTrue(session.remembered() <= 2,
                "the message, and that it failed; not once for each delivery: " + session.remembered());
        consumer.close();

        try {
            session.recover();
        } catch (JMSException e) {
            // Its lease may have run out by now, which recover() says and which is not at issue.
        }
        assertEquals(0, session.remembered());
    }

    @Test
    @DisplayName("closing leaves a message a listener failed on to its lease, and no other")
    void closingLeavesWhatFailedAlone() throws Exception {
        definePersistent(QUEUE);
        Connection connection = startedConnection();
        RelayMqSession session =
                (RelayMqSession) connection.createSession(Session.CLIENT_ACKNOWLEDGE);
        CountDownLatch attempts = new CountDownLatch(2);
        session.createConsumer(session.createQueue(QUEUE)).setMessageListener(message -> {
            attempts.countDown();
            if (text(message).equals("bad")) {
                throw new RuntimeException("this listener cannot handle it");
            }
        });
        session.createProducer(session.createQueue(QUEUE)).send(session.createTextMessage("bad"));
        session.createProducer(session.createQueue(QUEUE)).send(session.createTextMessage("good"));
        assertTrue(attempts.await(15, TimeUnit.SECONDS));

        session.close();
        assertEquals(0, session.remembered());
        assertEquals("good", admin.get(QUEUE).orElseThrow().bodyAsString());
        assertEquals(0, stats(QUEUE).depth(), "the other is still under the lease it failed in");
    }

    /**
     * One message that two of a session's listeners are given: the second by a broker that lost the
     * first one's lease, and so says of it exactly what it said before.
     */
    private final class GivenTwice {
        final Connection connection = startedConnection();
        final RelayMqSession session;
        final CountDownLatch firstMayGoOn = new CountDownLatch(1);
        final CountDownLatch secondMayGoOn = new CountDownLatch(1);

        GivenTwice(int mode, boolean firstFails) throws Exception {
            definePersistent(QUEUE);
            session = (RelayMqSession) connection.createSession(mode);
            AtomicInteger calls = new AtomicInteger();
            MessageListener listener = message -> {
                boolean first = calls.incrementAndGet() == 1;
                try {
                    (first ? firstMayGoOn : secondMayGoOn).await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                if (first && firstFails) {
                    throw new RuntimeException("this listener cannot handle it");
                }
            };
            session.createConsumer(session.createQueue(QUEUE)).setMessageListener(listener);
            session.createConsumer(session.createQueue(QUEUE)).setMessageListener(listener);
            admin.put(QUEUE, "work");
            awaitTrue("the first to have it", () -> calls.get() == 1);

            killAndRestartBroker();
            awaitTrue("the second to have it", () -> calls.get() == 2);
        }

        void letTheFirstReturn() {
            assertEquals(0, session.client().outstandingRequests());
            firstMayGoOn.countDown();
            awaitTrue("the first to be waiting for another message",
                    () -> session.client().outstandingRequests() == 1);
            assertEquals(1, stats(QUEUE).inFlight(), "it is the second one's now");
        }
    }

    @Test
    @DisplayName("a message delivered again after a crash is settled by the listener that has it now")
    void theLatestDeliveryIsTheOneSettled() throws Exception {
        GivenTwice given = new GivenTwice(Session.AUTO_ACKNOWLEDGE, false);
        given.letTheFirstReturn();
        given.secondMayGoOn.countDown();
        awaitTrue("the second to have settled it", () -> stats(QUEUE).outstanding() == 0);
    }

    @Test
    @DisplayName("a listener that fails on a delivery that is over says nothing of the next one")
    void aFailureOnAnEarlierDeliveryIsNotTheLatestOnes() throws Exception {
        GivenTwice given = new GivenTwice(Session.CLIENT_ACKNOWLEDGE, true);
        given.letTheFirstReturn();
        given.secondMayGoOn.countDown();
        awaitTrue("the second to have returned",
                () -> given.session.client().outstandingRequests() == 2);
        given.session.close();
        assertEquals(1, stats(QUEUE).depth(), "given back, for nobody failed on this delivery");
    }

    private static String text(Message message) {
        try {
            return ((TextMessage) message).getText();
        } catch (JMSException e) {
            throw new RuntimeException(e);
        }
    }
}
