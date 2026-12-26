package com.relaymq.jms;

import jakarta.jms.Connection;
import jakarta.jms.IllegalStateException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Asynchronous delivery, and what happens when the application's listener misbehaves. */
class JmsListenerTest extends JmsTestBase {

    @Test
    @DisplayName("a listener receives what is sent, in order")
    void listenerReceivesMessages() throws Exception {
        definePersistent("listened");
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("listened");
            List<String> received = new CopyOnWriteArrayList<>();
            CountDownLatch arrived = new CountDownLatch(3);

            MessageConsumer consumer = session.createConsumer(queue);
            consumer.setMessageListener(message -> {
                try {
                    received.add(((TextMessage) message).getText());
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                arrived.countDown();
            });
            connection.start();

            MessageProducer producer = session.createProducer(queue);
            producer.send(session.createTextMessage("one"));
            producer.send(session.createTextMessage("two"));
            producer.send(session.createTextMessage("three"));

            assertTrue(arrived.await(15, TimeUnit.SECONDS),
                    "the listener should have been called three times, saw " + received);
            assertEquals(List.of("one", "two", "three"), received);
            awaitTrue("every message to settle", () -> stats("listened").outstanding() == 0);
        }
    }

    @Test
    @DisplayName("a listener is not called while the connection is stopped")
    void listenerWaitsForStart() throws Exception {
        definePersistent("gated-listener");
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("gated-listener");
            AtomicInteger calls = new AtomicInteger();

            MessageConsumer consumer = session.createConsumer(queue);
            consumer.setMessageListener(message -> calls.incrementAndGet());

            session.createProducer(queue).send(session.createTextMessage("waiting"));
            Thread.sleep(500);
            assertEquals(0, calls.get(), "a stopped connection must not deliver");
            assertEquals(1, stats("gated-listener").depth());

            connection.start();
            awaitTrue("the listener to be called", () -> calls.get() == 1);
        }
    }

    @Test
    @DisplayName("a listener that throws does not acknowledge, so the message comes back")
    void throwingListenerDoesNotAcknowledge() throws Exception {
        defineWithShortLease("poison", Duration.ofMillis(300));
        Connection connection = openConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("poison");
            AtomicInteger attempts = new AtomicInteger();
            CountDownLatch redelivered = new CountDownLatch(2);

            MessageConsumer consumer = session.createConsumer(queue);
            consumer.setMessageListener(message -> {
                attempts.incrementAndGet();
                redelivered.countDown();
                throw new RuntimeException("this listener cannot handle this message");
            });
            connection.start();

            session.createProducer(queue).send(session.createTextMessage("poison pill"));

            assertTrue(redelivered.await(15, TimeUnit.SECONDS),
                    "a message the listener threw on must be redelivered, saw "
                            + attempts.get() + " attempt(s)");
            assertTrue(attempts.get() >= 2);

            // Stop delivering before the queue's redelivery limit turns this into a dead letter.
            consumer.setMessageListener(null);
        }
    }

    @Test
    @DisplayName("a synchronous receive is refused while a listener is set")
    void receiveAndListenerAreExclusive() throws Exception {
        definePersistent("exclusive");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            MessageConsumer consumer = session.createConsumer(session.createQueue("exclusive"));
            consumer.setMessageListener(message -> { });

            assertThrows(IllegalStateException.class, consumer::receiveNoWait);
            assertThrows(IllegalStateException.class, () -> consumer.receive(10));
            consumer.setMessageListener(null);
        }
    }

    @Test
    @DisplayName("closing a consumer brings a blocked receive back")
    void closeReleasesABlockedReceive() throws Exception {
        definePersistent("blocking");
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = session.createConsumer(session.createQueue("blocking"));

        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        AtomicInteger nulls = new AtomicInteger();

        Thread receiver = new Thread(() -> {
            blocked.countDown();
            try {
                if (consumer.receive() == null) {
                    nulls.incrementAndGet();
                }
            } catch (Exception e) {
                // A closed consumer should return null, not fail; nulls stays zero and the
                // assertion below reports it.
            } finally {
                returned.countDown();
            }
        }, "blocked-receive");
        receiver.setDaemon(true);
        receiver.start();

        assertTrue(blocked.await(5, TimeUnit.SECONDS));
        Thread.sleep(200);
        consumer.close();

        assertTrue(returned.await(RelayMqMessageConsumer.POLL_CHUNK_SECONDS + 5L, TimeUnit.SECONDS),
                "an indefinite receive must come back when the consumer is closed");
        assertEquals(1, nulls.get(), "it should come back with null rather than an exception");
        session.close();
    }

    @Test
    @DisplayName("closing the connection closes its sessions and consumers")
    void closingTheConnectionClosesEverything() throws Exception {
        definePersistent("cascade");
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = session.createConsumer(session.createQueue("cascade"));
        assertNotNull(consumer);

        connection.close();
        connection.close(); // closing twice does nothing the second time

        assertThrows(IllegalStateException.class, () -> connection.createSession());
        assertThrows(IllegalStateException.class, () -> session.createQueue("anything"));
        assertThrows(IllegalStateException.class, consumer::receiveNoWait);
    }

    @Test
    @DisplayName("several sessions on one connection work independently")
    void sessionsAreIndependent() throws Exception {
        definePersistent("shared-connection");
        Connection connection = startedConnection();
        try (Session first = connection.createSession(Session.SESSION_TRANSACTED);
             Session second = connection.createSession(Session.SESSION_TRANSACTED)) {

            Queue queue = first.createQueue("shared-connection");
            first.createProducer(queue).send(first.createTextMessage("from the first"));
            second.createProducer(queue).send(second.createTextMessage("from the second"));

            first.commit();
            second.rollback();

            try (Session reader = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
                MessageConsumer consumer = reader.createConsumer(queue);
                Message received = consumer.receive(5_000);
                assertNotNull(received);
                assertEquals("from the first", ((TextMessage) received).getText());
                assertEquals(1, stats("shared-connection").totalEnqueued(),
                        "the rolled back session's message was never enqueued");
            }
        }
    }

    @Test
    @DisplayName("the connection reports what provider it is")
    void metadataDescribesTheProvider() throws Exception {
        Connection connection = openConnection();
        var metaData = connection.getMetaData();
        assertEquals("RelayMQ", metaData.getJMSProviderName());
        assertEquals(3, metaData.getJMSMajorVersion());
        assertEquals(1, metaData.getJMSMinorVersion());
        assertEquals("3.1", metaData.getJMSVersion());
    }

    @Test
    @DisplayName("the client id can be set before the connection is used, and not after")
    void clientIdIsFixedOnceUsed() throws Exception {
        Connection connection = openConnection();
        connection.setClientID("ledger-service");
        assertEquals("ledger-service", connection.getClientID());

        connection.createSession(Session.AUTO_ACKNOWLEDGE);
        assertThrows(IllegalStateException.class, () -> connection.setClientID("too-late"));
    }
}
