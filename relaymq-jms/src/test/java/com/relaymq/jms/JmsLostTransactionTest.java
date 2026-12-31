package com.relaymq.jms;

import com.relaymq.client.PutOptions;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.RelayMqMessage;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.TransactionRolledBackException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A transacted session whose transaction went with the connection it was made on.
 *
 * <p>The broker rolls the transaction back as the connection drops, and the client connects again by
 * itself. What was done before that is undone, and the application, which may be halfway through a
 * batch, has seen none of it.
 */
class JmsLostTransactionTest extends JmsTestBase {

    private static final String IN = "batch-in";
    private static final String OUT = "batch-out";

    private void put(String text) {
        admin.put(IN, text.getBytes(StandardCharsets.UTF_8), PutOptions.defaults()
                .withProperty(AbstractJmsMessage.PROPERTY_BODY_TYPE, AbstractJmsMessage.BODY_TYPE_TEXT));
    }

    /** Drops every connection and waits until this one is a new session of the broker's. */
    private void dropConnections(Connection connection) throws Exception {
        RelayMqClient client = ((RelayMqConnection) connection).client();
        long before = client.sessionEpoch();
        dropEveryConnection();
        awaitTrue("the connection to be made again",
                () -> client.isConnected() && client.sessionEpoch() > before);
    }

    @Test
    @DisplayName("a listener goes on after a reconnection, and its next commit says what was lost")
    void theListenerGoesOnAndTheCommitIsRefusedOnce() throws Exception {
        definePersistent(IN);
        definePersistent(OUT);
        Connection connection = openConnection();
        List<JMSException> reported = new CopyOnWriteArrayList<>();
        connection.setExceptionListener(reported::add);
        Session session = connection.createSession(Session.SESSION_TRANSACTED);
        MessageProducer out = session.createProducer(session.createQueue(OUT));

        // A batch: everything up to "last" is one transaction, which is committed there.
        List<String> received = new CopyOnWriteArrayList<>();
        List<Exception> refused = new CopyOnWriteArrayList<>();
        CountDownLatch halfway = new CountDownLatch(1);
        CountDownLatch committed = new CountDownLatch(1);
        session.createConsumer(session.createQueue(IN)).setMessageListener(message -> {
            try {
                String text = ((TextMessage) message).getText();
                received.add(text);
                out.send(session.createTextMessage("made from " + text));
                if (!text.equals("last")) {
                    halfway.countDown();
                    return;
                }
                try {
                    session.commit();
                    committed.countDown();
                } catch (JMSException e) {
                    refused.add(e);
                }
            } catch (JMSException e) {
                throw new RuntimeException(e);
            }
        });
        connection.start();
        put("first");
        assertTrue(halfway.await(15, TimeUnit.SECONDS));

        dropConnections(connection);
        put("last");

        assertTrue(committed.await(20, TimeUnit.SECONDS),
                "the session must go on in a new transaction; it received " + received);
        assertEquals(List.of("first", "first", "last", "first", "last"), received);
        assertEquals(1, refused.size(), "told once: " + refused);
        JMSException told = assertInstanceOf(TransactionRolledBackException.class, refused.get(0));
        assertEquals(JmsSupport.CODE_SESSION_LOST, told.getErrorCode());
        assertEquals(1, reported.stream()
                        .filter(e -> JmsSupport.CODE_SESSION_LOST.equals(e.getErrorCode())).count(),
                "and the exception listener once: " + reported);

        assertEquals(0, stats(IN).outstanding());
        assertEquals(2, stats(OUT).depth(), "each was made once, by the commit that succeeded");
    }

    @Test
    @DisplayName("a receiver goes on after a reconnection, and its next commit says what was lost")
    void theReceiverGoesOnAndTheCommitIsRefusedOnce() throws Exception {
        definePersistent(IN);
        definePersistent(OUT);
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.SESSION_TRANSACTED);
        MessageConsumer consumer = session.createConsumer(session.createQueue(IN));
        put("work");
        session.createProducer(session.createQueue(OUT)).send(session.createTextMessage("before"));
        assertNotNull(consumer.receive(5_000));

        dropConnections(connection);

        assertNotNull(consumer.receive(5_000));
        assertThrows(TransactionRolledBackException.class, session::commit);
        assertEquals(1, stats(IN).outstanding(), "nothing of it may look committed");
        assertEquals(0, stats(OUT).totalEnqueued());

        assertNotNull(consumer.receive(5_000), "what the refused commit had is given back at once");
        session.commit();
        assertEquals(0, stats(IN).outstanding());
    }

    @Test
    @DisplayName("a session that rolls back after a reconnection has nothing left to be told")
    void aRollbackSettlesIt() throws Exception {
        definePersistent(IN);
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.SESSION_TRANSACTED);
        MessageConsumer consumer = session.createConsumer(session.createQueue(IN));
        put("work");
        assertNotNull(consumer.receive(5_000));

        dropConnections(connection);

        assertNotNull(consumer.receive(5_000));
        session.rollback();
        assertNotNull(consumer.receive(5_000));
        session.commit();
        assertEquals(0, stats(IN).outstanding());
    }

    @Test
    @DisplayName("a message nobody was given is not settled by the next commit")
    void aDeliveryWithoutAnAnswerIsNotCommitted() throws Exception {
        definePersistent(IN);
        definePersistent(OUT);
        Connection connection = startedConnection();
        RelayMqSession session =
                (RelayMqSession) connection.createSession(Session.SESSION_TRANSACTED);
        session.createProducer(session.createQueue(OUT)).send(session.createTextMessage("sent"));
        put("unseen");
        RelayMqMessage unseen = session.client().get(IN).orElseThrow();

        // The broker gets the acknowledgement and acts on it. The answer is what goes missing.
        Thread.currentThread().interrupt();
        assertThrows(JMSException.class, () -> session.onDelivered(unseen));
        assertTrue(Thread.interrupted());

        assertThrows(TransactionRolledBackException.class, session::commit);
        assertEquals(1, stats(IN).outstanding());
        assertEquals(0, stats(OUT).totalEnqueued());
    }

    @Test
    @DisplayName("a message from the old connection does not cost the new one its transaction")
    void aStaleMessageLeavesTheTransactionAlone() throws Exception {
        definePersistent(IN);
        definePersistent(OUT);
        Connection connection = startedConnection();
        RelayMqSession session =
                (RelayMqSession) connection.createSession(Session.SESSION_TRANSACTED);
        Queue out = session.createQueue(OUT);
        put("work");
        RelayMqMessage stale = session.client().get(IN).orElseThrow();
        dropConnections(connection);

        // With nothing else in the transaction, nothing is lost with it, not even when the connection
        // goes again.
        MessageConsumer consumer = session.createConsumer(session.createQueue(IN));
        assertThrows(JMSException.class, () -> session.onDelivered(stale));
        dropConnections(connection);
        assertNotNull(consumer.receive(5_000));
        session.commit();
        assertEquals(0, stats(IN).outstanding());

        // With something in it that the broker still has, that is still there to be committed.
        session.createProducer(out).send(session.createTextMessage("kept"));
        assertThrows(JMSException.class, () -> session.onDelivered(stale));
        session.commit();
        assertEquals(1, stats(OUT).depth());
    }
}
