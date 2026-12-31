package com.relaymq.jms;

import com.relaymq.client.RelayMqMessage;
import com.relaymq.client.QueueDefinition;
import jakarta.jms.Connection;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * When the acknowledgement actually reaches the broker.
 *
 * <p>These are the tests that matter most: an acknowledge mode that looks right but sends the
 * acknowledgement at the wrong moment either loses messages or delivers them twice, and neither
 * shows up in a round-trip test.
 */
class JmsAcknowledgementTest extends JmsTestBase {

    @Test
    @DisplayName("auto acknowledge settles the message as it is received")
    void autoAcknowledgeSettlesOnReceive() throws Exception {
        definePersistent("auto");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("auto");
            session.createProducer(queue).send(session.createTextMessage("one"));

            assertNotNull(session.createConsumer(queue).receive(5_000));

            awaitTrue("the message to be acknowledged", () -> stats("auto").outstanding() == 0);
            assertEquals(0, stats("auto").depth());
            assertEquals(0, stats("auto").inFlight());
        }
    }

    @Test
    @DisplayName("client acknowledge holds the lease until the application says so")
    void clientAcknowledgeHoldsUntilAsked() throws Exception {
        definePersistent("client-ack");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("client-ack");
            session.createProducer(queue).send(session.createTextMessage("one"));

            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertEquals(1, stats("client-ack").inFlight(),
                    "the broker should still be holding the lease");
            assertEquals(1, stats("client-ack").outstanding());

            received.acknowledge();
            awaitTrue("the acknowledgement", () -> stats("client-ack").outstanding() == 0);
            assertEquals(0, stats("client-ack").inFlight());
        }
    }

    @Test
    @DisplayName("one acknowledge settles everything the session has delivered")
    void clientAcknowledgeSettlesEverySessionMessage() throws Exception {
        definePersistent("client-ack-all");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("client-ack-all");
            MessageProducer producer = session.createProducer(queue);
            producer.send(session.createTextMessage("one"));
            producer.send(session.createTextMessage("two"));
            producer.send(session.createTextMessage("three"));

            MessageConsumer consumer = session.createConsumer(queue);
            Message first = consumer.receive(5_000);
            consumer.receive(5_000);
            Message third = consumer.receive(5_000);
            assertNotNull(third);
            assertEquals(3, stats("client-ack-all").inFlight());

            // The specification makes acknowledge() session-wide, not per message.
            first.acknowledge();
            awaitTrue("all three to be acknowledged",
                    () -> stats("client-ack-all").outstanding() == 0);
        }
    }

    @Test
    @DisplayName("acknowledge does nothing in a session that acknowledges by itself")
    void acknowledgeIsIgnoredInTheAutomaticModes() throws Exception {
        Connection connection = startedConnection();
        for (int mode : new int[] {Session.AUTO_ACKNOWLEDGE, Session.DUPS_OK_ACKNOWLEDGE}) {
            String name = "automatic-" + mode;
            definePersistent(name);
            try (Session session = connection.createSession(mode)) {
                Queue queue = session.createQueue(name);
                CountDownLatch thrown = new CountDownLatch(1);
                session.createConsumer(queue).setMessageListener(message -> {
                    try {
                        message.acknowledge();
                    } catch (JMSException e) {
                        throw new AssertionError(e);
                    }
                    thrown.countDown();
                    throw new RuntimeException("and it was not handled after all");
                });
                session.createProducer(queue).send(session.createTextMessage("work"));
                assertTrue(thrown.await(5, TimeUnit.SECONDS), "the listener should have been called");

                assertEquals(1, stats(name).outstanding(),
                        "only a listener that returns has handled its message");
            }
        }
    }

    @Test
    @DisplayName("one message that came too late does not keep the others from being acknowledged")
    void oneTooLateDoesNotSpoilTheRest() throws Exception {
        defineWithShortLease("short", Duration.ofSeconds(1));
        definePersistent("long");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE)) {
            Queue late = session.createQueue("short");
            Queue inTime = session.createQueue("long");
            session.createProducer(late).send(session.createTextMessage("late"));
            session.createProducer(inTime).send(session.createTextMessage("in time"));
            assertNotNull(session.createConsumer(late).receive(5_000));
            Message last = session.createConsumer(inTime).receive(5_000);
            awaitTrue("the first lease to run out", () -> stats("short").depth() == 1);

            // Refused, because work that is about to be done again should not look finished.
            assertThrows(JMSException.class, last::acknowledge);
            assertEquals(0, stats("long").outstanding(), "but not for the one that was in time");
            assertEquals(1, stats("short").outstanding());
        }
    }

    @Test
    @DisplayName("recover hands the leases back so the broker redelivers")
    void recoverRedelivers() throws Exception {
        definePersistent("recoverable");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE)) {
            Queue queue = session.createQueue("recoverable");
            session.createProducer(queue).send(session.createTextMessage("retry me"));

            MessageConsumer consumer = session.createConsumer(queue);
            assertNotNull(consumer.receive(5_000));

            session.recover();

            Message again = consumer.receive(5_000);
            assertNotNull(again, "recover should make the message available at once");
            assertEquals("retry me", ((TextMessage) again).getText());
            assertTrue(again.getJMSRedelivered(),
                    "a redelivered message must say so, or an application cannot detect a poison one");
        }
    }

    @Test
    @DisplayName("closing a session hands back what it held, at once and unblamed")
    void closingReleasesWhatTheSessionHeld() throws Exception {
        // The default visibility timeout is far longer than this test, so a message that comes back
        // came back because the close said so and not because a lease ran out.
        definePersistent("closing");
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
        Queue queue = session.createQueue("closing");
        session.createProducer(queue).send(session.createTextMessage("unfinished"));
        assertNotNull(session.createConsumer(queue).receive(5_000));
        assertEquals(1, stats("closing").inFlight());

        session.close();

        awaitTrue("the message to come back", () -> stats("closing").depth() == 1);
        assertEquals(0, stats("closing").inFlight());

        RelayMqMessage back = admin.get("closing").orElseThrow();
        assertEquals("unfinished", back.bodyAsString());
        assertEquals(0, back.redeliveryCount(),
                "closing a session is not a consumer reporting that a message is bad");
        assertEquals(0, back.abandonedCount(),
                "nor a delivery that vanished: the session said what it was doing");
        admin.release(back);
    }

    @Test
    @DisplayName("a consumer restarting does not walk its message to the dead letter queue")
    void repeatedlyClosingDoesNotDeadLetter() throws Exception {
        admin.defineQueue(QueueDefinition.persistent("restarting")
                .withMaxRedelivery(1)
                .withDeadLetterQueue("restarting.DLQ"));
        definePersistent("restarting.DLQ");
        Connection connection = startedConnection();
        Queue queue;
        try (Session setup = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            queue = setup.createQueue("restarting");
            setup.createProducer(queue).send(setup.createTextMessage("keeps coming back"));
        }

        // Four times round a limit of one: every cycle takes the message and gives it back without
        // ever saying it failed, which is what an application that keeps restarting looks like.
        for (int cycle = 1; cycle <= 4; cycle++) {
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            assertNotNull(session.createConsumer(queue).receive(5_000), "cycle " + cycle);
            session.close();
            int number = cycle;
            awaitTrue("the message back on cycle " + number,
                    () -> stats("restarting").depth() == 1);
        }

        assertEquals(0, stats("restarting.DLQ").depth(),
                "four clean restarts must not look like four poison deliveries");
    }

    @Test
    @DisplayName("closing does not release a message a listener already failed at")
    void closingLeavesAListenerFailureAlone() throws Exception {
        definePersistent("threw");
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        Queue queue = session.createQueue("threw");
        session.createProducer(queue).send(session.createTextMessage("poison"));

        CountDownLatch thrown = new CountDownLatch(1);
        session.createConsumer(queue).setMessageListener(message -> {
            thrown.countDown();
            throw new RuntimeException("this listener cannot handle it");
        });
        assertTrue(thrown.await(5, TimeUnit.SECONDS), "the listener should have been called");
        awaitTrue("the failed message to still be held", () -> stats("threw").inFlight() == 1);

        session.close();

        // Left to its lease, exactly as before this provider learned to release: a listener that
        // threw is the clearest failure report JMS has, and closing must not take it back.
        assertEquals(1, stats("threw").inFlight(),
                "a reported failure must not be turned into a release by closing the session");
        assertEquals(0, stats("threw").depth());
    }

    @Test
    @DisplayName("a transacted send is invisible until the commit")
    void transactedSendIsInvisibleUntilCommit() throws Exception {
        definePersistent("txn-send");
        Connection connection = startedConnection();
        try (Session producerSession = connection.createSession(Session.SESSION_TRANSACTED);
             Session readerSession = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {

            Queue queue = producerSession.createQueue("txn-send");
            producerSession.createProducer(queue).send(producerSession.createTextMessage("staged"));

            MessageConsumer reader = readerSession.createConsumer(readerSession.createQueue("txn-send"));
            assertNull(reader.receive(300), "an uncommitted put must not be visible");

            producerSession.commit();

            Message received = reader.receive(5_000);
            assertNotNull(received, "the commit should release it");
            assertEquals("staged", ((TextMessage) received).getText());
        }
    }

    @Test
    @DisplayName("rolling back a send means the message was never there")
    void rolledBackSendNeverArrives() throws Exception {
        definePersistent("txn-rollback-send");
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.SESSION_TRANSACTED)) {
            Queue queue = session.createQueue("txn-rollback-send");
            session.createProducer(queue).send(session.createTextMessage("abandoned"));
            session.rollback();

            assertEquals(0, stats("txn-rollback-send").depth());
            assertEquals(0, stats("txn-rollback-send").totalEnqueued());
        }
    }

    @Test
    @DisplayName("a committed consumption is settled; a rolled back one comes back")
    void transactedConsumption() throws Exception {
        definePersistent("txn-consume");
        admin.put("txn-consume", "work item");

        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.SESSION_TRANSACTED)) {
            Queue queue = session.createQueue("txn-consume");
            MessageConsumer consumer = session.createConsumer(queue);

            Message received = consumer.receive(5_000);
            assertNotNull(received);
            assertEquals(1, stats("txn-consume").outstanding(),
                    "an uncommitted consumption has not settled anything");

            session.rollback();

            Message again = consumer.receive(5_000);
            assertNotNull(again, "a rollback must give the message back");
            assertTrue(again.getJMSRedelivered());

            session.commit();
            awaitTrue("the committed consumption to settle",
                    () -> stats("txn-consume").outstanding() == 0);
            assertEquals(0, stats("txn-consume").depth());
        }
    }

    @Test
    @DisplayName("committing a session that did nothing is allowed")
    void emptyCommitIsFine() throws Exception {
        Connection connection = startedConnection();
        try (Session session = connection.createSession(Session.SESSION_TRANSACTED)) {
            session.commit();
            session.rollback();
        }
    }

    @Test
    @DisplayName("the transaction calls are refused on the wrong kind of session")
    void transactionCallsMatchTheSessionKind() throws Exception {
        Connection connection = startedConnection();
        try (Session plain = connection.createSession(Session.AUTO_ACKNOWLEDGE);
             Session transacted = connection.createSession(Session.SESSION_TRANSACTED)) {

            assertThrows(IllegalStateException.class, plain::commit);
            assertThrows(IllegalStateException.class, plain::rollback);
            assertThrows(IllegalStateException.class, transacted::recover);

            assertTrue(transacted.getTransacted());
            assertEquals(Session.SESSION_TRANSACTED, transacted.getAcknowledgeMode());
            assertEquals(Session.AUTO_ACKNOWLEDGE, plain.getAcknowledgeMode());
        }
    }

    @Test
    @DisplayName("closing a session rolls its transaction back rather than committing it")
    void closingASessionRollsBack() throws Exception {
        definePersistent("txn-close");
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.SESSION_TRANSACTED);
        Queue queue = session.createQueue("txn-close");
        session.createProducer(queue).send(session.createTextMessage("never committed"));

        session.close();

        assertEquals(0, stats("txn-close").depth(),
                "closing must not be a quiet commit of work the application never confirmed");
    }

    @Test
    @DisplayName("a closed session refuses further work")
    void closedSessionRefusesWork() throws Exception {
        Connection connection = startedConnection();
        Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
        session.close();
        session.close(); // closing twice is allowed, and does nothing the second time

        assertThrows(IllegalStateException.class, () -> session.createQueue("anything"));
        assertThrows(IllegalStateException.class, session::createTextMessage);
    }
}
