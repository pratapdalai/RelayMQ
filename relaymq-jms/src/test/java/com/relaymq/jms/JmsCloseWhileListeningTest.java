package com.relaymq.jms;

import com.relaymq.client.RelayMqMessage;
import jakarta.jms.Connection;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Closing a session one of whose listeners is still at work.
 *
 * <p>Whoever closes waits for the listener, but not for ever. What must not happen in either case is
 * that the message goes to another consumer while this one is working on it.
 */
@Timeout(120)
class JmsCloseWhileListeningTest extends JmsTestBase {

    private interface Work {
        void on(Busy busy, Message message) throws JMSException;
    }

    private interface Closing {
        void run() throws JMSException;
    }

    private static CompletableFuture<Void> inAnotherThread(Closing closing) {
        return CompletableFuture.runAsync(() -> {
            try {
                closing.run();
            } catch (JMSException e) {
                throw new AssertionError(e);
            }
        }, command -> new Thread(command, "closing").start());
    }

    /** A session whose listener has been given the last message on a queue of its own. */
    private final class Busy {
        final String queue;
        final int messages;
        final Session session;

        /** Made before the listener was called, as an application that answers would have it. */
        final MessageProducer out;
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch mayGoOn = new CountDownLatch(1);
        final List<Exception> failures = new CopyOnWriteArrayList<>();

        /** @param work what the listener does once it is let go on */
        Busy(Connection connection, String queue, int mode, Work work) throws Exception {
            this(connection, queue, mode, 1, work);
        }

        /** @param messages how many it is given, with nothing done or said about any but the last */
        Busy(Connection connection, String queue, int mode, int messages, Work work)
                throws Exception {
            this.queue = queue;
            this.messages = messages;
            definePersistent(queue);
            for (int i = 0; i < messages; i++) {
                admin.put(queue, "work " + i);
            }
            this.session = connection.createSession(mode);
            this.out = session.createProducer(session.createQueue("out"));
            AtomicInteger received = new AtomicInteger();
            session.createConsumer(session.createQueue(queue)).setMessageListener(message -> {
                if (received.incrementAndGet() < messages) {
                    return;
                }
                entered.countDown();
                try {
                    mayGoOn.await();
                    work.on(this, message);
                } catch (Exception e) {
                    failures.add(e);
                }
            });
            assertTrue(entered.await(15, TimeUnit.SECONDS), "the listener should have the message");
        }

        CompletableFuture<Void> closing() {
            return inAnotherThread(session::close);
        }

        void assertStillHeld() {
            assertEquals(0, stats(queue).depth(), queue + " was given back under its listener");
            assertEquals(messages, stats(queue).outstanding(), queue);
        }

        void assertDone() {
            awaitTrue(queue + " to be settled", () -> stats(queue).outstanding() == 0);
            assertEquals(List.of(), failures, queue);
        }

        /** Waits for the message to come back, and says what the broker has against it. */
        int failuresCountedAgainstIt() {
            awaitTrue(queue + " to be given back", () -> stats(queue).depth() == 1);
            assertEquals(List.of(), failures, queue);
            RelayMqMessage back = admin.get(queue).orElseThrow();
            admin.release(back);
            return back.redeliveryCount();
        }
    }

    @BeforeEach
    void defineWhereTheySend() {
        definePersistent("out");
    }

    @Test
    @DisplayName("a close that stops waiting leaves the message with the listener until it is done")
    void closingGivesUpWaitingButNotTheMessage() throws Exception {
        Connection connection = startedConnection();
        Busy auto = new Busy(connection, "auto", Session.AUTO_ACKNOWLEDGE, (b, m) -> { });
        Busy client = new Busy(connection, "client", Session.CLIENT_ACKNOWLEDGE,
                (b, m) -> m.acknowledge());
        Busy clientForgets = new Busy(connection, "client-forgets", Session.CLIENT_ACKNOWLEDGE,
                (b, m) -> { });
        Busy transacted = new Busy(connection, "transacted", Session.SESSION_TRANSACTED,
                (b, m) -> b.session.commit());
        Busy transactedForgets = new Busy(connection, "transacted-forgets",
                Session.SESSION_TRANSACTED, (b, m) -> { });
        Busy autoSends = new Busy(connection, "auto-sends", Session.AUTO_ACKNOWLEDGE,
                (b, m) -> b.out.send(m));
        Busy transactedSends = new Busy(connection, "transacted-sends", Session.SESSION_TRANSACTED,
                (b, m) -> {
                    b.out.send(m);
                    b.session.commit();
                });
        // What acknowledge() covers is all it was given, and not only what it is working on.
        Busy batch = new Busy(connection, "batch", Session.CLIENT_ACKNOWLEDGE, 3,
                (b, m) -> m.acknowledge());
        Busy batchForgets = new Busy(connection, "batch-forgets", Session.CLIENT_ACKNOWLEDGE, 3,
                (b, m) -> { });
        Busy batchFails = new Busy(connection, "batch-fails", Session.CLIENT_ACKNOWLEDGE, 3,
                (b, m) -> {
                    throw new AssertionError("this listener cannot handle it");
                });
        List<Busy> all = List.of(auto, client, clientForgets, transacted, transactedForgets,
                autoSends, transactedSends, batch, batchForgets, batchFails);

        // One whose connection is closed around it has nothing left to finish with, and is told so in
        // the terms of the interface.
        Connection leaving = startedConnection();
        Busy left = new Busy(leaving, "left", Session.SESSION_TRANSACTED,
                (b, m) -> b.session.commit());
        Connection leavingBatch = startedConnection();
        Busy leftBatch = new Busy(leavingBatch, "left-batch", Session.CLIENT_ACKNOWLEDGE, 2,
                (b, m) -> m.acknowledge());

        List<CompletableFuture<Void>> closing =
                new ArrayList<>(all.stream().map(Busy::closing).toList());
        closing.add(inAnotherThread(leaving::close));
        closing.add(inAnotherThread(leavingBatch::close));
        for (CompletableFuture<Void> one : closing) {
            one.get(60, TimeUnit.SECONDS);
        }

        all.forEach(Busy::assertStillHeld);
        all.forEach(busy -> busy.mayGoOn.countDown());

        auto.assertDone();
        client.assertDone();
        transacted.assertDone();
        assertEquals(0, clientForgets.failuresCountedAgainstIt(), "closing says nothing against it");
        assertEquals(1, transactedForgets.failuresCountedAgainstIt(), "a rollback does");

        autoSends.assertDone();
        transactedSends.assertDone();
        assertEquals(2, stats("out").depth());
        assertThrows(IllegalStateException.class,
                () -> autoSends.out.send(connection.createSession().createTextMessage("late")),
                "it was for the listener, and the listener is done");

        batch.assertDone();
        assertEquals(0, stats("batch").depth(), "it was told that it had acknowledged all three");
        awaitTrue("the whole batch to be given back", () -> stats("batch-forgets").depth() == 3);
        awaitTrue("those it did not fail on to be given back",
                () -> stats("batch-fails").depth() == 2);
        assertEquals(1, stats("batch-fails").inFlight(), "the other is left to its lease");

        left.mayGoOn.countDown();
        awaitTrue("the commit to be refused", () -> left.failures.size() == 1);
        assertInstanceOf(IllegalStateException.class, left.failures.get(0));
        assertEquals(1, stats("left").depth());

        // Those it was not working on went back before the broker was left, with nothing said.
        assertEquals(2, stats("left-batch").depth());
        assertEquals(0, admin.get("left-batch").orElseThrow().abandonedCount());
        assertEquals(1, admin.get("left-batch").orElseThrow().abandonedCount());
        leftBatch.mayGoOn.countDown();
        awaitTrue("the acknowledgement to be refused", () -> leftBatch.failures.size() == 1);
        assertInstanceOf(IllegalStateException.class, leftBatch.failures.get(0));
    }

    @Test
    @DisplayName("a listener that finishes while the session is closing can still say so")
    void theListenerMayFinishWhileClosing() throws Exception {
        Connection connection = startedConnection();
        for (int mode : new int[] {Session.CLIENT_ACKNOWLEDGE, Session.SESSION_TRANSACTED}) {
            Busy busy = new Busy(connection, "finishing-" + mode, mode, (b, message) -> {
                if (mode == Session.SESSION_TRANSACTED) {
                    b.session.commit();
                } else {
                    message.acknowledge();
                }
            });
            CompletableFuture<Void> closing = busy.closing();
            awaitTrue("the session to be closing", ((RelayMqSession) busy.session)::isClosed);
            busy.mayGoOn.countDown();
            closing.get(60, TimeUnit.SECONDS);
            busy.assertDone();
        }
    }

    @Test
    @DisplayName("a listener that closes its own session keeps its message until it returns")
    void aListenerMayCloseItsOwnSession() throws Exception {
        Connection connection = startedConnection();
        Busy auto = new Busy(connection, "own-auto", Session.AUTO_ACKNOWLEDGE, (b, message) -> {
            b.session.close();
            b.assertStillHeld();
        });
        auto.mayGoOn.countDown();
        auto.assertDone();

        // It said it was done with the session, so it is refused what anybody else would be.
        List<Exception> refused = new CopyOnWriteArrayList<>();
        Busy transacted = new Busy(connection, "own-transacted", Session.SESSION_TRANSACTED,
                (b, message) -> {
                    b.session.close();
                    b.assertStillHeld();
                    try {
                        b.session.commit();
                    } catch (IllegalStateException e) {
                        refused.add(e);
                    }
                });
        transacted.mayGoOn.countDown();
        assertEquals(1, transacted.failuresCountedAgainstIt());
        assertEquals(1, refused.size());
    }

    private void awaitGone(Connection connection) {
        awaitTrue("the connection to the broker to be given up",
                () -> !((RelayMqConnection) connection).client().isConnected());
    }

    @Test
    @DisplayName("a listener that closes its own connection has its message settled as it returns")
    void aListenerMayCloseItsOwnConnection() throws Exception {
        for (boolean sessionFirst : new boolean[] {false, true}) {
            Connection connection = startedConnection();
            Busy auto = new Busy(connection, "connection-auto-" + sessionFirst,
                    Session.AUTO_ACKNOWLEDGE, (b, message) -> {
                        if (sessionFirst) {
                            b.session.close();
                        }
                        connection.close();
                        b.assertStillHeld();
                    });
            auto.mayGoOn.countDown();
            auto.assertDone();
            assertEquals(0, stats(auto.queue).depth(), "it was handled, and is not to come again");
            awaitGone(connection);
        }

        Connection connection = startedConnection();
        Busy transacted = new Busy(connection, "connection-transacted", Session.SESSION_TRANSACTED,
                (b, message) -> {
                    connection.close();
                    b.assertStillHeld();
                    assertThrows(IllegalStateException.class, b.session::commit);
                });
        transacted.mayGoOn.countDown();
        assertEquals(1, transacted.failuresCountedAgainstIt(), "rolled back, and not just dropped");
        awaitGone(connection);
    }

    @Test
    @DisplayName("a connection two listeners close is there until the second has returned")
    void twoListenersMayCloseTheirConnection() throws Exception {
        Connection connection = startedConnection();
        CountDownLatch firstHasClosed = new CountDownLatch(1);
        CountDownLatch secondHasClosed = new CountDownLatch(1);
        CountDownLatch secondMayReturn = new CountDownLatch(1);
        Busy first = new Busy(connection, "first", Session.AUTO_ACKNOWLEDGE, (b, message) -> {
            connection.close();
            firstHasClosed.countDown();
        });
        Busy second = new Busy(connection, "second", Session.AUTO_ACKNOWLEDGE, (b, message) -> {
            connection.close();
            assertThrows(IllegalStateException.class, () -> b.out.send(message));
            secondHasClosed.countDown();
            try {
                secondMayReturn.await();
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        });

        first.mayGoOn.countDown();
        awaitTrue("the connection to be closing", ((RelayMqSession) first.session)::isClosed);
        second.mayGoOn.countDown();
        assertTrue(secondHasClosed.await(15, TimeUnit.SECONDS));
        assertTrue(firstHasClosed.await(15, TimeUnit.SECONDS), "it waits for the other, not for ever");
        first.assertDone();
        assertEquals(0, stats("first").depth());

        second.assertStillHeld();
        secondMayReturn.countDown();
        second.assertDone();
        assertEquals(0, stats("second").depth());
        awaitGone(connection);
    }

    @Test
    @DisplayName("a message that arrives as the session closes goes back, not to the listener")
    void aMessageThatComesTooLateIsGivenBack() throws Exception {
        definePersistent("too-late");
        Connection connection = startedConnection();
        // Another listener of the session's is at work, so the close waits, and has not yet come to the
        // consumer this is about.
        Busy other = new Busy(connection, "other", Session.AUTO_ACKNOWLEDGE, (b, m) -> { });
        Session session = other.session;
        AtomicInteger calls = new AtomicInteger();
        session.createConsumer(session.createQueue("too-late"))
                .setMessageListener(message -> calls.incrementAndGet());
        awaitTrue("the consumer to be waiting at the broker",
                () -> ((RelayMqSession) session).client().outstandingRequests() == 1);

        CompletableFuture<Void> closing = inAnotherThread(session::close);
        awaitTrue("the session to be closing", ((RelayMqSession) session)::isClosed);
        admin.put("too-late", "for somebody else");
        awaitTrue("the consumer to have had it",
                () -> ((RelayMqSession) session).client().outstandingRequests() == 0);
        other.mayGoOn.countDown();
        closing.get(60, TimeUnit.SECONDS);

        assertEquals(0, calls.get());
        awaitTrue("the message to be there for others", () -> stats("too-late").depth() == 1);
        assertEquals(0, admin.get("too-late").orElseThrow().abandonedCount());
    }
}
