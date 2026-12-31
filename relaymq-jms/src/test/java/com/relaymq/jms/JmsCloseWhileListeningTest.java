package com.relaymq.jms;

import com.relaymq.client.RelayMqMessage;
import jakarta.jms.Connection;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.Session;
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
        void on(Session session, Message message) throws JMSException;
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

    /** A session whose listener has been given the one message on a queue of its own. */
    private final class Busy {
        final String queue;
        final Session session;
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch mayGoOn = new CountDownLatch(1);
        final List<Exception> failures = new CopyOnWriteArrayList<>();

        /** @param work what the listener does once it is let go on */
        Busy(Connection connection, String queue, int mode, Work work) throws Exception {
            this.queue = queue;
            definePersistent(queue);
            admin.put(queue, "work");
            this.session = connection.createSession(mode);
            session.createConsumer(session.createQueue(queue)).setMessageListener(message -> {
                entered.countDown();
                try {
                    mayGoOn.await();
                    work.on(session, message);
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
            assertEquals(1, stats(queue).outstanding(), queue);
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

    @Test
    @DisplayName("a close that stops waiting leaves the message with the listener until it is done")
    void closingGivesUpWaitingButNotTheMessage() throws Exception {
        Connection connection = startedConnection();
        Busy auto = new Busy(connection, "auto", Session.AUTO_ACKNOWLEDGE, (s, m) -> { });
        Busy client = new Busy(connection, "client", Session.CLIENT_ACKNOWLEDGE,
                (s, m) -> m.acknowledge());
        Busy clientForgets = new Busy(connection, "client-forgets", Session.CLIENT_ACKNOWLEDGE,
                (s, m) -> { });
        Busy transacted = new Busy(connection, "transacted", Session.SESSION_TRANSACTED,
                (s, m) -> s.commit());
        Busy transactedForgets = new Busy(connection, "transacted-forgets",
                Session.SESSION_TRANSACTED, (s, m) -> { });
        List<Busy> all = List.of(auto, client, clientForgets, transacted, transactedForgets);

        // One whose connection is closed around it has nothing left to finish with, and is told so in
        // the terms of the interface.
        Connection leaving = startedConnection();
        Busy left = new Busy(leaving, "left", Session.SESSION_TRANSACTED, (s, m) -> s.commit());

        List<CompletableFuture<Void>> closing =
                new ArrayList<>(all.stream().map(Busy::closing).toList());
        closing.add(inAnotherThread(leaving::close));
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

        left.mayGoOn.countDown();
        awaitTrue("the commit to be refused", () -> left.failures.size() == 1);
        assertInstanceOf(IllegalStateException.class, left.failures.get(0));
        assertEquals(1, stats("left").depth());
    }

    @Test
    @DisplayName("a listener that finishes while the session is closing can still say so")
    void theListenerMayFinishWhileClosing() throws Exception {
        Connection connection = startedConnection();
        for (int mode : new int[] {Session.CLIENT_ACKNOWLEDGE, Session.SESSION_TRANSACTED}) {
            Busy busy = new Busy(connection, "finishing-" + mode, mode, (session, message) -> {
                if (mode == Session.SESSION_TRANSACTED) {
                    session.commit();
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
        Busy[] busy = new Busy[1];

        busy[0] = new Busy(connection, "own-auto", Session.AUTO_ACKNOWLEDGE, (session, message) -> {
            session.close();
            busy[0].assertStillHeld();
        });
        busy[0].mayGoOn.countDown();
        busy[0].assertDone();

        // It said it was done with the session, so it is refused what anybody else would be.
        List<Exception> refused = new CopyOnWriteArrayList<>();
        busy[0] = new Busy(connection, "own-transacted", Session.SESSION_TRANSACTED,
                (session, message) -> {
                    session.close();
                    busy[0].assertStillHeld();
                    try {
                        session.commit();
                    } catch (IllegalStateException e) {
                        refused.add(e);
                    }
                });
        busy[0].mayGoOn.countDown();
        assertEquals(1, busy[0].failuresCountedAgainstIt());
        assertEquals(1, refused.size());
    }

    @Test
    @DisplayName("a message that arrives as the session closes goes back, not to the listener")
    void aMessageThatComesTooLateIsGivenBack() throws Exception {
        definePersistent("too-late");
        Connection connection = startedConnection();
        // Another listener of the session's is at work, so the close waits, and has not yet come to the
        // consumer this is about.
        Busy other = new Busy(connection, "other", Session.AUTO_ACKNOWLEDGE, (s, m) -> { });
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
