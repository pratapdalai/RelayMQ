package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.api.selector.Selector;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.TestClock;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * What a consumer says about a message after somebody else has been given it.
 *
 * <p>A lease runs out, or a link closes, and the message goes to the next consumer. The first one may
 * not have noticed, and says it is done. That has to be nothing to do with the second one, and the
 * first has to be told, because it believes that work is finished which is about to be done again.
 * {@code LeaseOwnershipTest} has the rule; this is what an AMQP client sees of it.
 */
class AmqpLeaseTest {

    private static final String ORDERS = "ORDERS";
    private static final String SHIPPED = "SHIPPED";
    private static final Duration LEASE = Duration.ofSeconds(30);

    /** A queue whose leases run out sooner. */
    private static final String HASTY = "HASTY";

    private static final Object FAILED =
            DeliveryState.rejected(AmqpError.of(Symbol.of("app:failed"), "it could not be shipped"));

    @TempDir
    Path tempDir;

    private final TestClock clock = TestClock.startingAt(1_700_000_000_000L);
    private final AmqpLinkRegistry links = new AmqpLinkRegistry();
    private final List<FramePeer> peers = new ArrayList<>();
    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, LEASE));
        manager.defineQueue(new QueueConfig(SHIPPED, true, 5, null, LEASE));
        manager.defineQueue(new QueueConfig(HASTY, true, 5, null, LEASE.dividedBy(3)));
    }

    @AfterEach
    void close() throws IOException {
        peers.forEach(peer -> peer.thread.drainQuietly(peer.connection));
        manager.close();
    }

    private FramePeer connect(String container) {
        FramePeer peer = new FramePeer(manager, new SecurityConfig(
                any -> new Principal("app", Set.of()), AccessPolicy.allowEverything(), null, true),
                links, "test-" + container, container);
        peers.add(peer);
        return peer;
    }

    private void put(int messages) throws IOException {
        for (int i = 0; i < messages; i++) {
            manager.put(ORDERS, new byte[] {(byte) i});
        }
    }

    private void lapse() {
        clock.advance(LEASE.plusSeconds(1));
    }

    private int inFlight() {
        return manager.queueStats(ORDERS).orElseThrow().inFlight();
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    @Test
    @DisplayName("a consumer that is too late is told so, and the one that has the message keeps it")
    void acceptedTooLate() throws IOException {
        put(1);
        FramePeer first = connect("first");
        first.receive(0, "in", FramePeer.from(ORDERS), 1);
        lapse();
        FramePeer second = connect("second");
        second.receive(0, "in", FramePeer.from(ORDERS), 1);
        assertEquals(1, second.received());

        first.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 released"), first.settled());
        assertEquals(1, inFlight());

        second.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 accepted"), second.settled());
        assertEquals(0, inFlight());
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("so is one that closed its link first, which gave the message back")
    void acceptedAfterClosing() throws IOException {
        put(1);
        FramePeer first = connect("first");
        first.receive(0, "in", FramePeer.from(ORDERS), 1);
        first.detach(0, true);
        FramePeer second = connect("second");
        second.receive(0, "in", FramePeer.from(ORDERS), 1);

        first.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 released"), first.settled());
        assertEquals(1, inFlight());
    }

    @Test
    @DisplayName("a delivery of a link that is gone says nothing about the one that has its handle now")
    void theHandleUsedAgain() throws IOException {
        put(1);
        FramePeer first = connect("first");
        first.receive(0, "in", FramePeer.from(ORDERS), 1);
        first.detach(0, true);
        first.receive(0, "in", FramePeer.from(ORDERS), 1);
        assertEquals(2, first.received());

        first.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(1, inFlight(), "the second delivery has not been dealt with");
        first.detach(0, true);
        assertEquals(1, depth(ORDERS), "and its link still knows of it, to give it back");
    }

    @Test
    @DisplayName("one answer covers a range, and a range with one too late in it gets one for each part")
    void aRangeWithOneTooLate() throws IOException {
        put(3);
        manager.put(HASTY, new byte[] {9});
        FramePeer first = connect("first");
        first.receive(0, "in", FramePeer.from(ORDERS), 1);
        first.receive(1, "in-hasty", FramePeer.from(HASTY), 1);
        first.credit(0, 1, 2);
        clock.advance(LEASE.dividedBy(2));
        manager.take(HASTY, Selector.ALL).orElseThrow();

        first.answer(0, 3, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 accepted", "1-1 released", "2-3 accepted"), first.settled());
        assertEquals(0, inFlight());
        assertEquals(0, depth(ORDERS));
        assertEquals(1, manager.queueStats(HASTY).orElseThrow().inFlight());
    }

    @Test
    @DisplayName("a range that takes in one settled before is not too late for that one")
    void aRangeOverOneSettledBefore() throws IOException {
        put(2);
        FramePeer first = connect("first");
        first.receive(0, "in", FramePeer.from(ORDERS), 2);
        assertEquals(2, first.received());

        first.answer(0, 0, DeliveryState.ACCEPTED);
        first.answer(0, 1, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 accepted", "0-1 accepted"), first.settled());
        assertEquals(0, inFlight());
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("a transaction with a message accepted too late cannot be committed")
    void acceptedTooLateInATransaction() throws IOException {
        put(1);
        FramePeer first = connect("first");
        Binary txn = first.begin(0);
        first.receive(1, "in", FramePeer.from(ORDERS), 1);
        first.sendOn(2, "out", FramePeer.to(SHIPPED), false);
        first.send(2, "shipment", Transactions.transactionalState(txn, null), null);
        lapse();
        manager.take(ORDERS, Selector.ALL).orElseThrow();

        // Settled as it is sent, so there is no answer to it that could say what was wrong.
        first.perform(new Performative.Disposition(Boolean.TRUE, first.last(
                Performative.Transfer.class).deliveryId(), null, Boolean.TRUE,
                Transactions.transactionalState(txn, DeliveryState.ACCEPTED), null));
        assertEquals("rejected amqp:transaction:rollback", FramePeer.name(first.commit(0, txn)));
        assertEquals(0, depth(SHIPPED), "or the shipment goes out twice");
        assertEquals(1, inFlight());
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("a transaction the broker no longer has is not taken for a queue that was removed")
    void acceptedInATransactionThatIsGone() throws IOException {
        put(1);
        FramePeer first = connect("first");
        Binary txn = first.begin(0);
        first.receive(1, "in", FramePeer.from(ORDERS), 1);
        assertEquals(1, first.received());
        // Standing down rolls back what was open, and nobody else led before it did again.
        manager.demote("");
        manager.promote("itself");
        assertEquals(0, manager.openTransactionCount());

        first.answer(0, 0, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
        assertEquals(List.of(), first.settled(), "the queue is there, so that is not what is wrong");
        assertEquals(AmqpError.INTERNAL_ERROR,
                first.last(Performative.Close.class).error().condition());
    }

    @Test
    @DisplayName("one accepted late in a transaction while nobody had been given it is in time")
    void lateButStillReady() throws IOException {
        put(1);
        FramePeer first = connect("first");
        Binary txn = first.begin(0);
        first.receive(1, "in", FramePeer.from(ORDERS), 1);
        lapse();
        manager.runHousekeeping();
        first.answer(0, 0, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));

        FramePeer second = connect("second");
        second.receive(0, "in", FramePeer.from(ORDERS), 1);
        assertEquals(0, second.received(), "it is spoken for");
        assertEquals("accepted", FramePeer.name(first.commit(0, txn)));
        assertEquals(0, inFlight());
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("a consumer slower than its prefetch finishes with messages that came round again")
    void slowerThanItsPrefetch() throws IOException {
        put(3);
        FramePeer slow = connect("slow");
        slow.receive(0, "in", FramePeer.from(ORDERS), 10);
        lapse();
        manager.runHousekeeping();
        slow.wake(ORDERS);
        assertEquals(6, slow.received());

        // It is still working through the first three, and does not know about the others.
        slow.answer(0, 2, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-2 accepted"), slow.settled());
        assertEquals(0, inFlight());
        slow.answer(3, 5, DeliveryState.ACCEPTED);
        lapse();
        manager.runHousekeeping();
        assertEquals(0, depth(ORDERS));
        assertEquals(0, inFlight());
    }

    /** A consumer with one message that ran out in its prefetch and came round again behind itself. */
    private FramePeer withTwoOfOne() throws IOException {
        put(1);
        FramePeer slow = connect("slow-" + peers.size());
        slow.receive(9, "in", FramePeer.from(ORDERS), 2);
        lapse();
        slow.wake(ORDERS);
        assertEquals(2, slow.received());
        return slow;
    }

    @Test
    @DisplayName("the same message done again in another transaction is not committed again")
    void doneTwiceInTwoTransactions() throws IOException {
        FramePeer slow = withTwoOfOne();
        slow.sendOn(8, "out", FramePeer.to(SHIPPED), false);
        for (int delivery = 0; delivery < 2; delivery++) {
            Binary txn = slow.begin(delivery);
            slow.answer(delivery, delivery,
                    Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
            slow.send(8, "shipment", Transactions.transactionalState(txn, null), null);
            assertEquals(delivery == 0 ? "accepted" : "rejected amqp:transaction:rollback",
                    FramePeer.name(slow.commit(delivery, txn)));
        }
        assertEquals(1, depth(SHIPPED));
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("done outside a transaction and then in one, it is not committed either")
    void doneAgainInATransaction() throws IOException {
        FramePeer slow = withTwoOfOne();
        slow.answer(0, 0, DeliveryState.ACCEPTED);
        Binary txn = slow.begin(0);
        slow.answer(1, 1, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
        assertEquals("rejected amqp:transaction:rollback", FramePeer.name(slow.commit(0, txn)));
    }

    @Test
    @DisplayName("both of them accepted in one transaction are one message accepted")
    void bothInOneTransaction() throws IOException {
        FramePeer slow = withTwoOfOne();
        Binary txn = slow.begin(0);
        slow.answer(0, 1, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
        assertEquals("accepted", FramePeer.name(slow.commit(0, txn)));
        assertEquals(0, depth(ORDERS));
        assertEquals(0, inFlight());
    }

    @Test
    @DisplayName("while a transaction has a message, another delivery of it has nothing to say")
    void theTransactionHasIt() throws IOException {
        for (Object verdict : List.of(DeliveryState.RELEASED, FAILED, DeliveryState.ACCEPTED)) {
            FramePeer slow = withTwoOfOne();
            Binary txn = slow.begin(0);
            slow.answer(0, 0, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
            slow.answer(1, 1, verdict);
            assertEquals("1-1 released", slow.settled().get(slow.settled().size() - 1));
            assertEquals(0, depth(ORDERS), "or somebody else is given it, and then it is committed");
            assertEquals(1, inFlight());
            assertEquals("accepted", FramePeer.name(slow.commit(0, txn)));
            assertEquals(0, inFlight());
            slow.drop();
        }
    }

    @Test
    @DisplayName("nor in another transaction, and only one of the two is committed")
    void twoTransactionsAtOnce() throws IOException {
        FramePeer slow = withTwoOfOne();
        Binary one = slow.begin(0);
        Binary two = slow.begin(1);
        slow.answer(0, 0, Transactions.transactionalState(one, DeliveryState.ACCEPTED));
        slow.answer(1, 1, Transactions.transactionalState(two, DeliveryState.ACCEPTED));
        assertEquals("rejected amqp:transaction:rollback", FramePeer.name(slow.commit(1, two)));
        assertEquals("accepted", FramePeer.name(slow.commit(0, one)));
        assertEquals(0, depth(ORDERS));
        assertEquals(0, inFlight());
    }

    @Test
    @DisplayName("nor in one sent straight after the rollback, before that has given the message back")
    void acceptedAheadOfTheRollback() throws IOException {
        FramePeer slow = withTwoOfOne();
        Binary one = slow.begin(0);
        Binary two = slow.begin(1);
        slow.answer(0, 0, Transactions.transactionalState(one, DeliveryState.ACCEPTED));
        slow.dischargeAhead(0, one, true);
        slow.answer(1, 1, Transactions.transactionalState(two, DeliveryState.ACCEPTED));
        assertEquals("1-1 released", slow.settled().get(slow.settled().size() - 1));
        assertEquals(1, depth(ORDERS), "for whoever comes next");
        assertEquals("rejected amqp:transaction:rollback", FramePeer.name(slow.commit(1, two)));
        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("once the transaction is rolled back, the later delivery can be worked on")
    void afterARollback() throws IOException {
        FramePeer slow = withTwoOfOne();
        Binary one = slow.begin(0);
        slow.answer(0, 0, Transactions.transactionalState(one, DeliveryState.ACCEPTED));
        slow.discharge(0, one, true);
        assertEquals(1, depth(ORDERS));
        Binary two = slow.begin(1);
        slow.answer(1, 1, Transactions.transactionalState(two, DeliveryState.ACCEPTED));
        assertEquals("accepted", FramePeer.name(slow.commit(1, two)));
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("what was said in a transaction that was rolled back is no answer for the later delivery")
    void acceptedOnItsOwnAfterARollback() throws IOException {
        FramePeer slow = withTwoOfOne();
        Binary one = slow.begin(0);
        slow.answer(0, 0, Transactions.transactionalState(one, DeliveryState.ACCEPTED));
        slow.discharge(0, one, true);
        assertEquals(1, depth(ORDERS));

        slow.answer(1, 1, DeliveryState.ACCEPTED);
        assertEquals("1-1 released", slow.settled().get(slow.settled().size() - 1),
                "it is waiting for whoever comes next, so it was not accepted");
        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("a message sent a third time since is not taken for one that has been answered")
    void sentAgainSince() throws IOException {
        FramePeer slow = withTwoOfOne();
        slow.answer(0, 0, FAILED);
        slow.credit(9, 2, 1);
        assertEquals(3, slow.received());
        slow.answer(2, 2, FAILED);
        assertEquals(2, manager.take(ORDERS, Selector.ALL).orElseThrow().message().redeliveryCount());
    }

    @Test
    @DisplayName("one that it failed and then finished with is told what became of each")
    void rejectedAndThenAccepted() throws IOException {
        FramePeer slow = withTwoOfOne();
        slow.answer(0, 0, FAILED);
        assertEquals(1, depth(ORDERS));
        slow.answer(1, 1, DeliveryState.ACCEPTED);
        assertEquals("1-1 released", slow.settled().get(slow.settled().size() - 1),
                "it is waiting for whoever comes next, so it was not accepted");
        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("the same answer to both of them is one answer")
    void theSameAnswerTwice() throws IOException {
        FramePeer slow = withTwoOfOne();
        slow.answer(0, 0, FAILED);
        slow.answer(1, 1, FAILED);
        assertEquals(List.of("0-0 rejected app:failed", "1-1 rejected app:failed"), slow.settled());
        assertEquals(1, manager.take(ORDERS, Selector.ALL).orElseThrow().message()
                .redeliveryCount(), "it was tried once");
    }

    @Test
    @DisplayName("but one it gives back is still waiting further down its prefetch")
    void givenBackWhileItHasAnother() throws IOException {
        put(1);
        FramePeer slow = connect("slow");
        slow.receive(0, "in", FramePeer.from(ORDERS), 2);
        lapse();
        slow.wake(ORDERS);
        assertEquals(2, slow.received());

        slow.answer(0, 0, DeliveryState.RELEASED);
        assertEquals(1, inFlight());
        slow.answer(1, 1, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 released", "1-1 accepted"), slow.settled());
        assertEquals(0, inFlight());
        assertFalse(slow.isClosed());
    }

    @Test
    @DisplayName("and that one goes back when its link is closed")
    void givenBackAndThenClosed() throws IOException {
        FramePeer slow = withTwoOfOne();
        slow.answer(0, 0, DeliveryState.RELEASED);
        assertEquals(1, inFlight(), "the later one is still its own");
        slow.detach(9, true);
        assertEquals(1, depth(ORDERS), "at once, and not when its lease runs out");
        assertEquals(0, inFlight());
    }

    @Test
    @DisplayName("what closed links had been sent is remembered as far as several of them, and no further")
    void consumersThatComeAndGo() throws IOException {
        manager.defineQueue(new QueueConfig("BUSY", false, 5, 1_000_000, null, LEASE));
        for (int i = 0; i < 1_024; i++) {
            manager.put("BUSY", new byte[] {1});
        }
        FramePeer peer = connect("busy");
        for (int link = 0; link < 5; link++) {
            peer.receive(0, "in-" + link, FramePeer.from("BUSY"), 1_024);
            peer.detach(0, true);
        }
        assertEquals(5 * 1_024, peer.received());
        // Of the last four thousand it knows the message, which is free again and so still this
        // consumer's to finish with. Of the ones before those it knows only that it is too late.
        Binary txn = peer.begin(1);
        Object accepted = Transactions.transactionalState(txn, DeliveryState.ACCEPTED);
        peer.answer(1_024, 1_024, accepted);
        assertEquals("accepted", FramePeer.name(peer.commit(1, txn)));
        assertEquals(1_023, depth("BUSY"));

        peer.forget();
        peer.answer(0, 9, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-9 released"), peer.settled());
        Binary second = peer.begin(2);
        peer.answer(10, 500, Transactions.transactionalState(second, DeliveryState.RELEASED));
        assertEquals("accepted", FramePeer.name(peer.commit(2, second)), "it did not take them");
        Binary third = peer.begin(3);
        peer.answer(501, 1_023, Transactions.transactionalState(third, DeliveryState.ACCEPTED));
        assertEquals("501-1023 released", peer.settled().get(2));
        assertEquals("rejected amqp:transaction:rollback", FramePeer.name(peer.commit(3, third)));
        assertEquals(1_023, depth("BUSY"));
    }

    @Test
    @DisplayName("and one it had finished with by then is not among those it is too late for")
    void finishedWithBeforeItWasForgotten() throws IOException {
        manager.defineQueue(new QueueConfig("BUSY", false, 5, 1_000_000, null, LEASE));
        for (int i = 0; i < 1_024; i++) {
            manager.put("BUSY", new byte[] {1});
        }
        FramePeer peer = connect("busy");
        peer.receive(0, "in", FramePeer.from("BUSY"), 1_024);
        peer.detach(0, true);
        Binary txn = peer.begin(1);
        peer.answer(0, 0, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
        assertEquals("accepted", FramePeer.name(peer.commit(1, txn)));
        assertEquals(1_023, depth("BUSY"));
        for (int link = 0; link < 4; link++) {
            peer.receive(0, "in-" + link, FramePeer.from("BUSY"), 1_023);
            peer.detach(0, true);
        }
        assertEquals(1_024 + 4 * 1_023, peer.received());

        peer.forget();
        peer.answer(1, 1, DeliveryState.ACCEPTED);
        assertEquals(List.of("1-1 released"), peer.settled(), "or this shows nothing");
        peer.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals("0-0 accepted", peer.settled().get(1), "it was, and that was committed");
    }
}
