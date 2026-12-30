package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.message.Transactions;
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
}
