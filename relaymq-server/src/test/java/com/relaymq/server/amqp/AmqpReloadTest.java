package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.LogLines;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A right that is taken away while an AMQP client is using it.
 *
 * <p>A native client is asked about at every command, so a new policy governs its next one. An AMQP
 * client attaches a link once and may use it for months, so the listener has to ask at everything
 * that goes down it: a message either way, and a settlement. The link is closed at the first of those
 * that is refused, and the rest of the connection is left alone.
 */
class AmqpReloadTest {

    private static final String ORDERS = "ORDERS";
    private static final String OTHER = "OTHER";
    private static final String EVERYTHING = "app:*:put,consume";
    private static final String UNAUTHORIZED = "amqp:unauthorized-access";

    @TempDir
    Path tempDir;

    private final AmqpLinkRegistry links = new AmqpLinkRegistry();
    private final List<FramePeer> peers = new ArrayList<>();
    private LogLines audit;
    private AccessPolicy policy;
    private QueueManager manager;
    private FramePeer app;

    @BeforeEach
    void open() throws IOException {
        Files.writeString(tempDir.resolve("policy"), EVERYTHING);
        policy = AccessPolicy.load(tempDir.resolve("policy"));
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent(OTHER));
        audit = new LogLines(Audit.LOGGER_NAME);
        app = connect();
    }

    @AfterEach
    void close() throws IOException {
        audit.close();
        peers.forEach(peer -> peer.thread.drainQuietly(peer.connection));
        manager.close();
    }

    private FramePeer connect() {
        FramePeer peer = new FramePeer(manager, new SecurityConfig(
                any -> new Principal("app", Set.of("app")), policy, null, true),
                links, "test-" + peers.size(), "app");
        peers.add(peer);
        return peer;
    }

    /** What an operator does: writes the policy file again and has the broker read it. */
    private void allowOnly(String... rules) throws IOException {
        Files.write(tempDir.resolve("policy"), List.of(rules));
        policy.reload();
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    private int inFlight(String queue) {
        return manager.queueStats(queue).orElseThrow().inFlight();
    }

    /** That the broker closed one link, and said why once. */
    private static void assertDetached(FramePeer peer, long handle, String condition) {
        List<Performative.Detach> detached = peer.all(Performative.Detach.class);
        assertEquals(1, detached.size());
        assertEquals(handle, detached.get(0).handle().longValue());
        assertEquals(Boolean.TRUE, detached.get(0).closed());
        assertEquals(condition, detached.get(0).error().condition().toString());
        assertFalse(peer.isClosed(), "one link, and not the connection");
    }

    // -- receiving ---------------------------------------------------------------------------

    @Test
    @DisplayName("a consumer is sent nothing more, and only its link is closed")
    void aConsumer() throws IOException {
        app.receive(0, "in", FramePeer.from(ORDERS), 10);
        app.receive(1, "in-other", FramePeer.from(OTHER), 10);
        allowOnly("app:OTHER:put,consume");
        manager.put(ORDERS, new byte[] {1});
        app.wake(ORDERS);

        assertEquals(0, app.received());
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(1, depth(ORDERS));
        assertEquals(1, audit.with("denied", "principal=app", "permission=consume", "queue=ORDERS")
                .size());

        app.detach(0, true); // As a client answers a detach. Not a handle that is unknown.
        manager.put(OTHER, new byte[] {2});
        app.wake(OTHER);
        assertEquals(1, app.received());
        assertFalse(app.isClosed());
    }

    @Test
    @DisplayName("a policy that still allows it changes nothing for a link")
    void aReloadThatChangesNothing() throws IOException {
        app.receive(0, "in", FramePeer.from(ORDERS), 10);
        app.sendOn(1, "out", FramePeer.to(ORDERS), false);
        allowOnly("somebody:PAYROLL:consume", "app:ORDERS:put,consume");
        app.send(1, "t1");
        app.wake(ORDERS);
        app.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 accepted"), app.settled());
        assertEquals(List.of(), app.all(Performative.Detach.class));
        assertEquals(List.of(), audit.with("denied"));
    }

    @Test
    @DisplayName("what a consumer was sent before cannot be settled afterwards, and goes back")
    void aSettlement() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        manager.put(ORDERS, new byte[] {2});
        app.receive(0, "in", FramePeer.from(ORDERS), 2);
        app.sendOn(1, "out", FramePeer.to(ORDERS), false);
        allowOnly("app:ORDERS:put");

        app.answer(0, 1, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-1 released"), app.settled());
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(2, depth(ORDERS));
        assertEquals(1, audit.with("denied").size(), "once for the link, whatever the range");
        app.send(1, "t1");
        assertEquals(3, depth(ORDERS), "the other link may do what it did");
    }

    @Test
    @DisplayName("nor inside a transaction, which can then only be rolled back")
    void aSettlementInATransaction() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        Binary txn = app.begin(0);
        app.receive(1, "in", FramePeer.from(ORDERS), 1);
        app.sendOn(2, "out", FramePeer.to(OTHER), false);
        app.send(2, "shipment", Transactions.transactionalState(txn, null), null);
        allowOnly("app:OTHER:put,consume");

        app.answer(0, 0, Transactions.transactionalState(txn, DeliveryState.ACCEPTED));
        assertEquals("rejected amqp:transaction:rollback", FramePeer.name(app.commit(0, txn)));
        assertEquals(0, depth(OTHER));
        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("a delivery kept for a suspended link is not settled by its client either")
    void aSettlementAfterSuspending() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        app.receive(0, "in", FramePeer.kept(ORDERS), 1);
        app.detach(0, false);
        assertEquals(1, manager.heldDeliveryCount());
        app.forget();
        allowOnly("app:OTHER:put,consume");

        app.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 released"), app.settled());
        assertEquals(1, manager.heldDeliveryCount(), "it was not the client's to settle");
        assertEquals(List.of(), app.all(Performative.Detach.class), "it is detached already");
    }

    @Test
    @DisplayName("a settlement for a link that is gone does not close the one that has its handle now")
    void theHandleUsedAgain() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        manager.put(OTHER, new byte[] {2});
        app.receive(0, "in", FramePeer.from(ORDERS), 1);
        app.detach(0, true);
        app.receive(0, "in-other", FramePeer.from(OTHER), 1);
        app.forget();
        allowOnly("app:OTHER:put,consume");

        app.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of(), app.all(Performative.Detach.class));
        assertEquals(1, inFlight(OTHER));
        app.answer(1, 1, DeliveryState.ACCEPTED);
        assertEquals(0, inFlight(OTHER));
    }

    @Test
    @DisplayName("a delivery kept for a link that came back is not sent to it again")
    void aResumedDelivery() throws IOException {
        manager.put(ORDERS, new byte[] {1});
        app.receive(0, "in", FramePeer.kept(ORDERS), 1);
        app.drop();
        FramePeer again = connect();
        again.receive(0, "in", FramePeer.kept(ORDERS), 0);
        allowOnly("app:OTHER:put,consume");
        again.credit(0, 0, 1);

        assertEquals(0, again.received());
        assertDetached(again, 0, UNAUTHORIZED);
        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("a queue deleted under a consumer closes its link and not its connection")
    void aDeletedQueue() throws IOException {
        app.receive(0, "in", FramePeer.from(ORDERS), 1);
        manager.deleteQueue(ORDERS);
        app.wake(ORDERS);
        assertDetached(app, 0, "amqp:not-found");
        app.detach(0, true);
        assertFalse(app.isClosed());
    }

    // -- sending -----------------------------------------------------------------------------

    @Test
    @DisplayName("a producer's next message is refused, and those behind it are dropped with the link")
    void aProducer() throws IOException {
        app.sendOn(0, "out", FramePeer.to(ORDERS), false);
        app.sendOn(1, "out-other", FramePeer.to(OTHER), false);
        app.send(0, "t0");
        assertEquals(1, depth(ORDERS));
        allowOnly("app:OTHER:put,consume");
        app.forget();

        app.send(0, "t1");
        assertEquals("rejected " + UNAUTHORIZED,
                FramePeer.name(app.last(Performative.Disposition.class).state()));
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(List.of(), app.all(Performative.Flow.class), "no more credit for that one");
        app.send(0, "t2");
        app.send(0, "t3");
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(1, app.all(Performative.Disposition.class).size());
        assertEquals(1, audit.with("denied", "permission=put", "queue=ORDERS").size());

        app.detach(0, true);
        app.send(1, "t4");
        assertEquals(1, depth(ORDERS));
        assertEquals(1, depth(OTHER));
        assertFalse(app.isClosed());

        allowOnly(EVERYTHING);
        app.sendOn(0, "out", FramePeer.to(ORDERS), false);
        app.send(0, "t5");
        assertEquals(2, depth(ORDERS), "and the handle can be used again");
    }

    @Test
    @DisplayName("a handle that has been attached again is one that is in use")
    void theHandleOfAClosedLink() throws IOException {
        app.sendOn(0, "out", FramePeer.to(ORDERS), false);
        allowOnly("app:OTHER:put,consume");
        app.send(0, "t1");
        app.sendOn(0, "out-other", FramePeer.to(OTHER), false);
        app.detach(0, true);
        app.send(0, "t2");
        assertTrue(app.isClosed(), "nothing is attached there, and the client knows it");
    }

    @Test
    @DisplayName("a producer that wants no answers finds out from its link")
    void aPresettledMessage() throws IOException {
        app.sendOn(0, "out", FramePeer.to(ORDERS), false);
        allowOnly("app:OTHER:put,consume");
        app.send(0, "t1", null, Boolean.TRUE);
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(List.of(), app.all(Performative.Disposition.class));
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("what a producer has claimed is still claimed if it is let in again")
    void whatWasClaimed() throws IOException {
        app.sendOn(0, "out", FramePeer.to(ORDERS), true);
        app.send(0, "t1");
        allowOnly("app:OTHER:put,consume");
        app.send(0, "t2");
        app.detach(0, true);
        allowOnly(EVERYTHING);

        app.sendOn(0, "out", FramePeer.to(ORDERS), true);
        assertEquals(Set.of(FramePeer.binary("t1")),
                app.last(Performative.Attach.class).unsettled().keySet());
        app.send(0, "t1");
        assertEquals(1, depth(ORDERS));
    }

    // -- topics ------------------------------------------------------------------------------

    @Test
    @DisplayName("a publisher is refused by the topic it publishes to")
    void aPublisher() throws IOException {
        manager.createSubscription(new Subscription("news", TopicFilter.parse("prices"), "", true));
        app.sendOn(0, "out", FramePeer.topic(false, "prices", false), false);
        allowOnly("app:OTHER:put,consume");
        app.send(0, "t1");
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(0, depth(Subscription.queueNameOf("news")));
        assertEquals(1, audit.with("denied", "permission=put", "queue=prices").size());
    }

    @Test
    @DisplayName("a subscriber is refused by its topic, and a subscription made for its link goes too")
    void aSubscriber() throws IOException {
        app.receive(0, "in", FramePeer.topic(true, "prices", false), 10);
        assertEquals(1, manager.subscriptions().size());
        allowOnly("app:OTHER:put,consume");
        manager.publish("prices", new byte[] {1}, QueueManager.PutOptions.defaults());
        app.wake(manager.subscriptions().iterator().next().queueName());

        assertEquals(0, app.received());
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(0, manager.subscriptions().size(), "or it would collect what nobody will read");
        assertEquals(1, audit.with("denied", "permission=consume", "queue=prices").size());
    }

    @Test
    @DisplayName("a durable subscription is judged by the topic it has now")
    void aSubscriptionMadeAgain() throws IOException {
        allowOnly("app:prices:consume");
        app.receive(0, "in", FramePeer.topic(true, "prices", true), 10);
        Subscription mine = manager.subscriptions().iterator().next();
        manager.deleteSubscription(mine.name());
        manager.createSubscription(new Subscription(mine.name(), TopicFilter.parse("payroll"), "", true));
        manager.publish("payroll", new byte[] {1}, QueueManager.PutOptions.defaults());
        app.wake(mine.queueName());

        assertEquals(0, app.received());
        assertDetached(app, 0, UNAUTHORIZED);
        assertFalse(app.last(Performative.Detach.class).error().description().contains("payroll"));
        assertEquals(1, depth(mine.queueName()), "a durable one stays, whoever may read it");
    }

    @Test
    @DisplayName("a subscription's own queue, attached by its name, still takes the right to its topic")
    void aSubscriptionsOwnQueue() throws IOException {
        manager.createSubscription(new Subscription("news", TopicFilter.parse("prices"), "", true));
        String queue = Subscription.queueNameOf("news");
        app.receive(0, "in", FramePeer.from(queue), 10);
        allowOnly("app:RelayMQ.*:consume");
        manager.publish("prices", new byte[] {1}, QueueManager.PutOptions.defaults());
        app.wake(queue);
        assertEquals(0, app.received());
        assertDetached(app, 0, UNAUTHORIZED);
    }

    @Test
    @DisplayName("and a subscription that has been removed closes the link that reads it")
    void aSubscriptionRemoved() throws IOException {
        app.receive(0, "in", FramePeer.topic(true, "prices", true), 0);
        manager.deleteSubscription(manager.subscriptions().iterator().next().name());
        app.credit(0, 0, 1);
        assertDetached(app, 0, "amqp:not-found");
    }

    @Test
    @DisplayName("a subscription is not removed by somebody who may no longer read it")
    void anUnsubscribe() throws IOException {
        app.receive(0, "news", FramePeer.topic(true, "prices", true), 0);
        app.detach(0, false);
        unsubscribing();
        allowOnly("app:OTHER:put,consume");
        app.forget();
        app.detach(0, true);
        assertDetached(app, 0, UNAUTHORIZED);
        assertEquals(1, manager.subscriptions().size());

        allowOnly(EVERYTHING);
        unsubscribing();
        app.forget();
        app.detach(0, true);
        assertNull(app.last(Performative.Detach.class).error());
        assertEquals(0, manager.subscriptions().size());
    }

    /** Attaches the link as a client does that has only the name left, to close it. */
    private void unsubscribing() {
        app.perform(new Performative.Attach("news", UInt.ZERO, Boolean.TRUE,
                UByte.of(0), UByte.of(0), null,
                Terminus.of(false, null), null, null, UInt.ZERO,
                null, null, null, null));
    }
}
