package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.QueueManager;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A topic subscription that is not durable ends with the link it was made for, however that ends.
 *
 * <p>It is named after the connection, so nobody can come back to it. Left behind it would collect a
 * copy of everything published to its topic until the broker stopped.
 */
class AmqpEndedSubscriptionTest {

    private static final String TOPIC = "prices";

    @TempDir
    Path tempDir;

    private final TestClock clock = TestClock.startingAt(1_700_000_000_000L);
    private final AmqpLinkRegistry links = new AmqpLinkRegistry();
    private final List<FramePeer> peers = new ArrayList<>();
    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    @AfterEach
    void close() throws IOException {
        peers.forEach(peer -> peer.thread.drainQuietly(peer.connection));
        manager.close();
    }

    private FramePeer connect() {
        FramePeer peer = new FramePeer(manager, new SecurityConfig(
                any -> new Principal("app", Set.of()), AccessPolicy.allowEverything(), null, true),
                links, "test-" + peers.size(), "app");
        peers.add(peer);
        return peer;
    }

    /** A topic that is not durable, whose deliveries are to be kept if the link goes. */
    private static Terminus keptTopic() {
        return new Terminus(true, TOPIC, null, Terminus.EXPIRY_NEVER, null,
                null, null, null, null, null, null, List.of(Symbol.of("topic")));
    }

    private int publish(int body) throws IOException {
        int sent = manager.publish(TOPIC, new byte[] {(byte) body}).delivered();
        for (FramePeer peer : peers) {
            manager.queueNames().forEach(peer::wake);
        }
        return sent;
    }

    private void assertNothingLeft() throws IOException {
        assertEquals(Set.of(), manager.queueNames());
        assertEquals(0, publish(9));
    }

    @Test
    @DisplayName("the connection drops")
    void dropped() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", FramePeer.topic(true, TOPIC, false), 1);
        assertEquals(1, publish(1));
        publish(2);
        assertEquals(1, app.received(), "one sent, one waiting");
        app.drop();
        assertNothingLeft();
    }

    @Test
    @DisplayName("the client ends the session, or closes the connection")
    void ended() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", FramePeer.topic(true, TOPIC, false), 1);
        app.perform(new Performative.End(null));
        assertNothingLeft();

        FramePeer other = connect();
        other.receive(0, "in", FramePeer.topic(true, TOPIC, false), 1);
        other.perform(new Performative.Close(null));
        assertNothingLeft();
    }

    @Test
    @DisplayName("the link is detached, and there is nothing to wait for before the answer")
    void detached() throws IOException {
        FramePeer app = connect();
        for (boolean closing : new boolean[] {true, false}) {
            app.receive(0, "in", FramePeer.topic(true, TOPIC, false), 1);
            app.detach(0, closing);
            assertEquals(closing, app.last(Performative.Detach.class).closed());
            assertNothingLeft();
        }
    }

    @Test
    @DisplayName("a durable one stays, whichever it is")
    void durable() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", FramePeer.topic(true, TOPIC, true), 1);
        app.drop();
        assertEquals(1, publish(1));
    }

    @Test
    @DisplayName("deliveries kept for the link outlast the subscription, and nothing else does")
    void comesBack() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", keptTopic(), 1);
        publish(1);
        app.drop();
        assertEquals(0, publish(2), "nothing more is sent to it");
        manager.runHousekeeping();

        FramePeer back = connect();
        back.receive(0, "in", keptTopic(), 10);
        assertEquals(1, back.received());
        assertEquals(Boolean.TRUE, back.last(Performative.Transfer.class).resume());
        assertEquals(1, publish(3), "to the new one");
        assertEquals(2, back.received());

        back.answer(0, 1, DeliveryState.ACCEPTED);
        manager.runHousekeeping();
        assertEquals(1, manager.queueNames().size(), "the old queue has gone: " + manager.queueNames());
        back.drop();
        assertNothingLeft();
    }

    @Test
    @DisplayName("and can be settled while they are kept, though the subscription has gone")
    void settledWhileItIsKept() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", keptTopic(), 1);
        publish(1);
        app.detach(0, false);
        assertEquals(1, manager.heldDeliveryCount());
        assertTrue(manager.subscriptions().isEmpty());

        app.answer(0, 0, DeliveryState.ACCEPTED);
        assertEquals(List.of("0-0 accepted"), app.settled());
        assertEquals(0, manager.heldDeliveryCount());
    }

    @Test
    @DisplayName("and go when nobody comes back for them")
    void doesNotComeBack() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", keptTopic(), 1);
        publish(1);
        app.drop();
        assertEquals(1, manager.heldDeliveryCount());
        clock.advance(Duration.ofHours(1));
        manager.runHousekeeping();
        AmqpConnection.sweepExpiredHolds(manager, links);
        assertNothingLeft();
        assertEquals(0, manager.heldDeliveryCount());
        assertEquals(0, links.suspendedLinkCount());
    }

    @Test
    @DisplayName("a link of the same name on another topic is sent nothing of the last one's")
    void theNameOnAnotherTopic() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", keptTopic(), 1);
        publish(1);
        app.detach(0, false);
        app.receive(0, "in", FramePeer.topic(true, "weather", false), 10);
        assertEquals(1, app.received(), "from before");
        assertEquals(1, manager.publish("weather", new byte[] {2}).delivered());
        clock.advance(Duration.ofHours(1));
        manager.runHousekeeping();
        AmqpConnection.sweepExpiredHolds(manager, links);
        manager.queueNames().forEach(app::wake);
        assertEquals(2, app.received(), "and one of its own");
        app.drop();
        assertNothingLeft();
    }

    @Test
    @DisplayName("a durable one that cannot be made says why, and not to try again")
    void aQueueInTheWay() throws IOException {
        String queue = com.relaymq.core.topic.Subscription.queueNameOf("amqp|app|in");
        manager.close();
        try (WriteAheadLog log = WriteAheadLog.open(tempDir.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> { });
            // What 0.3.2 and earlier would write: a queue whose dead letters go to such a name.
            log.append(new com.relaymq.core.wal.LogRecord.QueueDefine("ORDERS", 0, 0, queue, 30_000));
            log.sync();
        }
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.put("ORDERS", new byte[] {1});
        manager.negativeAcknowledge("ORDERS", manager.take("ORDERS",
                com.relaymq.api.selector.Selector.ALL).orElseThrow().message().id());

        FramePeer app = connect();
        app.receive(0, "in", FramePeer.topic(true, TOPIC, true), 1);
        com.relaymq.amqp.transport.AmqpError why = app.last(Performative.Detach.class).error();
        assertEquals(com.relaymq.amqp.transport.AmqpError.NOT_ALLOWED, why.condition());
        assertTrue(why.description().contains("delete it"), why.description());
    }

    @Test
    @DisplayName("an answer that comes after all that is no reason to end anything")
    void answeredTooLate() throws IOException {
        FramePeer app = connect();
        app.receive(0, "in", keptTopic(), 1);
        publish(1);
        app.drop();
        FramePeer back = connect();
        back.receive(0, "in", keptTopic(), 1);
        assertEquals(1, back.received());
        clock.advance(Duration.ofHours(1));
        manager.runHousekeeping();
        assertEquals(1, manager.queueNames().size());

        back.answer(0, 0, DeliveryState.ACCEPTED);
        assertFalse(back.isClosed());
        assertTrue(back.all(Performative.End.class).isEmpty());
        assertTrue(back.all(Performative.Detach.class).isEmpty());
    }
}
