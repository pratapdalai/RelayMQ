package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.SaslPerformative;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Whose a claimed delivery is.
 *
 * <p>A sender that settles in two phases names each delivery, and the broker answers a second one of
 * the same name without storing it. The name is a container id, a link name and a tag, all of them
 * whatever the client says, so by itself it proves nothing about who is asking. These tests are two
 * users who say the same three things, and one user who says them about two queues.
 */
class AmqpClaimOwnershipTest {

    private static final String ORDERS = "ORDERS";
    private static final String ELSEWHERE = "ELSEWHERE";
    private static final String CONTAINER = "shipping-service";
    private static final String LINK = "orders-producer";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private final AmqpLinkRegistry links = new AmqpLinkRegistry();
    private final List<Client> clients = new ArrayList<>();

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        for (String queue : List.of(ORDERS, ELSEWHERE)) {
            if (manager.queueStats(queue).isEmpty()) {
                manager.defineQueue(QueueConfig.persistent(queue));
            }
        }
    }

    @AfterEach
    void close() throws IOException {
        clients.forEach(client -> client.thread.drainQuietly(client.connection));
        clients.clear();
        manager.close();
    }

    private void restart() throws IOException {
        clients.clear();
        manager.stopAbruptly();
        open();
    }

    /** One signed-in connection with a session, and a thread of its own. */
    private final class Client implements AmqpConnection.Output {

        private final List<Object> written = new ArrayList<>();
        private final ConnectionThread thread = new ConnectionThread();
        private final AmqpConnection connection;
        private long nextDeliveryId;

        Client(String user) {
            this(user, CONTAINER);
        }

        Client(String user, String containerId) {
            clients.add(this);
            connection = new AmqpConnection(manager,
                    new SecurityConfig(any -> new Principal(user, Set.of()),
                            AccessPolicy.allowEverything(), null, true),
                    this, false, "test-" + user, links, thread, Runnable::run);
            connection.onProtocolHeader(AmqpFraming.SASL_PROTOCOL_HEADER);
            connection.onSaslPerformative(new SaslPerformative.Init(Symbol.of("PLAIN"),
                    tag("\0" + user + "\0password"), null));
            connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
            perform(new Performative.Open(containerId, null, UInt.of(65_536), UShort.of(16),
                    null, null, null, null, null, null));
            perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024),
                    UInt.of(16), null, null, null));
        }

        /** Attaches a sending link that settles in two phases, and returns the broker's answer. */
        Performative.Attach attach(Terminus target) {
            perform(new Performative.Attach(LINK, UInt.ZERO, Boolean.FALSE,
                    UByte.of(0), UByte.of(1), Terminus.of(true, null), target,
                    null, null, UInt.ZERO, null, null, null, null));
            return last(Performative.Attach.class);
        }

        Performative.Attach attach(String queue) {
            return attach(Terminus.of(false, queue));
        }

        long send(String deliveryTag, String body) {
            return send(deliveryTag, body, null);
        }

        long send(String deliveryTag, String body, Boolean settled) {
            long deliveryId = transfer(deliveryTag, body, settled);
            thread.settle(connection);
            return deliveryId;
        }

        /** Hands a message over, and leaves its write at the disk. */
        long transfer(String deliveryTag, String body, Boolean settled) {
            long deliveryId = nextDeliveryId++;
            ByteBuf payload = Unpooled.buffer();
            try {
                AmqpMessage.ofData(body.getBytes(StandardCharsets.UTF_8)).encode(payload);
                connection.onPerformative(0, new Performative.Transfer(
                        UInt.ZERO, UInt.of(deliveryId), tag(deliveryTag), UInt.ZERO,
                        settled, null, null, null, null, null, null), payload);
            } finally {
                payload.release();
            }
            return deliveryId;
        }

        /** Hands over one frame of a message, and leaves its write at the disk if it is the last. */
        void frame(Long deliveryId, String deliveryTag, String part, Boolean settled, boolean more) {
            ByteBuf payload = Unpooled.wrappedBuffer(part.getBytes(StandardCharsets.ISO_8859_1));
            connection.onPerformative(0, new Performative.Transfer(UInt.ZERO,
                    deliveryId == null ? null : UInt.of(deliveryId),
                    deliveryTag == null ? null : tag(deliveryTag), UInt.ZERO,
                    settled, more, null, null, null, null, null), payload);
        }

        void settle(long deliveryId) {
            perform(new Performative.Disposition(Boolean.FALSE, UInt.of(deliveryId),
                    UInt.of(deliveryId), Boolean.TRUE, DeliveryState.ACCEPTED, null));
        }

        void detach(boolean closed) {
            perform(new Performative.Detach(UInt.ZERO, closed, null));
        }

        void perform(Performative performative) {
            connection.onPerformative(0, performative, Unpooled.EMPTY_BUFFER);
            thread.settle(connection);
        }

        <T> T last(Class<T> kind) {
            for (int i = written.size() - 1; i >= 0; i--) {
                if (kind.isInstance(written.get(i))) {
                    return kind.cast(written.get(i));
                }
            }
            throw new AssertionError("the broker sent no " + kind.getSimpleName());
        }

        @Override
        public ByteBufAllocator alloc() {
            return UnpooledByteBufAllocator.DEFAULT;
        }

        @Override
        public void write(ByteBuf frame) {
            try {
                if (frame.getByte(frame.readerIndex()) != 'A') {
                    AmqpFraming.Header header = AmqpFraming.readHeader(frame);
                    if (header.type() == AmqpFraming.TYPE_AMQP && !header.isHeartbeat()) {
                        written.add(PerformativeCodec.read(frame));
                    }
                }
            } finally {
                frame.release();
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void closeWhenFlushed() {
        }

        @Override
        public void expectProtocolHeader() {
        }
    }

    private static Binary tag(String name) {
        return new Binary(name.getBytes(StandardCharsets.UTF_8));
    }

    private static Terminus topic(String name) {
        return new Terminus(false, name, null, null, null, null, null, null, null, null, null,
                List.of(Symbol.of("topic")));
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    /** Leaves a claim as releases up to 0.3.2 filed it: under the container id and nothing else. */
    private void claimAsBefore(String queue, String deliveryTag) throws IOException {
        manager.put(queue, "from before".getBytes(StandardCharsets.UTF_8),
                QueueManager.PutOptions.defaults().forDelivery(DeliveryKey.of(CONTAINER, LINK,
                        deliveryTag.getBytes(StandardCharsets.UTF_8))));
    }

    // -- two users who say the same things -------------------------------------------------

    @Test
    @DisplayName("a tag one user has claimed does not swallow another user's message")
    void anotherUsersClaimSwallowsNothing() {
        Client bob = new Client("bob");
        bob.attach(ORDERS);
        bob.send("t1", "bob's");

        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "alice's");

        assertEquals(2, depth(ORDERS), "alice was told hers was accepted, so it has to be there");
        assertEquals(2, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("nor does one claimed on a queue of somebody else's own")
    void aClaimOnAnotherQueueSwallowsNothing() {
        Client bob = new Client("bob");
        bob.attach(ELSEWHERE);
        bob.send("t1", "bob's");

        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "alice's");

        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("what one user has open is not listed to another")
    void anotherUserIsNotShownWhatIsOpen() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "alice's");

        assertNull(new Client("bob").attach(ORDERS).unsettled(),
                "bob has sent nothing, whatever he calls himself");
        assertNotNull(new Client("alice").attach(ORDERS).unsettled(), "alice is told");
    }

    @Test
    @DisplayName("a user closing a link of the same name does not give up another's claims")
    void anotherUserCannotGiveThemUp() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "alice's");

        Client bob = new Client("bob");
        bob.attach(ORDERS);
        bob.settle(bob.send("t1", "bob's"));
        bob.detach(true);
        assertEquals(1, manager.unsettledDeliveryCount(), "alice's is still open");

        Client again = new Client("alice");
        again.attach(ORDERS);
        again.send("t1", "alice's");
        assertEquals(2, depth(ORDERS), "one of each: alice's resend is still known for what it is");
    }

    @Test
    @DisplayName("a user and a queue cannot be chosen that read as another user and queue")
    void namesDoNotRunTogether() throws IOException {
        manager.defineQueue(QueueConfig.persistent("bc"));
        manager.defineQueue(QueueConfig.persistent("c"));
        Client one = new Client("a");
        one.attach("bc");
        one.send("t1", "one");
        Client other = new Client("ab");
        other.attach("c");
        other.send("t1", "other");

        assertEquals(1, depth("bc"));
        assertEquals(1, depth("c"));
        assertEquals(2, manager.unsettledDeliveryCount(), "two claims, under two names");
    }

    @Test
    @DisplayName("nor a user and a container that read as another user and container")
    void userAndContainerDoNotRunTogether() {
        Client one = new Client("a", "6:ORDERSx");
        one.attach(ORDERS);
        one.send("t1", "one");
        Client other = new Client("a6:ORDERS", "x");
        assertNull(other.attach(ORDERS).unsettled());
        other.send("t1", "other");

        assertEquals(2, depth(ORDERS));
        assertEquals(2, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("a container called what a claim is filed under is not given the claim")
    void aContainerCannotBeCalledAnotherUsersClaims() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "alice's");

        Client bob = new Client("bob", "\u0001" + "5:alice" + "6:ORDERS" + CONTAINER);
        assertNull(bob.attach(ORDERS).unsettled());
        bob.send("t1", "bob's");
        assertEquals(2, depth(ORDERS));
        bob.detach(true);
        assertEquals(1, manager.unsettledDeliveryCount(), "bob's went and alice's did not");
    }

    // -- one user, two addresses -----------------------------------------------------------

    @Test
    @DisplayName("one link name on two queues is two links")
    void theSameLinkNameOnTwoQueues() {
        Client first = new Client("alice");
        first.attach(ORDERS);
        first.send("t1", "order");
        Client second = new Client("alice");
        assertNull(second.attach(ELSEWHERE).unsettled());
        second.send("t1", "something else");
        assertEquals(1, depth(ELSEWHERE));

        second.detach(true);
        assertNotNull(new Client("alice").attach(ORDERS).unsettled(),
                "closing the one link is not closing the other");
    }

    @Test
    @DisplayName("a publication is not mistaken for a resend of something sent to a queue")
    void aPublicationIsNotAResend() throws IOException {
        manager.createSubscription(
                new Subscription("news", TopicFilter.parse("prices"), "", true));
        // A queue may have the same name as a topic, and then the address is no difference at all.
        manager.defineQueue(QueueConfig.persistent("prices"));
        Client sender = new Client("alice");
        sender.attach("prices");
        sender.send("t1", "order");

        Client publisher = new Client("alice");
        assertNull(publisher.attach(topic("prices")).unsettled());
        long delivery = publisher.send("t1", "price");
        assertEquals(1, depth(manager.subscriptions().get(0).queueName()));
        assertFalse(publisher.last(Performative.Disposition.class).isSettled(),
                "the publisher asked to settle it, and still does");

        publisher.settle(delivery);
        publisher.detach(true);
        assertEquals(1, manager.unsettledDeliveryCount(), "the order's claim is where it was");
    }

    // -- claims from before ----------------------------------------------------------------

    @Test
    @DisplayName("a claim an older release filed is still answered for, and still released")
    void olderClaimsAreHonoured() throws IOException {
        claimAsBefore(ORDERS, "t1");
        restart();

        Client alice = new Client("alice");
        assertEquals(Set.of(tag("t1")), alice.attach(ORDERS).unsettled().keySet());
        long resent = alice.send("t1", "from before");
        assertEquals(1, depth(ORDERS), "it is already here");

        alice.settle(resent);
        restart();
        assertEquals(0, manager.unsettledDeliveryCount());
        Client later = new Client("alice");
        later.attach(ORDERS);
        later.send("t1", "a new one");
        assertEquals(2, depth(ORDERS), "the tag was given up, so this is a new message");
    }

    @Test
    @DisplayName("closing the link releases what an older release filed, and its part of the log")
    void closingReleasesOlderClaims() throws IOException {
        claimAsBefore(ORDERS, "t1");
        manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id());
        long held = manager.pruneLog().horizonSequence();

        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.detach(true);

        assertEquals(0, manager.unsettledDeliveryCount());
        assertTrue(manager.pruneLog().horizonSequence() > held);
    }

    @Test
    @DisplayName("a delivery filed both ways is given up both ways")
    void bothAreReleasedTogether() throws IOException {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        long delivery = alice.send("t1", "order");
        claimAsBefore(ORDERS, "t1");
        assertEquals(2, manager.unsettledDeliveryCount());

        alice.settle(delivery);
        assertEquals(0, manager.unsettledDeliveryCount());
        alice.send("t1", "another");
        assertEquals(3, depth(ORDERS), "nothing was left to mistake this one for");
    }

    @Test
    @DisplayName("an older claim is not shown to a link on another queue, nor given up by it")
    void olderClaimsBelongToTheirQueue() throws IOException {
        claimAsBefore(ORDERS, "t1");

        Client alice = new Client("alice");
        assertNull(alice.attach(ELSEWHERE).unsettled());
        alice.settle(alice.send("t1", "something else"));
        assertEquals(1, depth(ELSEWHERE));
        alice.detach(true);
        assertEquals(1, manager.unsettledDeliveryCount());
    }

    // -- claims nobody would give up -------------------------------------------------------

    @Test
    @DisplayName("a delivery sent as settled is not claimed, so its tag can be used again")
    void presettledDeliveriesAreNotClaimed() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "one", true);
        alice.send("t1", "two", true);

        assertEquals(2, depth(ORDERS));
        assertEquals(0, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("sending an open delivery again as settled gives it up")
    void aPresettledResendGivesTheClaimUp() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.send("t1", "one");
        alice.send("t1", "one", true);

        assertEquals(1, depth(ORDERS), "it was here already");
        assertEquals(0, manager.unsettledDeliveryCount(), "and nothing more will be said about it");
    }

    @Test
    @DisplayName("closing a link gives up a delivery that is still on its way to the disk")
    void closingWhileAMessageIsAtTheDisk() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.transfer("t1", "one", null);
        assertEquals(1, alice.connection.writesInFlight());
        alice.detach(true);
        assertEquals(1, depth(ORDERS));
        assertEquals(0, manager.unsettledDeliveryCount());

        alice.attach(ORDERS);
        alice.send("t1", "two");
        assertEquals(2, depth(ORDERS));
    }

    @Test
    @DisplayName("and so does one whose connection goes before the disk has answered")
    void closingAndLeavingWhileAMessageIsAtTheDisk() throws IOException {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.transfer("t1", "one", null);
        alice.connection.onPerformative(0, new Performative.Detach(UInt.ZERO, true, null),
                Unpooled.EMPTY_BUFFER);
        alice.connection.onDisconnect();
        alice.thread.drainQuietly(alice.connection);

        assertEquals(1, depth(ORDERS));
        assertEquals(0, manager.unsettledDeliveryCount(), "nobody is left to give it up");
        restart();
        assertEquals(0, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("a tag used again before the disk has the first message is a second message")
    void usingATagAgainWhileItIsAtTheDisk() throws IOException {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.connection.onPerformative(0, new Performative.Disposition(Boolean.FALSE,
                UInt.of(alice.transfer("t1", "one", null)), null, Boolean.TRUE, null, null),
                Unpooled.EMPTY_BUFFER);
        alice.transfer("t1", "two", null);
        alice.connection.onPerformative(0, new Performative.Detach(UInt.ZERO, true, null),
                Unpooled.EMPTY_BUFFER);
        alice.attach(ORDERS);
        alice.send("t1", "three");
        assertEquals(3, depth(ORDERS));

        assertEquals(1, manager.unsettledDeliveryCount(), "the third is open");
        alice.send("t1", "three");
        assertEquals(3, depth(ORDERS), "and is known when it is sent again");
        restart();
        Client again = new Client("alice");
        again.attach(ORDERS);
        again.send("t1", "three");
        assertEquals(3, depth(ORDERS));
    }

    // -- a message in several frames --------------------------------------------------------

    /** What a message of one data section, "abcd", looks like, in two parts. */
    private static final String HEAD = "\0Su\u00a0\u0004ab";
    private static final String TAIL = "cd";

    @Test
    @DisplayName("a later frame that says the delivery's id again does not take its tag away")
    void aLaterFrameWithoutTheTag() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.frame(0L, "t1", HEAD, null, true);
        alice.frame(0L, null, TAIL, null, false);
        alice.thread.settle(alice.connection);
        assertEquals(1, depth(ORDERS));
        assertEquals(1, manager.unsettledDeliveryCount());
        assertFalse(alice.last(Performative.Disposition.class).isSettled());
    }

    @Test
    @DisplayName("a delivery is settled if any of its frames says so, and only that delivery")
    void settledOnAnyFrame() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.frame(0L, "t1", HEAD, null, true);
        alice.frame(null, null, TAIL, true, false);
        alice.frame(1L, "t2", HEAD, true, true);
        alice.frame(1L, "t2", TAIL, false, false);
        alice.thread.settle(alice.connection);
        assertEquals(2, depth(ORDERS));
        assertEquals(0, manager.unsettledDeliveryCount(), "the sender will say no more of either");
        assertTrue(alice.written.stream().noneMatch(Performative.Disposition.class::isInstance));

        alice.frame(2L, "t3", HEAD, null, true);
        alice.frame(null, null, TAIL, null, false);
        alice.thread.settle(alice.connection);
        assertEquals(1, manager.unsettledDeliveryCount(), "this one it has not settled");
    }

    @Test
    @DisplayName("suspending a link while a message is at the disk keeps the claim on it")
    void suspendingWhileAMessageIsAtTheDisk() {
        Client alice = new Client("alice");
        alice.attach(ORDERS);
        alice.transfer("t1", "one", null);
        alice.detach(false);

        alice.attach(ORDERS);
        alice.send("t1", "one");
        assertEquals(1, depth(ORDERS), "the sender said it would be back, and it was");
    }
}
