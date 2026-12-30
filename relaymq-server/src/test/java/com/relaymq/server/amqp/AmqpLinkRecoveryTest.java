package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Link recovery: a producer reattaching a link and being told what already arrived.
 *
 * <h2>Why this is driven frame by frame</h2>
 *
 * <p>Nothing in JMS can ask for this. A JMS client has no link names, no delivery tags and no
 * resume, so {@link AmqpInteropTest}'s third-party client -- which is what proves every other part
 * of the AMQP implementation against someone else's reading of the specification -- cannot reach a
 * single line of it. That is a real gap in the evidence and it is recorded as one.
 *
 * <p>Two things are done about it. The frames are built and read here by hand, against the
 * specification rather than against a convenient client; and the one structure that is new on the
 * wire, the attach's unsettled map, is handed to Qpid Proton's own decoder in
 * {@link AmqpUnsettledMapInteropTest}, because a map this codec reads back perfectly is still
 * wrong if nobody else can read it.
 */
class AmqpLinkRecoveryTest {

    private static final String ORDERS = "ORDERS";
    private static final String CONTAINER = "shipping-service";
    private static final String LINK = "orders-producer";
    private static final int CHANNEL = 0;
    private static final long HANDLE = 0;
    private static final long OTHER_HANDLE = 1;

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private Driver driver;
    private AmqpConnection connection;
    private final ConnectionThread connectionThread = new ConnectionThread();
    private long nextDeliveryId;

    /** Shared across every connection the test makes, as it is across every connection a broker has. */
    private final AmqpLinkRegistry suspendedLinks = new AmqpLinkRegistry();

    /** Collects what the connection writes, decoded. */
    private static final class Driver implements AmqpConnection.Output {

        /** Its own, so that what is left in it is what the connection forgot to release. */
        private final UnpooledByteBufAllocator buffers = new UnpooledByteBufAllocator(false);
        private final List<Object> written = new ArrayList<>();
        private boolean closed;

        @Override
        public ByteBufAllocator alloc() {
            return buffers;
        }

        long bytesHeld() {
            return buffers.metric().usedHeapMemory() + buffers.metric().usedDirectMemory();
        }

        @Override
        public void write(ByteBuf frame) {
            try {
                if (frame.readableBytes() == AmqpFraming.PROTOCOL_HEADER_BYTES
                        && frame.getByte(frame.readerIndex()) == 'A') {
                    return;
                }
                AmqpFraming.Header header = AmqpFraming.readHeader(frame);
                if (!header.isHeartbeat()) {
                    written.add(PerformativeCodec.read(frame));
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
            closed = true;
        }

        @Override
        public void expectProtocolHeader() {
        }

        <T> Optional<T> last(Class<T> kind) {
            for (int i = written.size() - 1; i >= 0; i--) {
                if (kind.isInstance(written.get(i))) {
                    return Optional.of(kind.cast(written.get(i)));
                }
            }
            return Optional.empty();
        }

        void clear() {
            written.clear();
        }
    }

    // -- the broker ------------------------------------------------------------------------

    private QueueManager openManager() throws IOException {
        QueueManager opened = QueueManager.open(tempDir, WriteAheadLog.Config.durable(),
                java.time.Clock.systemUTC());
        if (opened.queueStats(ORDERS).isEmpty()) {
            opened.defineQueue(QueueConfig.persistent(ORDERS));
        }
        return opened;
    }

    /**
     * Brings up a connection whose blocking work goes somewhere the test controls.
     *
     * <p>{@link #connect()} runs that work inline, which is what the other tests want. These two
     * care about <em>which thread</em> it runs on, so they supply their own.
     */
    private void connectWithBlocking(java.util.concurrent.Executor blocking) {
        connect();
        driver = new Driver();
        connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(), driver,
                false, "test-" + System.nanoTime(), suspendedLinks, connectionThread, blocking);
        nextDeliveryId = 0;
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open(CONTAINER, null, UInt.of(65_536), UShort.of(16),
                null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1_024), UInt.of(1_024),
                null, null, null, null));
    }

    /** Brings up a connection and a session, as if a client had just dialled in. */
    private void connect() {
        driver = new Driver();
        connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(), driver,
                false, "test-" + System.nanoTime(), suspendedLinks, connectionThread,
                Runnable::run);
        nextDeliveryId = 0;

        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open(CONTAINER, null, UInt.of(65_536), UShort.of(16),
                null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024), UInt.of(16),
                null, null, null));
        perform(new Performative.Flow(UInt.ZERO, UInt.of(4096), UInt.ZERO, UInt.of(4096),
                null, null, null, null, null, null, null));
    }

    @AfterEach
    void close() throws IOException {
        // Before the manager: an apply still queued here is a record it counts as written and
        // not applied, and closing waits for those without a bound.
        connectionThread.drainQuietly(connection);
        if (manager != null) {
            manager.close();
        }
    }

    // -- driving ---------------------------------------------------------------------------

    /**
     * Hands one frame to the connection, then runs whatever that frame owes in answer.
     *
     * <p>A transfer, a disposition and a discharge are each answered once the disk has the record,
     * on the connection's own thread -- which in this test is {@link ConnectionThread}. Draining it
     * here, at the single point every frame goes through, is what keeps the tests below written as
     * though the broker still answered on the spot.
     */
    private void frame(int channel, Performative performative, ByteBuf payload) {
        connection.onPerformative(channel, performative, payload);
        connectionThread.settle(connection);
    }

    private void perform(Performative performative) {
        frame(CHANNEL, performative, Unpooled.EMPTY_BUFFER);
    }

    /**
     * Hands a frame over and settles nothing.
     *
     * <p>For the two tests that need a write left in flight across the next frame -- which is the
     * condition under which a detach that removes a subscription used to deadlock, and which
     * {@link #frame} exists to make invisible everywhere else.
     */
    private void performWithoutSettling(Performative performative) {
        connection.onPerformative(CHANNEL, performative, Unpooled.EMPTY_BUFFER);
    }

    /**
     * Attaches the producing link.
     *
     * @param second whether to ask for two-phase settlement, which is what makes a link resumable
     * @param unsettled what the client believes it has outstanding, or null if it is starting fresh
     */
    private void attach(boolean second, Map<Object, Object> unsettled) {
        perform(new Performative.Attach(LINK, UInt.of(HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(second ? 1 : 0),
                Terminus.of(true, null), Terminus.of(false, ORDERS),
                unsettled, null, UInt.ZERO, null, null, null, null));
    }

    private Performative.Attach attachEcho() {
        return driver.last(Performative.Attach.class).orElseThrow(
                () -> new AssertionError("the broker did not answer the attach"));
    }

    private static byte[] message(String text) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpMessage.ofData(text.getBytes(StandardCharsets.UTF_8)).encode(buffer);
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        } finally {
            buffer.release();
        }
    }

    private static Binary tag(String name) {
        return new Binary(name.getBytes(StandardCharsets.UTF_8));
    }

    /** Sends one message under a tag, returning its delivery id. */
    private long send(Binary deliveryTag, String body, boolean resume) {
        long deliveryId = nextDeliveryId++;
        byte[] encoded = message(body);
        ByteBuf payload = Unpooled.buffer(encoded.length);
        payload.writeBytes(encoded);
        try {
            frame(CHANNEL, new Performative.Transfer(
                    UInt.of(HANDLE), UInt.of(deliveryId), deliveryTag, UInt.ZERO,
                    null, null, null, null, resume ? Boolean.TRUE : null, null, null), payload);
        } finally {
            payload.release();
        }
        return deliveryId;
    }

    /** The sender giving up its claim on a delivery, which is role=sender, settled=true. */
    private void settle(long deliveryId) {
        perform(new Performative.Disposition(Boolean.FALSE, UInt.of(deliveryId),
                UInt.of(deliveryId), Boolean.TRUE, DeliveryState.ACCEPTED, null));
    }

    private Performative.Disposition answer() {
        return driver.last(Performative.Disposition.class).orElseThrow(
                () -> new AssertionError("the broker did not answer the transfer"));
    }

    private int depth() {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    // -- tests -----------------------------------------------------------------------------

    @Test
    @DisplayName("the default settlement mode is unchanged: accepted and settled on the spot")
    void firstModeSettlesImmediately() throws IOException {
        manager = openManager();
        connect();
        attach(false, null);
        assertEquals(0, attachEcho().receiveSettleMode().intValue(),
                "a client that did not ask for two-phase settlement must not be given it");
        assertNull(attachEcho().unsettled());
        driver.clear();

        send(tag("t1"), "order-1", false);

        assertTrue(answer().isSettled(),
                "in the default mode the broker is done with the delivery the moment it accepts it");
        assertEquals(0, manager.unsettledDeliveryCount(),
                "and so it keeps no claim, which is exactly why this mode cannot recover");
        assertEquals(1, depth());
    }

    @Test
    @DisplayName("two-phase settlement leaves the delivery open, and the claim with it")
    void secondModeHoldsTheDeliveryOpen() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        assertEquals(1, attachEcho().receiveSettleMode().intValue(),
                "the broker has to agree to two-phase settlement for the client to rely on it");
        driver.clear();

        long delivery = send(tag("t1"), "order-1", false);

        Performative.Disposition accepted = answer();
        assertFalse(accepted.isSettled(),
                "an unsettled acceptance is the promise that the broker will still know about "
                        + "this delivery if the sender has to ask again");
        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, accepted.state()).code());
        assertEquals(1, manager.unsettledDeliveryCount());
        assertEquals(1, depth());

        settle(delivery);
        assertEquals(0, manager.unsettledDeliveryCount(),
                "once the sender gives up its claim there is nothing left to remember");
    }

    @Test
    @DisplayName("a reattached link is told which of its deliveries already arrived")
    void aReattachedLinkIsToldWhatArrived() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        assertEquals(1, depth());

        // The socket drops with the delivery unsettled: the sender never heard the acceptance.
        connection.onDisconnect();

        connect();
        attach(true, Map.of(tag("t1"), DeliveryState.ACCEPTED));

        Map<Object, Object> held = attachEcho().unsettled();
        assertNotNull(held, "the broker has this delivery and has to say so");
        assertEquals(1, held.size());
        assertTrue(held.containsKey(tag("t1")),
                "the tag the sender asked about must be the tag it is answered about");
        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, held.get(tag("t1"))).code(),
                "the broker stored the message, so the only honest state is accepted");
    }

    @Test
    @DisplayName("a resend of a delivery the broker holds is answered, not stored again")
    void aResendIsNotStoredTwice() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        connection.onDisconnect();

        // A sender that never saw the acceptance resends, which is the only safe thing it can do.
        connect();
        attach(true, Map.of(tag("t1"), DeliveryState.ACCEPTED));
        driver.clear();
        long resent = send(tag("t1"), "order-1", true);

        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, answer().state()).code());
        assertEquals(1, depth(), "one send, one resend, one message");
        assertEquals(1, manager.unsettledDeliveryCount());

        settle(resent);
        assertEquals(0, manager.unsettledDeliveryCount());
        assertEquals(1, depth());
    }

    @Test
    @DisplayName("a resend carrying no body at all is still resolved")
    void aBodilessResendIsResolved() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        connection.onDisconnect();

        connect();
        attach(true, Map.of(tag("t1"), DeliveryState.ACCEPTED));
        driver.clear();

        // A sender resuming purely to settle need not send the message again. Decoding the body
        // first would reject the very frame that was about to resolve the delivery.
        long deliveryId = nextDeliveryId++;
        frame(CHANNEL, new Performative.Transfer(
                UInt.of(HANDLE), UInt.of(deliveryId), tag("t1"), UInt.ZERO,
                null, null, null, null, Boolean.TRUE, null, null), Unpooled.EMPTY_BUFFER);

        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, answer().state()).code());
        assertEquals(1, depth());
    }

    @Test
    @DisplayName("the claim survives the broker itself restarting")
    void theClaimSurvivesTheBrokerRestarting() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        assertEquals(1, depth());

        // The failure a producer most often cannot see past: not its own connection, but the broker.
        manager.stopAbruptly();
        manager = openManager();
        assertEquals(1, manager.unsettledDeliveryCount(),
                "the claim has to come back out of the log, or the resend below duplicates");

        connect();
        attach(true, Map.of(tag("t1"), DeliveryState.ACCEPTED));
        assertNotNull(attachEcho().unsettled(),
                "a broker that forgot across a restart would say 'never seen it' and take the "
                        + "message twice");
        driver.clear();
        send(tag("t1"), "order-1", true);

        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, answer().state()).code());
        assertEquals(1, depth(), "still one message, across a kill");
    }

    @Test
    @DisplayName("after settling, the same tag is a new delivery")
    void aSettledTagIsReusable() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        long first = send(tag("t1"), "order-1", false);
        settle(first);

        driver.clear();
        send(tag("t1"), "order-2", false);

        // A tag is only unique among a link's unsettled deliveries. Treating a reused tag as a
        // resend would silently drop a genuine second message.
        assertEquals(2, depth(), "the sender had given this tag up, so it names something new");
        assertEquals(1, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("closing a consumer's link leaves a producer of the same name its claims")
    void aConsumersLinkHasNoClaims() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        perform(new Performative.Attach(LINK, UInt.of(OTHER_HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(1), Terminus.of(true, ORDERS), Terminus.of(false, null),
                null, null, null, null, null, null, null));
        perform(new Performative.Detach(UInt.of(OTHER_HANDLE), Boolean.TRUE, null));
        assertEquals(1, manager.unsettledDeliveryCount());
    }

    // -- a broker that has stopped leading --------------------------------------------------

    /** Sends one claimed delivery and then has the broker stop leading, its log as long as it is. */
    private long sendAndStopLeading() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        long delivery = send(tag("t1"), "order-1", false);
        manager.demote("another-broker");
        driver.clear();
        return delivery;
    }

    /**
     * That the client was told to go elsewhere, and that this broker wrote nothing.
     *
     * <p>A record of its own on a follower stands where its leader's next one belongs.
     */
    private void assertSentElsewhere(long end) {
        Performative.Close close = driver.last(Performative.Close.class).orElseThrow(
                () -> new AssertionError("the client was not told to go elsewhere"));
        assertEquals(AmqpError.CONNECTION_FORCED, close.error().condition());
        assertTrue(driver.last(Performative.Detach.class).isEmpty(),
                "a detach would say the claims were gone");
        assertEquals(end, manager.nextSequence());
        assertEquals(1, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("a broker that has stopped leading does not settle a delivery, and says so")
    void settlingOnAFollower() throws IOException {
        long delivery = sendAndStopLeading();
        long end = manager.nextSequence();
        settle(delivery);
        assertSentElsewhere(end);
    }

    @Test
    @DisplayName("a broker that has stopped leading does not forget a closed link's claims, and says so")
    void closingALinkOnAFollower() throws IOException {
        sendAndStopLeading();
        long end = manager.nextSequence();
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.TRUE, null));
        assertSentElsewhere(end);
    }

    @Test
    @DisplayName("half a message is not kept when its link is closed on a broker that has stopped leading")
    void closingALinkInTheMiddleOfAMessageOnAFollower() throws IOException {
        sendAndStopLeading();
        ByteBuf payload = Unpooled.wrappedBuffer(message("half"));
        frame(CHANNEL, new Performative.Transfer(
                UInt.of(HANDLE), UInt.of(nextDeliveryId++), tag("t2"), UInt.ZERO,
                null, Boolean.TRUE, null, null, null, null, null), payload);
        payload.release();
        assertTrue(driver.bytesHeld() > 0, "the test needs the broker to be holding half a message");
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.TRUE, null));
        assertEquals(0, driver.bytesHeld());
    }

    @Test
    @DisplayName("a broker that has stopped leading does not say what it holds")
    void reattachingToAFollower() throws IOException {
        sendAndStopLeading();
        long end = manager.nextSequence();
        connection.onDisconnect();
        connect();
        attach(true, Map.of(tag("t1"), DeliveryState.ACCEPTED));
        assertSentElsewhere(end);
        assertTrue(driver.last(Performative.Attach.class).isEmpty());
    }

    @Test
    @DisplayName("a resend to a broker that has stopped leading is not accepted")
    void resendingToAFollower() throws IOException {
        sendAndStopLeading();
        long end = manager.nextSequence();
        send(tag("t1"), "order-1", true);
        assertTrue(driver.last(Performative.Disposition.class).isEmpty());
        assertSentElsewhere(end);
    }

    @Test
    @DisplayName("a delivery settled as its write lands on a broker that has just stopped leading")
    void settlingInTheWindowOnAFollower() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        driver.clear();
        long delivery = nextDeliveryId++;
        ByteBuf payload = Unpooled.wrappedBuffer(message("order-1"));
        connection.onPerformative(CHANNEL, new Performative.Transfer(
                UInt.of(HANDLE), UInt.of(delivery), tag("t1"), UInt.ZERO,
                null, null, null, null, null, null, null), payload);
        payload.release();
        performWithoutSettling(new Performative.Disposition(Boolean.FALSE, UInt.of(delivery),
                UInt.of(delivery), Boolean.TRUE, DeliveryState.ACCEPTED, null));
        // The put is applied by the connection's thread and answered by it a task later, and the
        // broker stops leading in between.
        connectionThread.runNext();
        assertEquals(1, manager.unsettledDeliveryCount());
        manager.demote("another-broker");
        long end = manager.nextSequence();
        connectionThread.settle(connection);
        assertSentElsewhere(end);
    }

    @Test
    @DisplayName("closing a link forgets its claims; dropping the connection keeps them")
    void closingALinkForgetsItsClaims() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        assertEquals(1, manager.unsettledDeliveryCount());

        connection.onDisconnect();
        assertEquals(1, manager.unsettledDeliveryCount(),
                "a dropped connection says nothing about whether the sender is coming back");

        connect();
        attach(true, Map.of(tag("t1"), DeliveryState.ACCEPTED));
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.TRUE, null));

        assertEquals(0, manager.unsettledDeliveryCount(),
                "a closing detach says the sender will never resume, so the claims can never be "
                        + "asked about and must not go on pinning the log");
    }

    @Test
    @DisplayName("a suspending detach keeps the claims, because the link may come back")
    void aSuspendingDetachKeepsTheClaims() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);

        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));

        assertEquals(1, manager.unsettledDeliveryCount(),
                "detaching without closing is how AMQP says 'I will be back'");
    }

    @Test
    @DisplayName("a link that did not ask for two-phase settlement claims nothing")
    void firstModeLinksClaimNothing() throws IOException {
        manager = openManager();
        connect();
        attach(false, null);
        send(tag("t1"), "order-1", false);
        send(tag("t1"), "order-2", false);

        // No claims, so no deduplication: the same tag twice is two messages. That is the cost of
        // the cheaper mode and the reason the expensive one exists.
        assertEquals(2, depth());
        assertEquals(0, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("a source asking for durable unsettled state is told what it actually got")
    void durableUnsettledStateOnASourceIsAnswered() throws IOException {
        manager = openManager();
        connect();
        perform(new Performative.Attach("consumer", UInt.of(5), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                new Terminus(true, ORDERS, UInt.of(2), null, null, null, null, null, null, null,
                        null, null),
                Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));

        // Milestone 12 refused this attach outright, on the grounds that echoing the field would be
        // a promise. That conflated echoing the field with echoing the value asked for: AMQP's own
        // mechanism is for the sender to state what it will do, and 1 states it exactly -- the node
        // is durable, its unsettled state is not. Refusing denied the client a link it can use.
        assertNull(driver.last(Performative.Detach.class).orElse(null),
                "the link is usable, so there is nothing to refuse");
        assertEquals(1, attachEcho().source().durable().longValue(),
                "the node and its configuration survive a restart; the unsettled state does not");
        assertFalse(driver.closed);
    }

    @Test
    @DisplayName("a sending link may ask for durable unsettled state, and is given it")
    void durableUnsettledStateOnATargetIsHonoured() throws IOException {
        manager = openManager();
        connect();
        perform(new Performative.Attach(LINK, UInt.of(HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(1),
                Terminus.of(true, null),
                new Terminus(false, ORDERS, UInt.of(2), null, null, null, null, null, null, null,
                        null, null),
                null, null, UInt.ZERO, null, null, null, null));

        assertNull(driver.last(Performative.Detach.class).orElse(null),
                "this is the direction the broker does keep, so there is nothing to refuse");
        assertEquals(1, attachEcho().receiveSettleMode().intValue());
        driver.clear();
        send(tag("t1"), "order-1", false);
        assertEquals(1, manager.unsettledDeliveryCount());
    }

    @Test
    @DisplayName("a filter this broker does not apply is dropped from the echo")
    void unappliedFiltersAreNotEchoed() throws IOException {
        manager = openManager();
        connect();
        Symbol selectorName = Symbol.of("selector");
        Symbol noLocalName = Symbol.of("no-local");
        Map<Symbol, Object> asked = Map.of(
                selectorName,
                new Described(Symbol.of("apache.org:selector-filter:string"), "colour = 'red'"),
                noLocalName,
                new Described(Symbol.of("apache.org:no-local-filter:list"), List.of()));
        perform(new Performative.Attach("consumer", UInt.of(5), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                new Terminus(true, ORDERS, null, null, null, null, null, null, asked, null,
                        null, null),
                Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));

        assertNull(driver.last(Performative.Detach.class).orElse(null),
                "an unknown filter is not a reason to refuse the link");
        Map<Symbol, Object> echoed = attachEcho().source().filter();

        // AMQP has the sender report the filter it applied, not the filter it was handed. This
        // broker applies the selector and nothing else, so no-local has to be missing here. If it
        // came back the client would read a queue it believes excludes its own messages, and would
        // be wrong about every one it then saw -- a silent wrong answer, which is the worst kind.
        assertNotNull(echoed, "the selector was applied, so there is a filter to report");
        assertTrue(echoed.containsKey(selectorName), "the applied filter is reported: " + echoed);
        assertFalse(echoed.containsKey(noLocalName),
                "no-local was not applied and must not be claimed: " + echoed);
        assertEquals(1, echoed.size(), "nothing else belongs in the echo: " + echoed);
    }

    @Test
    @DisplayName("a receiver that applies no filter is told so by an absent one")
    void anUnappliedOnlyFilterIsEchoedAsNothing() throws IOException {
        manager = openManager();
        connect();
        Map<Symbol, Object> asked = Map.of(Symbol.of("no-local"),
                new Described(Symbol.of("apache.org:no-local-filter:list"), List.of()));
        perform(new Performative.Attach("consumer", UInt.of(6), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                new Terminus(true, ORDERS, null, null, null, null, null, null, asked, null,
                        null, null),
                Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));

        assertNull(driver.last(Performative.Detach.class).orElse(null));
        assertNull(attachEcho().source().filter(),
                "no filter was applied, and an absent field is how AMQP says that");
    }

    @Test
    @DisplayName("an untagged delivery is stored, and claims nothing")
    void untaggedDeliveriesClaimNothing() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        driver.clear();

        long deliveryId = nextDeliveryId++;
        byte[] encoded = message("order-1");
        ByteBuf payload = Unpooled.buffer(encoded.length);
        payload.writeBytes(encoded);
        try {
            frame(CHANNEL, new Performative.Transfer(
                    UInt.of(HANDLE), UInt.of(deliveryId), null, UInt.ZERO,
                    null, null, null, null, null, null, null), payload);
        } finally {
            payload.release();
        }

        // There is no name to claim it under, so it is an ordinary delivery. Stored rather than
        // refused: the sender has simply declined a guarantee it was offered.
        assertEquals(1, depth());
        assertEquals(0, manager.unsettledDeliveryCount());
        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, answer().state()).code());
    }

    @Test
    @DisplayName("the number of claims a sender may hold is capped, and the refusal says so")
    void claimsAreCapped() throws IOException {
        manager = openManager();
        manager.limitUnsettledDeliveries(2);
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        send(tag("t2"), "order-2", false);
        driver.clear();

        send(tag("t3"), "order-3", false);

        Described state = assertInstanceOf(Described.class, answer().state());
        assertEquals(DeliveryState.REJECTED_CODE, state.code(),
                "the third delivery is refused, not quietly dropped");
        Described error = (Described) ((List<?>) state.value()).get(0);
        assertEquals(Symbol.of("amqp:resource-limit-exceeded"),
                ((List<?>) error.value()).get(0),
                "a sender that never settles is hitting a resource limit and should read one");
        assertEquals(2, depth());
        assertFalse(driver.closed);
    }

    @Test
    @DisplayName("two links of one container keep their claims apart")
    void linksAreIndependent() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        perform(new Performative.Attach("other-producer", UInt.of(9), Boolean.FALSE,
                UByte.of(0), UByte.of(1), Terminus.of(true, null), Terminus.of(false, ORDERS),
                null, null, UInt.ZERO, null, null, null, null));

        send(tag("t1"), "order-1", false);
        long deliveryId = nextDeliveryId++;
        byte[] encoded = message("order-2");
        ByteBuf payload = Unpooled.buffer(encoded.length);
        payload.writeBytes(encoded);
        try {
            frame(CHANNEL, new Performative.Transfer(
                    UInt.of(9), UInt.of(deliveryId), tag("t1"), UInt.ZERO,
                    null, null, null, null, null, null, null), payload);
        } finally {
            payload.release();
        }

        // The same tag on two links is two deliveries: a tag is named within a link, not within a
        // connection. Sharing them would have one producer silencing another's messages.
        assertEquals(2, depth());
        assertEquals(2, manager.unsettledDeliveryCount());
        assertEquals(1, manager.unsettledDeliveries(CONTAINER, LINK).size());
        assertEquals(1, manager.unsettledDeliveries(CONTAINER, "other-producer").size());
    }

    @Test
    @DisplayName("a claim belongs to the container that made it")
    void claimsBelongToTheirContainer() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);
        connection.onDisconnect();

        // A different application reattaching a link of the same name is a different sender, and
        // must not be handed another sender's deliveries -- nor have its own swallowed.
        driver = new Driver();
        connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(), driver,
                false, "test-other", suspendedLinks, connectionThread,
                Runnable::run);
        nextDeliveryId = 0;
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open("some-other-service", null, UInt.of(65_536), UShort.of(16),
                null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024), UInt.of(16),
                null, null, null));
        perform(new Performative.Flow(UInt.ZERO, UInt.of(4096), UInt.ZERO, UInt.of(4096),
                null, null, null, null, null, null, null));
        attach(true, null);

        assertNull(attachEcho().unsettled(),
                "this container has sent nothing, whatever it called its link");
        driver.clear();
        send(tag("t1"), "order-2", true);
        assertEquals(2, depth(), "and its message is its own");
    }

    @Test
    @DisplayName("resuming a delivery the broker never had stores it rather than losing it")
    void resumingSomethingUnknownStoresIt() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        driver.clear();

        send(tag("t1"), "order-1", true);

        // The sender is wrong about what this broker holds. Believing it would mean dropping a
        // message on its say-so; a message stored twice can be deduplicated downstream, one that
        // was never stored cannot be recovered at all.
        assertEquals(1, depth());
        assertEquals(DeliveryState.ACCEPTED_CODE,
                assertInstanceOf(Described.class, answer().state()).code());
    }

    @Test
    @DisplayName("a settlement for a delivery nobody is holding is ignored quietly")
    void anUnknownSettlementIsIgnored() throws IOException {
        manager = openManager();
        connect();
        attach(true, null);
        send(tag("t1"), "order-1", false);

        settle(999);

        assertEquals(1, manager.unsettledDeliveryCount(),
                "a stray settlement must not release somebody else's claim");
        assertFalse(driver.closed);
    }

    // -- unsubscribing, which arrives as a link ----------------------------------------------

    private static final String TOPIC = "orders/eu/new";
    private static final String SUBSCRIBER = "billing";

    /** The durable subscription name {@code AmqpConnection} composes for {@link #SUBSCRIBER}. */
    private static final String SUBSCRIPTION = "amqp|" + CONTAINER + "|" + SUBSCRIBER;

    /** Attaches a receiving link to {@link #TOPIC}, asking for a durable subscription. */
    private void attachSubscriber() {
        perform(new Performative.Attach(SUBSCRIBER, UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                new Terminus(true, TOPIC, UInt.of(2), Terminus.EXPIRY_NEVER, null, null, null,
                        null, null, null, null, List.of(Symbol.of("topic"))),
                Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
    }

    /**
     * Attaches a link with no source element at all, which is how AMQP asks about a subscription by
     * name alone -- and, followed by a closing detach, how it asks for the subscription to go.
     */
    private void attachByNameOnly() {
        perform(new Performative.Attach(SUBSCRIBER, UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                null, Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
    }

    @Test
    @DisplayName("an attach with no source at all is answered with the subscription the broker holds")
    void aNamelessAttachIsAnsweredWithTheNode() throws IOException {
        manager = openManager();
        connect();
        attachSubscriber();
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));

        attachByNameOnly();

        // An attach reply whose terminus is null is AMQP's way of saying the node does not exist,
        // and a peer told that waits for the detach a refusal must carry. Describing the node back
        // is what lets the client go on to close the link -- which is the only reason it attached.
        Terminus echoed = attachEcho().source();
        assertNotNull(echoed, "the broker answered an attach it accepted with no source at all");
        assertEquals(TOPIC, echoed.address());
        assertTrue(echoed.capabilities().contains(Symbol.of("topic")),
                "the node is a topic, and the echo is where a client learns that");
        assertNull(driver.last(Performative.Detach.class).orElseThrow().error(),
                "a refused attach is detached with the reason; this one carried none, so it was"
                        + " accepted -- the detach here is the echo of the suspending one above");
    }

    @Test
    @DisplayName("a detach that does not close leaves the subscription alone")
    void aSuspendingDetachDoesNotUnsubscribe() throws IOException {
        manager = openManager();
        connect();
        attachSubscriber();
        assertTrue(manager.subscription(SUBSCRIPTION).isPresent(), "the subscription was not made");
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));

        attachByNameOnly();
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));

        // Detaching without closing suspends a link; AMQP gives a client that right and says
        // nothing about the node going with it. Only the closing detach is the unsubscribe, so a
        // client that attached to delete a subscription and then changed its mind still has one --
        // and a durable subscriber that suspends its link mid-session does not come back to find
        // every message it had accumulated thrown away.
        assertTrue(manager.subscription(SUBSCRIPTION).isPresent(),
                "a detach that did not close took the durable subscription with it");
    }

    @Test
    @DisplayName("removing a subscription is handed off, not run on the connection's own thread")
    void theRemovalIsHandedOff() throws IOException {
        manager = openManager();
        List<Runnable> handedOff = new ArrayList<>();
        // An executor that records and never runs. If the connection removes the subscription on its
        // own thread instead, the work arrives nowhere and the subscription is gone by the time this
        // test looks -- which is how this reads the difference.
        connectWithBlocking(handedOff::add);
        attachSubscriber();
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));
        attachByNameOnly();
        driver.clear();

        performWithoutSettling(new Performative.Detach(UInt.of(HANDLE), Boolean.TRUE, null));

        assertEquals(1, handedOff.size(), "the removal was not handed to the blocking executor");
        assertTrue(manager.subscription(SUBSCRIPTION).isPresent(),
                "the removal ran on the connection's own thread, which is the deadlock");
        // And the client has not been answered yet: JMS says a subscription is gone once unsubscribe
        // returns, and unsubscribe returns when this detach arrives.
        assertTrue(driver.last(Performative.Detach.class).isEmpty(),
                "the detach was answered before the subscription had actually gone");

        handedOff.get(0).run();
        connectionThread.drainQuietly(connection);

        assertTrue(manager.subscription(SUBSCRIPTION).isEmpty());
        assertNotNull(driver.last(Performative.Detach.class).orElse(null),
                "the detach was never answered");
    }

    @Test
    @DisplayName("a detach removes a subscription even with one of its own applies still queued")
    void aDetachRemovesASubscriptionWithAnApplyQueued() throws Exception {
        manager = openManager();
        ExecutorService blocking = Executors.newSingleThreadExecutor();
        try {
            connectWithBlocking(blocking);
            attachSubscriber();
            perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));

            // A second link, with a transfer whose apply is left sitting on the connection's thread.
            // This is the whole condition: removing a subscription waits for every appended record to
            // be applied, and this one cannot be applied until the test drains that thread. Done on
            // the connection's own thread, the wait would be for work only that thread can run, and
            // the broker would stop here for ever.
            perform(new Performative.Attach(LINK, UInt.of(OTHER_HANDLE), Boolean.FALSE,
                    UByte.of(0), UByte.of(0),
                    Terminus.of(true, null), Terminus.of(false, ORDERS),
                    null, null, UInt.ZERO, null, null, null, null));
            byte[] encoded = message("order-1");
            ByteBuf payload = Unpooled.buffer(encoded.length);
            payload.writeBytes(encoded);
            try {
                connection.onPerformative(CHANNEL, new Performative.Transfer(
                        UInt.of(OTHER_HANDLE), UInt.of(0), tag("t1"), UInt.ZERO,
                        null, null, null, null, null, null, null), payload);
            } finally {
                payload.release();
            }
            assertTrue(connection.writesInFlight() > 0, "the transfer was already applied");

            // Nameless attach and closing detach, both without settling, so the transfer's apply is
            // still sitting on the connection's thread when the removal starts.
            performWithoutSettling(new Performative.Attach(SUBSCRIBER, UInt.of(HANDLE),
                    Boolean.TRUE, UByte.of(0), UByte.of(0),
                    null, Terminus.of(false, null),
                    null, null, UInt.ZERO, null, null, null, null));
            performWithoutSettling(new Performative.Detach(UInt.of(HANDLE), Boolean.TRUE, null));

            // Settling runs the apply, which releases the removal, which answers the detach.
            connectionThread.settle(connection);
            blocking.shutdown();
            assertTrue(blocking.awaitTermination(10, TimeUnit.SECONDS),
                    "the removal never finished");
            connectionThread.drainQuietly(connection);

            assertTrue(manager.subscription(SUBSCRIPTION).isEmpty(),
                    "the subscription should be gone, which is what JMS's unsubscribe promises");
        } finally {
            blocking.shutdownNow();
        }
    }

    @Test
    @DisplayName("a closing detach on a nameless attach is the unsubscribe")
    void aClosingDetachUnsubscribes() throws IOException {
        manager = openManager();
        connect();
        attachSubscriber();
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.FALSE, null));

        attachByNameOnly();
        perform(new Performative.Detach(UInt.of(HANDLE), Boolean.TRUE, null));

        assertTrue(manager.subscription(SUBSCRIPTION).isEmpty(),
                "the subscription should be gone, which is what JMS's unsubscribe promises");
    }
}
