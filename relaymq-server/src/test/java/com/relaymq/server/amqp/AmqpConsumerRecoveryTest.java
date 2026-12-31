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
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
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
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Link recovery in the consuming direction: a consumer getting its own deliveries back.
 *
 * <h2>What this is for</h2>
 *
 * <p>A consumer whose connection drops is normally answered by putting its messages back on the
 * queue, where another consumer takes them. That is correct and it is at-least-once, but it makes a
 * network blip indistinguishable from a consumer that failed, and the same work gets done twice.
 * What a client can ask for instead is to be waited for: its deliveries stay exactly where they
 * are, nobody else is offered them, and if it reattaches the same link inside its hold it is handed
 * the very same deliveries under the very same tags.
 *
 * <h2>Why it is driven frame by frame</h2>
 *
 * <p>For the same reason {@link AmqpLinkRecoveryTest} is, and more so. Nothing in JMS can ask for
 * this: there are no link names, no delivery tags and no resume in that API. The frames here are
 * built and read by hand against the specification rather than against a convenient client.
 *
 * <h2>The default is the important half</h2>
 *
 * <p>Several of these tests assert that nothing is held. AMQP's default expiry policy is
 * {@code session-end}, which a dropped connection satisfies, so a client gets today's behaviour
 * unless it says otherwise -- and that matters, because Qpid's client prefetches a thousand
 * messages by default and a broker that kept every dropped link's prefetch would answer a bad
 * afternoon on the network by making its queues stop moving.
 */
class AmqpConsumerRecoveryTest {

    private static final String ORDERS = "ORDERS";
    private static final String CONTAINER = "fulfilment-service";
    private static final String LINK = "orders-consumer";
    private static final int CHANNEL = 0;
    private static final long HANDLE = 0;

    /** The queue's lease, which a held delivery outlives and a resumed one restarts. */
    private static final Duration LEASE = Duration.ofSeconds(30);

    @TempDir
    Path tempDir;

    private final TestClock clock = new TestClock(Instant.ofEpochMilli(1_700_000_000_000L));

    private QueueManager manager;
    private Driver driver;
    private AmqpConnection connection;
    private final ConnectionThread connectionThread = new ConnectionThread();

    /** One broker, so a link suspended on one connection can be found by the next. */
    private final AmqpLinkRegistry suspendedLinks = new AmqpLinkRegistry();

    /** A clock the test drives, for the one case that turns on the hold running out. */
    private static final class TestClock extends Clock {

        private Instant now;

        TestClock(Instant start) {
            this.now = start;
        }

        void advance(Duration amount) {
            now = now.plus(amount);
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    /** One delivery as it went out: the performative and the bytes that followed it. */
    private record Sent(Performative.Transfer transfer, byte[] body) {

        Binary tag() {
            return transfer.deliveryTag();
        }

        String text() {
            ByteBuf buffer = Unpooled.wrappedBuffer(body);
            try {
                return new String(AmqpMessage.decode(buffer).dataBody(), StandardCharsets.UTF_8);
            } finally {
                buffer.release();
            }
        }

        boolean resumed() {
            return Boolean.TRUE.equals(transfer.resume());
        }
    }

    /** Collects what the connection writes, decoded, keeping each transfer's payload. */
    private static final class Driver implements AmqpConnection.Output {

        private final List<Object> written = new ArrayList<>();
        private final List<Sent> deliveries = new ArrayList<>();

        @Override
        public ByteBufAllocator alloc() {
            return UnpooledByteBufAllocator.DEFAULT;
        }

        @Override
        public void write(ByteBuf frame) {
            try {
                if (frame.readableBytes() == AmqpFraming.PROTOCOL_HEADER_BYTES
                        && frame.getByte(frame.readerIndex()) == 'A') {
                    return;
                }
                AmqpFraming.Header header = AmqpFraming.readHeader(frame);
                if (header.isHeartbeat() || header.type() != AmqpFraming.TYPE_AMQP) {
                    return;
                }
                Performative performative = PerformativeCodec.read(frame);
                written.add(performative);
                if (performative instanceof Performative.Transfer transfer) {
                    byte[] body = new byte[frame.readableBytes()];
                    frame.readBytes(body);
                    deliveries.add(new Sent(transfer, body));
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

        <T> Optional<T> last(Class<T> kind) {
            for (int i = written.size() - 1; i >= 0; i--) {
                if (kind.isInstance(written.get(i))) {
                    return Optional.of(kind.cast(written.get(i)));
                }
            }
            return Optional.empty();
        }

        <T> List<T> all(Class<T> kind) {
            return written.stream().filter(kind::isInstance).map(kind::cast).toList();
        }
    }

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, LEASE));
        connect(CONTAINER);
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

    /** Brings up a fresh connection, as a reconnecting client would. */
    private void connect(String containerId) {
        connect(containerId, null);
    }

    /** The same, as somebody in particular. */
    private void connectAs(String user) {
        connect(CONTAINER, user);
    }

    private void connect(String containerId, String user) {
        driver = new Driver();
        SecurityConfig security = user == null ? SecurityConfig.insecureDevelopment()
                : new SecurityConfig(anyPassword -> new Principal(user, Set.of()),
                        AccessPolicy.allowEverything(), null, true);
        connection = new AmqpConnection(manager, security, driver,
                false, "test-" + System.nanoTime(), suspendedLinks, connectionThread,
                Runnable::run);

        if (user != null) {
            connection.onProtocolHeader(AmqpFraming.SASL_PROTOCOL_HEADER);
            connection.onSaslPerformative(new SaslPerformative.Init(Symbol.of("PLAIN"),
                    tag("\0" + user + "\0password"), null));
        }
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open(containerId, null, UInt.of(AmqpConnection.MAX_FRAME_SIZE),
                UShort.of(16), null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024), UInt.of(16),
                null, null, null));
        perform(new Performative.Flow(UInt.ZERO, UInt.of(4096), UInt.ZERO, UInt.of(4096),
                null, null, null, null, null, null, null));
    }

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

    /** A source that asks to be waited for, for as long as this broker will allow. */
    private static Terminus heldSource(UInt timeoutSeconds) {
        return new Terminus(true, ORDERS, null, Terminus.EXPIRY_NEVER, timeoutSeconds,
                null, null, null, null, null, null, null);
    }

    private static Terminus sourceWith(Symbol expiryPolicy) {
        return new Terminus(true, ORDERS, null, expiryPolicy, null,
                null, null, null, null, null, null, null);
    }

    /** Attaches the consuming link. A receiving client is role=true. */
    private void attach(Terminus source, String linkName) {
        perform(new Performative.Attach(linkName, UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0), source, Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
    }

    private void attach(Terminus source) {
        attach(source, LINK);
    }

    /** Grants credit on the link, which is what makes deliveries flow. */
    private void grant(int credit) {
        perform(new Performative.Flow(UInt.ZERO, UInt.of(1024), UInt.ZERO, UInt.of(1024),
                UInt.of(HANDLE), UInt.ZERO, UInt.of(credit), null, null, null, null));
    }

    /** Attaches with a hold and credit, and takes whatever is on the queue. */
    private void consume(int credit) {
        attach(heldSource(null));
        grant(credit);
    }

    private Performative.Attach attachEcho() {
        return driver.last(Performative.Attach.class).orElseThrow(
                () -> new AssertionError("the broker did not answer the attach"));
    }

    private List<Sent> delivered() {
        return driver.deliveries;
    }

    /** The consumer settling a delivery it has finished with: role=receiver, settled. */
    private void accept(long deliveryId) {
        perform(new Performative.Disposition(Boolean.TRUE, UInt.of(deliveryId),
                UInt.of(deliveryId), Boolean.TRUE, DeliveryState.ACCEPTED, null));
    }

    private void detach(boolean closed) {
        perform(new Performative.Detach(UInt.of(HANDLE), closed ? Boolean.TRUE : Boolean.FALSE, null));
    }

    private static Binary tag(String name) {
        return new Binary(name.getBytes(StandardCharsets.UTF_8));
    }

    private long put(String body) throws IOException {
        return manager.put(ORDERS, body.getBytes(StandardCharsets.UTF_8));
    }

    private int depth() {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    private int inFlight() {
        return manager.queueStats(ORDERS).orElseThrow().inFlight();
    }

    // -- tests -------------------------------------------------------------------------------

    @Test
    @DisplayName("a consumer that asked to be waited for keeps its deliveries")
    void aDroppedConsumerKeepsWhatItHeld() throws IOException {
        put("order-1");
        put("order-2");
        consume(10);
        assertEquals(2, delivered().size());

        connection.onDisconnect();

        assertEquals(2, manager.heldDeliveryCount(), "both are being kept for the link");
        assertEquals(0, depth(), "and neither is back on the queue");
        assertEquals(2, inFlight());
        assertEquals(1, suspendedLinks.suspendedLinkCount());

        // Another consumer, on its own connection, must not be offered them. This is the cost of
        // the feature and the reason it is opt-in: a held delivery is one nobody else can have.
        connect("some-other-service");
        attach(Terminus.of(true, ORDERS), "another-consumer");
        grant(10);
        assertTrue(delivered().isEmpty(), "a held delivery belongs to the link that had it");
    }

    @Test
    @DisplayName("a reattached consumer is handed the same deliveries under the same tags")
    void aReattachedConsumerResumesItsOwnDeliveries() throws IOException {
        put("order-1");
        put("order-2");
        consume(10);
        List<Binary> firstTags = delivered().stream().map(Sent::tag).toList();
        List<String> firstBodies = delivered().stream().map(Sent::text).toList();
        assertEquals(List.of("order-1", "order-2"), firstBodies);

        connection.onDisconnect();
        connect(CONTAINER);
        attach(heldSource(null));

        // The attach's unsettled map is the broker's half of the conversation: these are the
        // deliveries it is still holding for you. No outcome against any of them, because it
        // handed them over and never heard how they went -- which is what it is about to ask again.
        Map<Object, Object> unsettled = attachEcho().unsettled();
        assertNotNull(unsettled, "the broker should report what it is holding");
        assertEquals(2, unsettled.size());
        for (Binary expected : firstTags) {
            assertTrue(unsettled.containsKey(expected),
                    "tag " + expected + " should be reported as still open");
            assertNull(unsettled.get(expected), "there is no outcome to report");
        }
        assertFalse(Boolean.TRUE.equals(attachEcho().incompleteUnsettled()));
        assertTrue(delivered().isEmpty(), "nothing goes out until credit does");

        grant(10);

        assertEquals(2, delivered().size());
        assertEquals(firstTags, delivered().stream().map(Sent::tag).toList(),
                "the same tags: that is how the consumer knows these are its own deliveries");
        assertEquals(firstBodies, delivered().stream().map(Sent::text).toList(),
                "and the same messages, in the same order");
        for (Sent sent : delivered()) {
            assertTrue(sent.resumed(), "every resumed delivery must say so");
        }
        assertEquals(List.of(0L, 1L),
                delivered().stream().map(s -> s.transfer().deliveryId().longValue()).toList(),
                "the ids are new, because ids are numbered within a session and that one has gone");
        assertEquals(0, manager.heldDeliveryCount(), "they are being worked on again");
        assertEquals(0, suspendedLinks.suspendedLinkCount());
    }

    @Test
    @DisplayName("a resumed delivery can then be finished")
    void aResumedDeliveryCanBeAcknowledged() throws IOException {
        put("order-1");
        consume(10);
        connection.onDisconnect();

        connect(CONTAINER);
        attach(heldSource(null));
        grant(10);
        accept(delivered().get(0).transfer().deliveryId().longValue());

        assertEquals(0, depth());
        assertEquals(0, inFlight());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged(),
                "the point of resuming is to let the consumer finish what it started");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalEnqueued(),
                "and the message was enqueued once, however many times it was sent");
    }

    @Test
    @DisplayName("the default expiry policy holds nothing")
    void theDefaultHoldsNothing() throws IOException {
        put("order-1");
        attach(Terminus.of(true, ORDERS));
        grant(10);
        assertEquals(1, delivered().size());

        connection.onDisconnect();

        // session-end is AMQP's default, and a dropped connection satisfies it. This is the
        // behaviour the broker has had since it spoke AMQP at all, and it is unchanged.
        assertEquals(0, manager.heldDeliveryCount());
        assertEquals(0, suspendedLinks.suspendedLinkCount());
        assertEquals(1, depth(), "the message goes straight back on the queue");
    }

    @Test
    @DisplayName("only 'never' asks to be waited for")
    void theOtherExpiryPoliciesHoldNothing() throws IOException {
        for (Symbol policy : List.of(Terminus.EXPIRY_LINK_DETACH, Terminus.EXPIRY_SESSION_END,
                Terminus.EXPIRY_CONNECTION_CLOSE)) {
            put("order");
            connect(CONTAINER);
            attach(sourceWith(policy));
            grant(10);
            assertEquals(1, delivered().size(), "nothing was delivered under " + policy);

            connection.onDisconnect();

            // Every one of these is satisfied by a connection going away, so under any of them the
            // terminus has expired and its deliveries are nobody's.
            assertEquals(0, manager.heldDeliveryCount(), policy + " must not hold anything");
            assertEquals(1, depth(), policy + " must put the message back");
            manager.acknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id());
        }
    }

    @Test
    @DisplayName("a closing detach releases what was being held")
    void closingTheLinkReleasesEverything() throws IOException {
        put("order-1");
        consume(10);

        detach(true);

        // The client has said it will never resume this link. Holding messages for a link nothing
        // can reattach would be holding them forever, so this is AMQP's own bound on the mechanism.
        assertEquals(0, manager.heldDeliveryCount());
        assertEquals(0, suspendedLinks.suspendedLinkCount());
        assertEquals(1, depth());
    }

    @Test
    @DisplayName("a suspending detach keeps them")
    void aSuspendingDetachHoldsThem() throws IOException {
        put("order-1");
        consume(10);

        detach(false);

        // Not closed. The client is parking the link, which is exactly the case the specification
        // has a suspended link for, and it may come back for these.
        assertEquals(1, manager.heldDeliveryCount());
        assertEquals(1, suspendedLinks.suspendedLinkCount());
        assertEquals(0, depth());
    }

    @Test
    @DisplayName("a closing detach after a drop releases what was being held")
    void closingAReattachedLinkReleasesTheHeldDeliveries() throws IOException {
        put("order-1");
        consume(10);
        connection.onDisconnect();
        assertEquals(1, manager.heldDeliveryCount());

        // Reattached only to say goodbye properly, which a well-behaved client does on shutdown.
        connect(CONTAINER);
        attach(heldSource(null));
        detach(true);

        assertEquals(0, manager.heldDeliveryCount(), "nothing is kept for a link that is gone");
        assertEquals(0, suspendedLinks.suspendedLinkCount());
        assertEquals(1, depth(), "and the message is available to whoever asks next");
    }

    @Test
    @DisplayName("a closing detach releases what another connection left under the same name")
    void closingALinkReleasesAnotherConnectionsSuspension() throws IOException {
        put("order-1");
        put("order-2");
        consume(1);
        AmqpConnection first = connection;
        assertEquals("order-1", delivered().get(0).text());

        // The same container, the same link name, on a second connection while the first is still
        // up. A client should not do this -- AMQP gives a link name per container per direction --
        // but nothing on the wire stops it, and a broker has to have an answer.
        connect(CONTAINER);
        attach(heldSource(null));
        assertNull(attachEcho().unsettled(), "the first connection has not gone anywhere");
        grant(1);
        assertEquals("order-2", delivered().get(0).text());

        first.onDisconnect();
        assertEquals(1, manager.heldDeliveryCount(), "the first connection's delivery is held");

        detach(true);

        // Closed for good, under the name the suspension is filed under. Whatever is being kept
        // there can never be asked for again, so holding on to it would hold it forever.
        assertEquals(0, manager.heldDeliveryCount());
        assertEquals(0, suspendedLinks.suspendedLinkCount());
        assertEquals(2, depth(), "both messages are back where another consumer can have them");
    }

    @Test
    @DisplayName("the housekeeping sweep gives up a hold that ran out, and the core has the messages")
    void theSweepGivesUpAHoldThatRanOut() throws IOException {
        // What happens in production, in the order it happens in. The core's housekeeping runs first
        // in the tick and reclaims the lapsed leases, because a held delivery's lease carries the
        // same deadline as the suspension; by the time the link sweep runs, the messages are already
        // back and all that is left for it is this registry's record of who they were being kept
        // for. So it gives up the suspension and asks the log for nothing at all.
        for (int i = 0; i < 20; i++) {
            put("order-" + i);
        }
        consume(20);
        connection.onDisconnect();
        assertEquals(1, suspendedLinks.suspendedLinkCount());
        clock.advance(Duration.ofSeconds(61));
        assertEquals(20, manager.runHousekeeping(), "the core reclaims every lapsed hold");
        long forcesBefore = manager.forceCount();

        assertEquals(20, AmqpConnection.sweepExpiredHolds(manager, suspendedLinks));

        assertEquals(0, suspendedLinks.suspendedLinkCount(),
                "nothing may be kept for a link whose hold has run out");
        assertEquals(forcesBefore, manager.forceCount(),
                "the messages were already back, so there was nothing left to write");
        assertEquals(20, depth());
    }

    @Test
    @DisplayName("a sweep that gets there before the core hands the messages back itself")
    void theSweepHandsBackWhatTheCoreHasNotYetReclaimed() throws IOException {
        // The same hold running out, with the core's sweep not yet run -- which is what the release
        // in the link sweep is insurance against. The two deadlines are computed in two places, and
        // if this one ever runs out first these messages are in flight with nobody holding them. One
        // force for the lot of them, as every other teardown gets.
        for (int i = 0; i < 20; i++) {
            put("order-" + i);
        }
        consume(20);
        connection.onDisconnect();
        clock.advance(Duration.ofSeconds(61));
        assertEquals(20, inFlight(), "the core has not swept yet, so they are all still in flight");
        long forcesBefore = manager.forceCount();

        assertEquals(20, AmqpConnection.sweepExpiredHolds(manager, suspendedLinks));

        assertEquals(20, depth(), "every message is back on the queue");
        assertEquals(0, inFlight());
        assertEquals(1, manager.forceCount() - forcesBefore,
                "twenty redelivery records, one force");
        assertEquals(0, suspendedLinks.suspendedLinkCount());
    }

    @Test
    @DisplayName("a hold that has not run out is left exactly where it is")
    void theSweepLeavesALiveHoldAlone() throws IOException {
        put("order-1");
        consume(10);
        connection.onDisconnect();
        clock.advance(Duration.ofSeconds(30));

        assertEquals(0, AmqpConnection.sweepExpiredHolds(manager, suspendedLinks),
                "half way through a sixty-second hold is not the end of it");

        assertEquals(1, suspendedLinks.suspendedLinkCount());
        assertEquals(1, manager.heldDeliveryCount(), "and the delivery is still being kept");
        assertEquals(0, depth());
    }

    @Test
    @DisplayName("a suspension released for good costs one force, not one per delivery")
    void releasingASuspensionForcesOnce() throws IOException {
        // The other way a hold ends, and the same batch: twenty deliveries kept for a link, then a
        // closing detach under that link's name saying nobody will ever ask for them. The broker's
        // own sweep, when a hold simply runs out, calls the same method -- which is why there is one
        // method and one test rather than two of each.
        for (int i = 0; i < 20; i++) {
            put("order-" + i);
        }
        consume(20);
        AmqpConnection first = connection;
        assertEquals(20, delivered().size(), "a prefetch of twenty, all of it out");

        connect(CONTAINER);
        attach(heldSource(null));
        first.onDisconnect();
        assertEquals(20, manager.heldDeliveryCount(), "all twenty are being kept for the link");
        long forcesBefore = manager.forceCount();

        detach(true);

        assertEquals(1, manager.forceCount() - forcesBefore,
                "twenty redelivery records, one force");
        assertEquals(0, manager.heldDeliveryCount(), "nothing is kept for a link that is gone");
        assertEquals(20, depth(), "and every message is back where another consumer can have it");
    }

    @Test
    @DisplayName("the hold the broker granted is echoed back, not the one that was asked for")
    void theGrantedHoldIsEchoedBack() throws IOException {
        attach(heldSource(UInt.of(30)));
        assertEquals(30, attachEcho().source().timeoutSeconds().longValue(),
                "a hold this broker will honour comes back as it was asked for");

        connect(CONTAINER);
        attach(heldSource(null));
        assertEquals(60, attachEcho().source().timeoutSeconds().longValue(),
                "asking for no particular hold gets the default, and is told what it is");

        connect(CONTAINER);
        attach(heldSource(UInt.of(86_400)));
        assertEquals(600, attachEcho().source().timeoutSeconds().longValue(),
                "a day is not on offer: echoing the client's own number back would have it plan "
                        + "around an hold this broker was never going to keep");
    }

    @Test
    @DisplayName("a link that asked for nothing is told nothing about holds")
    void anOrdinaryLinkIsNotToldAboutAHold() throws IOException {
        attach(Terminus.of(true, ORDERS));

        assertNull(attachEcho().source().timeoutSeconds(),
                "a client that did not ask to be waited for is not answered about waiting");
    }

    @Test
    @DisplayName("durable unsettled state on a source is answered with what is actually durable")
    void durableUnsettledStateIsClamped() throws IOException {
        perform(new Performative.Attach(LINK, UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                new Terminus(true, ORDERS, UInt.of(2), Terminus.EXPIRY_NEVER, null,
                        null, null, null, null, null, null, null),
                Terminus.of(false, null), null, null, UInt.ZERO, null, null, null, null));

        // 2 is 'configuration and unsettled state'. The unsettled state is not durable here and
        // saying otherwise would be a promise this broker cannot keep across a restart. Answered
        // with 1 rather than refused: the client can still consume and still resume within a
        // connection's lifetime, and is told in the field whose purpose is to say so.
        assertEquals(1, attachEcho().source().durable().longValue());
        assertTrue(driver.all(Performative.Detach.class).isEmpty(),
                "and the link is not taken away for asking");
        assertEquals(Terminus.EXPIRY_NEVER, attachEcho().source().expiryPolicy(),
                "what it asked for and got is echoed unchanged");
    }

    @Test
    @DisplayName("resumed deliveries go out before anything new")
    void resumedDeliveriesComeFirst() throws IOException {
        put("order-1");
        consume(10);
        Binary resumedTag = delivered().get(0).tag();
        connection.onDisconnect();

        put("order-2");
        connect(CONTAINER);
        attach(heldSource(null));
        grant(10);

        assertEquals(2, delivered().size());
        assertEquals(resumedTag, delivered().get(0).tag(),
                "handing a consumer fresh work while its own unfinished delivery waits would be "
                        + "a poor reading of what it asked for");
        assertEquals("order-1", delivered().get(0).text());
        assertTrue(delivered().get(0).resumed());
        assertEquals("order-2", delivered().get(1).text());
        assertFalse(delivered().get(1).resumed(), "a message never sent before is not a resume");
    }

    @Test
    @DisplayName("a resumed tag is never given to a new delivery")
    void aResumedTagIsNotReusedForANewDelivery() throws IOException {
        for (int i = 0; i < 4; i++) {
            put("order-" + i);
        }
        consume(10);
        assertEquals(4, delivered().size());

        // Finish two of the four, in the middle, so the tags that are still open are not a
        // contiguous run from zero. The tags this broker invents are numbers, and the numbers the
        // resumed ones carry are numbers a new session would reach again -- which is how a consumer
        // ends up holding two different deliveries under one tag.
        accept(delivered().get(0).transfer().deliveryId().longValue());
        accept(delivered().get(2).transfer().deliveryId().longValue());
        Set<Binary> stillOpen = new LinkedHashSet<>(
                List.of(delivered().get(1).tag(), delivered().get(3).tag()));

        connection.onDisconnect();
        for (int i = 0; i < 3; i++) {
            put("fresh-" + i);
        }
        connect(CONTAINER);
        attach(heldSource(null));
        assertEquals(stillOpen, attachEcho().unsettled().keySet());
        grant(10);

        assertEquals(5, delivered().size(), "two resumed and three new");
        List<Binary> tags = delivered().stream().map(Sent::tag).toList();
        assertEquals(5, new LinkedHashSet<>(tags).size(),
                "a delivery tag must be unique among a link's unsettled deliveries, and the two "
                        + "resumed ones are unsettled: " + tags);
        assertEquals(stillOpen.stream().toList(), tags.subList(0, 2));
    }

    @Test
    @DisplayName("a hold that ran out is not reported, and the message is sent as new")
    void aLapsedHoldIsNotReported() throws IOException {
        put("order-1");
        consume(10);
        Binary originalTag = delivered().get(0).tag();
        connection.onDisconnect();
        assertEquals(1, manager.heldDeliveryCount());

        // The hold runs out while the client is away. Housekeeping backs the message out, exactly
        // as it would a lease nobody renewed, and it is available to anybody.
        clock.advance(Duration.ofSeconds(61));
        assertEquals(1, manager.runHousekeeping());
        assertEquals(1, depth());
        assertEquals(0, manager.heldDeliveryCount());

        connect(CONTAINER);
        attach(heldSource(null));

        // Both halves of the hold are measured against the same clock now, so the registry's own
        // record has run out too and it reports nothing. It would report nothing even if it had not:
        // the delivery is no longer the broker's to hand back, and saying otherwise would have the
        // client wait for a delivery that is already somebody else's.
        assertNull(attachEcho().unsettled(), "nothing may be reported that cannot be resumed");

        grant(10);
        assertEquals(1, delivered().size());
        assertFalse(delivered().get(0).resumed(), "this is an ordinary redelivery, not a resume");
        assertEquals("order-1", delivered().get(0).text());
        assertEquals(0, depth(), "and it is in flight again, not still on the queue");
        assertEquals(1, inFlight());

        // The tag this redelivery carries may well be the number the first one carried -- a new
        // link starts its tags from the beginning. That is not a collision: the attach above told
        // the client the broker holds nothing for this link, which is the client's cue to settle
        // its own side, so nothing is unsettled under that tag any more. The tags that may not be
        // reused are the ones still open, which aResumedTagIsNotReusedForANewDelivery covers.
        assertNotNull(originalTag);
    }

    @Test
    @DisplayName("a link that drops again before its credit arrives gives the messages back")
    void droppingBeforeResendingReturnsTheDeliveries() throws IOException {
        put("order-1");
        consume(10);
        connection.onDisconnect();

        // Reattached, told what is being held, and then gone again without ever granting credit.
        connect(CONTAINER);
        attach(heldSource(null));
        assertEquals(1, attachEcho().unsettled().size());
        assertTrue(delivered().isEmpty());
        connection.onDisconnect();

        // Handed back at the attach and never resent. It is an ordinary in-flight message now and
        // goes back like one -- not held again, because nothing on this connection ever sent it.
        assertEquals(0, manager.heldDeliveryCount());
        assertEquals(1, depth(), "a message nobody is working on belongs on the queue");
    }

    @Test
    @DisplayName("a link suspending mid-resend keeps what it sent and gives back what it did not")
    void suspendingMidResendReturnsWhatWasNeverSent() throws IOException {
        // The case with one foot in each half of a link's state, and nothing covered it: a
        // reattached consumer is handed three deliveries back, credit arrives for one of them, and
        // then the connection goes again. The one that went out is in flight and may be held for
        // another attach; the two that never left are the broker's again, and if they are not put
        // back they sit in flight with nobody holding them until their leases lapse.
        put("order-1");
        put("order-2");
        put("order-3");
        consume(10);
        assertEquals(3, delivered().size());
        connection.onDisconnect();
        assertEquals(3, manager.heldDeliveryCount(), "all three are being kept for the link");

        connect(CONTAINER);
        attach(heldSource(null));
        assertEquals(3, attachEcho().unsettled().size(), "and all three are offered back");
        grant(1);
        assertEquals(1, delivered().size(), "credit for one, so one goes out");
        connection.onDisconnect();

        assertEquals(1, manager.heldDeliveryCount(),
                "only the resent delivery is being held for a link that may come back");
        assertEquals(2, depth(), "the two that were never resent belong on the queue");
        assertEquals(1, inFlight(), "and nothing else is in flight");
    }

    @Test
    @DisplayName("two links of one container are kept apart")
    void linksOfTheSameContainerAreIndependent() throws IOException {
        put("order-1");
        attach(heldSource(null), "consumer-a");
        grant(1);
        Binary tagA = delivered().get(0).tag();
        connection.onDisconnect();

        put("order-2");
        connect(CONTAINER);
        attach(heldSource(null), "consumer-b");
        grant(1);
        assertEquals(1, delivered().size());
        assertEquals("order-2", delivered().get(0).text(),
                "a different link name is a different link, and resumes nothing");
        assertFalse(delivered().get(0).resumed());
        connection.onDisconnect();

        assertEquals(2, suspendedLinks.suspendedLinkCount());
        connect(CONTAINER);
        attach(heldSource(null), "consumer-a");
        grant(1);
        assertEquals(1, delivered().size());
        assertEquals(tagA, delivered().get(0).tag(), "and each gets back exactly its own");
        assertEquals("order-1", delivered().get(0).text());
    }

    @Test
    @DisplayName("the same link name under another container resumes nothing")
    void deliveriesBelongToTheirContainer() throws IOException {
        put("order-1");
        consume(10);
        connection.onDisconnect();

        // Same link name, different container. AMQP identifies a link by both, and so must this:
        // two services using the obvious name for their consumer is not a conspiracy.
        connect("a-different-service");
        attach(heldSource(null));

        assertNull(attachEcho().unsettled());
        assertEquals(1, manager.heldDeliveryCount(), "still held for whoever it belongs to");
    }

    @Test
    @DisplayName("the same names on another queue are not handed this one's deliveries, nor let go of them")
    void deliveriesBelongToTheirQueue() throws IOException {
        // A container id and a link name are whatever a client says they are. What somebody was let
        // in to read is a queue, so that has to be part of whose deliveries these are.
        String other = "ELSEWHERE";
        manager.defineQueue(new QueueConfig(other, true, 5, null, LEASE));
        put("order-1");
        consume(10);
        connection.onDisconnect();

        connect(CONTAINER);
        attach(new Terminus(true, other, null, Terminus.EXPIRY_NEVER, null,
                null, null, null, null, null, null, null));
        grant(10);
        assertTrue(delivered().isEmpty(), "read from a queue it did not attach to: " + delivered());
        assertNull(attachEcho().unsettled());
        detach(true);
        connection.onDisconnect();
        assertEquals(1, manager.heldDeliveryCount(), "still kept for the link on the first queue");

        connect(CONTAINER);
        consume(10);
        assertEquals(List.of("order-1"), delivered().stream().map(Sent::text).toList());
        assertTrue(delivered().get(0).resumed());
    }

    @Test
    @DisplayName("nor is another user who gives the same names")
    void deliveriesBelongToTheirUser() throws IOException {
        put("order-1");
        connectAs("alice");
        consume(10);
        connection.onDisconnect();

        connectAs("bob");
        consume(10);
        assertTrue(delivered().isEmpty(), "alice's client asked to be waited for: " + delivered());
        detach(true);
        assertEquals(1, manager.heldDeliveryCount());

        connectAs("alice");
        consume(10);
        assertEquals(List.of("order-1"), delivered().stream().map(Sent::text).toList());
    }

    @Test
    @DisplayName("a topic consumer that is not durable is waited for by its topic")
    void aTopicConsumerResumesToo() throws IOException {
        connect(CONTAINER);
        attach(topicSource("orders/eu"));
        grant(10);
        manager.publish("orders/eu", "order-1".getBytes(StandardCharsets.UTF_8));
        String queue = manager.subscriptions().get(0).queueName();
        connection.onQueueActivity(queue);
        assertEquals(1, delivered().size());
        connection.onDisconnect();

        // Its queue is named after the connection it had, and it comes back on another.
        connect(CONTAINER);
        attach(topicSource("orders/us"));
        grant(10);
        assertTrue(delivered().isEmpty(), "another topic is another link: " + delivered());
        connection.onDisconnect();

        connect(CONTAINER);
        attach(topicSource("orders/eu"));
        grant(10);
        assertEquals(List.of("order-1"), delivered().stream().map(Sent::text).toList());
        assertTrue(delivered().get(0).resumed());

        accept(delivered().get(0).transfer().deliveryId().longValue());
        connection.onDisconnect();
        assertEquals(0, manager.heldDeliveryCount(), "there is nothing left to come back for");
        connect(CONTAINER);
        attach(topicSource("orders/eu"));
        grant(10);
        assertTrue(delivered().isEmpty(), "it was accepted: " + delivered());
    }

    private static Terminus topicSource(String topic) {
        return new Terminus(true, topic, null, Terminus.EXPIRY_NEVER, null,
                null, null, null, null, null, null, List.of(Symbol.of("topic")));
    }

    @Test
    @DisplayName("a second drop holds only what is still open")
    void aSecondDropHoldsOnlyWhatIsStillOpen() throws IOException {
        put("order-1");
        consume(10);
        connection.onDisconnect();
        assertEquals(1, manager.heldDeliveryCount());

        // Reattached, resumed, and dropped again -- but holding something different this time,
        // because the first message was acknowledged in between. The first suspension's contents
        // must not be left behind where nothing will ever ask for them.
        connect(CONTAINER);
        attach(heldSource(null));
        grant(10);
        accept(delivered().get(0).transfer().deliveryId().longValue());
        put("order-2");
        grant(10);
        assertEquals(2, delivered().size());
        connection.onDisconnect();

        assertEquals(1, manager.heldDeliveryCount(), "only the second message is held");
        assertEquals(1, suspendedLinks.suspendedLinkCount());
        assertEquals(0, depth());
    }

    @Test
    @DisplayName("a presettled link holds nothing, because it has nothing to hold")
    void aSettledLinkHoldsNothing() throws IOException {
        put("order-1");
        perform(new Performative.Attach(LINK, UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(1), UByte.of(0), heldSource(null), Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
        grant(10);
        assertEquals(1, delivered().size());

        connection.onDisconnect();

        // At-most-once, because the client asked for it: the message was gone from the queue the
        // moment it was written. There is no unsettled delivery, so there is nothing to keep.
        assertEquals(0, manager.heldDeliveryCount());
        assertEquals(0, depth());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
    }

    @Test
    @DisplayName("a tag this broker never issued resumes nothing")
    void anUnknownTagIsNotResumed() throws IOException {
        put("order-1");

        // The client claims to be holding a delivery. It is not: this broker holds no suspension
        // for this link, and the client's own map is not evidence of one. The attach is answered
        // with what the broker actually holds, which is nothing.
        perform(new Performative.Attach(LINK, UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0), heldSource(null), Terminus.of(false, null),
                Map.of(tag("invented"), DeliveryState.ACCEPTED), null,
                UInt.ZERO, null, null, null, null));

        assertNull(attachEcho().unsettled());
        grant(10);
        assertEquals(1, delivered().size());
        assertFalse(delivered().get(0).resumed());
        assertNotEquals(tag("invented"), delivered().get(0).tag());
    }

    @Test
    @DisplayName("ending the session keeps what the link was holding")
    void endingTheSessionStillHolds() throws IOException {
        put("order-1");
        consume(10);

        perform(new Performative.End(null));

        // A session may end without the link being closed, and the link is what carries the
        // request to be waited for. The connection is still up, and so is the client.
        assertEquals(1, manager.heldDeliveryCount());
        assertEquals(1, suspendedLinks.suspendedLinkCount());
    }

    @Test
    @DisplayName("what is held is counted where an operator will look")
    void heldDeliveriesAreVisible() throws IOException {
        put("order-1");
        put("order-2");
        consume(10);
        assertEquals(0, manager.heldDeliveryCount());
        connection.onDisconnect();

        // Without this an operator sees two messages in flight and no consumer holding them, which
        // looks exactly like a leak and is the first thing they would try to fix.
        assertEquals(2, manager.heldDeliveryCount());
        assertEquals(2, inFlight());
        assertEquals(1, suspendedLinks.suspendedLinkCount());
    }
}
