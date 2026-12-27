package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a returned delivery counts against the message, and what it does not.
 *
 * <h2>The problem this is about</h2>
 *
 * <p>A consumer's backout count decides when a message is dead-lettered, so it had better mean
 * something. It used to be advanced by every delivery that came back for any reason, including a
 * connection simply dropping — and a client's prefetch makes that disastrous. Qpid's JMS client asks
 * for a thousand messages by default, so a dropped socket returns a thousand deliveries at once, of
 * which the application has seen a handful. At the default limit of five, five reconnections would
 * dead-letter a queue's worth of work nobody had ever looked at.
 *
 * <p>So a return now advances one of two counts. A consumer reporting a failure —
 * {@code rejected}, or {@code modified} with {@code delivery-failed} — is the message's problem and
 * advances the backout count. A consumer that said nothing at all advances a count of its own,
 * against a much larger limit, because the broker cannot tell a delivery that failed from one that
 * was never read.
 */
class AmqpBackoutCountTest {

    private static final String ORDERS = "ORDERS";
    private static final String DLQ = "ORDERS.DLQ";
    private static final String CONTAINER = "fulfilment-service";
    private static final int CHANNEL = 0;
    private static final long HANDLE = 0;

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private Driver driver;
    private AmqpConnection connection;
    private final ConnectionThread connectionThread = new ConnectionThread();

    private final AmqpLinkRegistry suspendedLinks = new AmqpLinkRegistry();

    /** Collects the deliveries the broker writes. */
    private static final class Driver implements AmqpConnection.Output {

        private final List<Performative.Transfer> transfers = new ArrayList<>();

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
                if (header.isHeartbeat()) {
                    return;
                }
                if (PerformativeCodec.read(frame) instanceof Performative.Transfer transfer) {
                    transfers.add(transfer);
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

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir);
        // Two reported failures dead-letter; ten unanswered deliveries do. Both small, so a test can
        // reach either without a hundred iterations, and far enough apart to tell which one bit.
        manager.defineQueue(new QueueConfig(ORDERS, true, 2, 10, DLQ, Duration.ofSeconds(30)));
        connect();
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

    /** A fresh connection with a consuming link attached and credit granted. */
    private void connect() {
        driver = new Driver();
        connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(), driver,
                false, "test-" + System.nanoTime(), suspendedLinks, connectionThread,
                Runnable::run);
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open(CONTAINER, null, UInt.of(AmqpConnection.MAX_FRAME_SIZE),
                UShort.of(16), null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(4096), UInt.of(4096), UInt.of(16),
                null, null, null));
        perform(new Performative.Flow(UInt.ZERO, UInt.of(4096), UInt.ZERO, UInt.of(4096),
                null, null, null, null, null, null, null));
        perform(new Performative.Attach("orders-consumer", UInt.of(HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0), Terminus.of(true, ORDERS), Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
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

    /**
     * Grants credit, which is what makes the broker deliver.
     *
     * <p>A test that wants to see where a returned message lands has to stop granting credit first:
     * a consumer with credit left is handed the message again the moment it comes back, and the test
     * would find it in flight and conclude it was never requeued.
     */
    private void grant(int credit) {
        perform(new Performative.Flow(UInt.ZERO, UInt.of(4096), UInt.ZERO, UInt.of(4096),
                UInt.of(HANDLE), UInt.ZERO, UInt.of(credit), null, null, null, null));
    }

    /** The consumer reporting an outcome for one delivery. */
    private void dispose(long deliveryId, Object state) {
        perform(new Performative.Disposition(Boolean.TRUE, UInt.of(deliveryId),
                UInt.of(deliveryId), Boolean.TRUE, state, null));
    }

    private long put(String body) throws IOException {
        return manager.put(ORDERS, body.getBytes(StandardCharsets.UTF_8));
    }

    /** Takes the message off the queue to read its counts, then puts it back untouched. */
    private Message peek() throws IOException {
        Message message = manager.get(ORDERS).orElseThrow();
        manager.release(ORDERS, message.id());
        return message;
    }

    private int depth() {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    // -- tests -------------------------------------------------------------------------------

    @Test
    @DisplayName("a dropped connection blames nobody for what it was holding")
    void aDroppedConnectionCountsNoFailure() throws IOException {
        put("order-1");
        grant(10);
        assertEquals(1, driver.transfers.size());

        connection.onDisconnect();

        Message returned = peek();
        assertEquals(0, returned.redeliveryCount(),
                "the consumer reported nothing, so nothing is held against the message");
        assertEquals(1, returned.abandonedCount(), "the delivery happened, and is counted as one");
        assertTrue(returned.isRedelivered(),
                "a consumer must still be told this may be a message it has seen before");
    }

    @Test
    @DisplayName("a prefetch lost to a dropped socket is not a queue of failures")
    void aLostPrefetchIsNotCountedAsFailures() throws IOException {
        // The shape of the real thing, in miniature: a consumer asks for far more than it can work
        // through, and the connection goes. Qpid's client asks for a thousand by default.
        for (int i = 0; i < 20; i++) {
            put("order-" + i);
        }
        grant(20);
        assertEquals(20, driver.transfers.size(), "all of them are out at once, as a prefetch is");

        connection.onDisconnect();

        assertEquals(20, depth(), "all of them come back");
        for (int i = 0; i < 20; i++) {
            Message message = manager.get(ORDERS).orElseThrow();
            assertEquals(0, message.redeliveryCount(),
                    "message " + message.id() + " was never tried by anybody");
            assertEquals(1, message.abandonedCount());
        }
        assertTrue(manager.queueStats(DLQ).isEmpty(), "and none of them is poison");
    }

    @Test
    @DisplayName("a lost prefetch comes back for one force, not one per delivery")
    void aLostPrefetchComesBackForOneForce() throws IOException {
        // The same case again, counting what it costs rather than what it counts. Each of these
        // returns writes a record carrying the abandonment count, and each used to force it on the
        // spot -- so the broker answered a dropped socket with one fsync per message the client had
        // asked for, in a loop, holding the queue manager's lock throughout.
        for (int i = 0; i < 20; i++) {
            put("order-" + i);
        }
        grant(20);
        assertEquals(20, driver.transfers.size());
        long forcesBefore = manager.forceCount();

        connection.onDisconnect();

        assertEquals(1, manager.forceCount() - forcesBefore,
                "twenty redelivery records, one force");
        assertEquals(20, depth(), "and every message is back");
    }

    @Test
    @DisplayName("reconnecting many times does not dead-letter an untouched message")
    void repeatedReconnectionDoesNotDeadLetterUntouchedWork() throws IOException {
        put("never-looked-at");

        // Five of these used to be enough to dead-letter the message, because the queue tolerates
        // two reported failures and every drop counted as one. This is the defect, in one loop.
        for (int reconnect = 0; reconnect < 8; reconnect++) {
            grant(10);
            assertEquals(1, driver.transfers.size(), "delivered on reconnection " + reconnect);
            connection.onDisconnect();
            connect();
        }

        assertEquals(1, depth(), "the message is still on its queue");
        assertTrue(manager.queueStats(DLQ).isEmpty(),
                "and not on the dead letter queue, because nobody has ever said it failed");
        Message message = peek();
        assertEquals(0, message.redeliveryCount());
        assertEquals(8, message.abandonedCount(), "every delivery is accounted for, though");
    }

    @Test
    @DisplayName("a consumer that never succeeds is still bounded")
    void anEndlesslyVanishingConsumerStillDeadLetters() throws IOException {
        put("kills-its-consumer");

        // The other half of the bargain, and why the count is kept at all rather than dropped. A
        // consumer that crashes on this message every time it starts would otherwise keep the queue
        // stopped for good. Ten abandonments are allowed here, so the eleventh ends it.
        for (int crash = 0; crash < 11; crash++) {
            grant(10);
            connection.onDisconnect();
            connect();
        }

        assertEquals(0, depth());
        assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth(),
                "a message no consumer survives must not block its queue forever");
    }

    @Test
    @DisplayName("a rejection is a reported failure, and counts as one")
    void aRejectionCountsABackout() throws IOException {
        put("cannot-be-parsed");
        grant(1);

        dispose(driver.transfers.get(0).deliveryId().longValue(), DeliveryState.rejected(null));

        Message returned = peek();
        assertEquals(1, returned.redeliveryCount(),
                "the consumer said the message itself is the problem");
        assertEquals(0, returned.abandonedCount());
    }

    @Test
    @DisplayName("a released delivery counts nothing at all")
    void aReleaseCountsNothing() throws IOException {
        put("not-mine-to-handle");
        grant(1);

        dispose(driver.transfers.get(0).deliveryId().longValue(), DeliveryState.RELEASED);

        Message returned = peek();
        assertEquals(0, returned.redeliveryCount(), "released is 'I did not act on this'");
        assertEquals(0, returned.abandonedCount(),
                "and the broker was told so, which is more than a dropped connection says: a "
                        + "client releasing its prefetch on a clean shutdown pays nothing");
        assertFalse(returned.isRedelivered(),
                "nor has it been delivered in any sense the consumer needs to know about");
    }

    @Test
    @DisplayName("a modified delivery counts what it says it does")
    void modifiedCountsOnlyWhenItBlamesTheDelivery() throws IOException {
        put("first");
        put("second");
        grant(2);

        dispose(driver.transfers.get(0).deliveryId().longValue(),
                DeliveryState.modified(true, false, null));
        dispose(driver.transfers.get(1).deliveryId().longValue(),
                DeliveryState.modified(false, false, null));

        Message first = manager.get(ORDERS).orElseThrow();
        Message second = manager.get(ORDERS).orElseThrow();
        assertEquals(1, first.redeliveryCount(), "delivery-failed is a reported failure");
        assertEquals(0, first.abandonedCount());
        assertEquals(0, second.redeliveryCount(),
                "a modified that does not blame the delivery is not a failure");
        assertEquals(0, second.abandonedCount());
    }

    @Test
    @DisplayName("reported failures still dead-letter at their own limit")
    void reportedFailuresStillDeadLetter() throws IOException {
        put("poison");

        // Unchanged, and this is the behaviour the split protects: a message consumers actually try
        // and fail at reaches the dead letter queue quickly, because that count still means what it
        // always meant.
        for (int attempt = 0; attempt < 3; attempt++) {
            grant(1);
            assertEquals(1, driver.transfers.size(), "delivered on attempt " + attempt);
            dispose(driver.transfers.get(0).deliveryId().longValue(), DeliveryState.rejected(null));
            connection.onDisconnect();
            connect();
        }

        assertEquals(0, depth());
        assertEquals(1, manager.queueStats(DLQ).orElseThrow().depth(),
                "three reported failures against a limit of two");
    }
}
