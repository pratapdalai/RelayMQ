package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.server.HeldCommitter;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AMQP writes that do not hold the connection's thread while the disk catches up.
 *
 * <p>Milestones 17 and 18 did this for the native protocol; this is the same change on the AMQP
 * listener, where it is harder to check from outside. A native client sees one response per command
 * and a force count that gives the mechanism away. An AMQP client sees dispositions, and the
 * promise hiding inside one is a timing claim: <b>the broker must not say {@code accepted} before
 * the record is on the disk.</b> Nothing a client can observe distinguishes a broker that honours
 * that from one that does not, until it is killed.
 *
 * <p>So these tests drive the connection frame by frame, through the {@link AmqpConnection.Output}
 * that exists to be substituted, and hold the continuations in a {@link ConnectionThread} they run
 * by hand. That makes the window visible: the interval after the transfer has been taken and before
 * the disposition is written, which on a real connection is a millisecond or two wide and closes on
 * its own.
 *
 * <p>{@link AmqpInteropTest} remains the proof that any of this works for a client nobody here
 * wrote; it cannot reach the window, because Qpid's client is on the other side of it.
 */
@Timeout(60)
class AmqpContinuationTest {

    private static final String ORDERS = "ORDERS";
    private static final String CONTAINER = "test-container";
    private static final int CHANNEL = 0;
    private static final long COORDINATOR_HANDLE = 0;
    private static final long PRODUCER_HANDLE = 1;
    private static final long CONSUMER_HANDLE = 2;

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private Driver driver;
    private AmqpConnection connection;
    private final ConnectionThread connectionThread = new ConnectionThread();
    private long nextDeliveryId;
    private String ownThread;

    /** Collects what the connection writes, decoded. */
    private static final class Driver implements AmqpConnection.Output {

        private final List<Object> written = new ArrayList<>();

        /**
         * The threads that have written a frame, by name.
         *
         * <p>Checked after every test, because thread confinement is the whole reason a continuation
         * is handed to an executor instead of being run where the log's commit thread left it. An
         * {@link AmqpConnection} synchronises nothing: its links, its transactions, its claims and
         * its session windows are all plain fields, safe only because one thread touches them. Run a
         * continuation on the forcing thread and every test here still passes -- the races are too
         * narrow to lose a frame -- while the broker quietly becomes wrong under load. So the
         * invariant is asserted directly rather than hoped for.
         */
        private final Set<String> writers = ConcurrentHashMap.newKeySet();

        @Override
        public ByteBufAllocator alloc() {
            return UnpooledByteBufAllocator.DEFAULT;
        }

        @Override
        public void write(ByteBuf frame) {
            writers.add(Thread.currentThread().getName());
            try {
                if (frame.readableBytes() == AmqpFraming.PROTOCOL_HEADER_BYTES
                        && frame.getByte(frame.readerIndex()) == 'A') {
                    return;
                }
                AmqpFraming.Header header = AmqpFraming.readHeader(frame);
                if (header.isHeartbeat()) {
                    return;
                }
                written.add(PerformativeCodec.read(frame));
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

        <T> List<T> all(Class<T> kind) {
            return written.stream().filter(kind::isInstance).map(kind::cast).toList();
        }

        <T> Optional<T> last(Class<T> kind) {
            List<T> matching = all(kind);
            return matching.isEmpty()
                    ? Optional.empty()
                    : Optional.of(matching.get(matching.size() - 1));
        }

        void clear() {
            written.clear();
        }
    }

    @BeforeEach
    void open() throws Exception {
        ownThread = Thread.currentThread().getName();
        manager = QueueManager.open(tempDir);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        driver = new Driver();
        connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(), driver,
                false, "test", new AmqpLinkRegistry(), connectionThread,
                Runnable::run);

        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        settled(new Performative.Open(CONTAINER, null, UInt.of(AmqpConnection.MAX_FRAME_SIZE),
                UShort.of(16), null, null, null, null, null, null));
        settled(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024), UInt.of(16),
                null, null, null));
        settled(new Performative.Flow(UInt.ZERO, UInt.of(4096), UInt.ZERO, UInt.of(4096),
                null, null, null, null, null, null, null));
    }

    @AfterEach
    void close() throws IOException {
        connectionThread.drainQuietly(connection);
        Set<String> strangers = new TreeSet<>(driver.writers);
        strangers.remove(ownThread);
        assertTrue(strangers.isEmpty(),
                "every frame must be written by the connection's own thread, and these were not: "
                        + strangers);
        if (manager != null) {
            manager.close();
        }
    }

    // -- driving ---------------------------------------------------------------------------

    /** Hands a frame over and then runs everything it owes in answer. */
    private void settled(Performative performative) {
        connection.onPerformative(CHANNEL, performative, Unpooled.EMPTY_BUFFER);
        connectionThread.settle(connection);
    }

    /** Hands a frame over and leaves whatever it owes outstanding, which is the point here. */
    private void pending(Performative performative) {
        connection.onPerformative(CHANNEL, performative, Unpooled.EMPTY_BUFFER);
    }

    private void attachProducer() {
        settled(new Performative.Attach("producer", UInt.of(PRODUCER_HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(0), Terminus.of(true, null), Terminus.of(false, ORDERS),
                null, null, UInt.ZERO, null, null, null, null));
    }

    /** A producer that settles in two phases, which is the only kind whose deliveries are claimed. */
    private void attachClaimingProducer() {
        settled(new Performative.Attach("producer", UInt.of(PRODUCER_HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(1), Terminus.of(true, null), Terminus.of(false, ORDERS),
                null, null, UInt.ZERO, null, null, null, null));
    }

    private void attachCoordinator() {
        settled(new Performative.Attach("coordinator", UInt.of(COORDINATOR_HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(0), Terminus.of(true, null),
                Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS)),
                null, null, UInt.ZERO, null, null, null, null));
    }

    private void attachConsumer(int credit) {
        settled(new Performative.Attach("consumer", UInt.of(CONSUMER_HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0), Terminus.of(true, ORDERS), Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
        settled(new Performative.Flow(UInt.ZERO, UInt.of(1024), UInt.ZERO, UInt.of(1024),
                UInt.of(CONSUMER_HANDLE), UInt.ZERO, UInt.of(credit), null, null, null, null));
    }

    /** Sends one message with a body, leaving its answer outstanding. */
    private long transferPending(long handle, Object state, byte[] body) {
        long deliveryId = nextDeliveryId++;
        ByteBuf payload = Unpooled.buffer(body.length);
        payload.writeBytes(body);
        try {
            connection.onPerformative(CHANNEL, new Performative.Transfer(
                    UInt.of(handle), UInt.of(deliveryId), Binary.of((byte) deliveryId),
                    UInt.ZERO, null, null, null, state, null, null, null), payload);
        } finally {
            payload.release();
        }
        return deliveryId;
    }

    /** Sends one message with a body and runs whatever it owes in answer. */
    private long transferSettled(long handle, Object state, byte[] body) {
        long deliveryId = transferPending(handle, state, body);
        connectionThread.settle(connection);
        return deliveryId;
    }

    /** Declares a transaction and returns the id the broker handed back. */
    private Binary declareTransaction() {
        attachCoordinator();
        driver.clear();
        transferSettled(COORDINATOR_HANDLE, null, declare());
        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        Described state = assertInstanceOf(Described.class, answer.state());
        assertEquals(Transactions.DECLARED_CODE, state.code(), "expected a declared outcome");
        return (Binary) ((List<?>) state.value()).get(0);
    }

    private static byte[] declare() {
        return encoded(new Described(ULong.of(Transactions.DECLARE_CODE), List.of()));
    }

    private static byte[] discharge(Binary txnId, boolean fail) {
        return encoded(new Described(ULong.of(Transactions.DISCHARGE_CODE), List.of(txnId, fail)));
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

    private static byte[] encoded(Object body) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            new AmqpMessage(null, null, null, null, null,
                    List.of(new Described(ULong.of(AmqpMessage.AMQP_VALUE_CODE), body)), null)
                    .encode(buffer);
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        } finally {
            buffer.release();
        }
    }

    private static boolean isAccepted(Performative.Disposition disposition) {
        return DeliveryState.outcomeOf(disposition.state()).isAccepted();
    }

    // -- the producing direction ---------------------------------------------------------

    @Test
    @DisplayName("a transfer is not accepted until its record is on the disk")
    void aTransferIsAcceptedOnlyOnceItIsDurable() {
        attachProducer();
        driver.clear();

        long delivery = transferPending(PRODUCER_HANDLE, null, message("order-1"));

        // The window the whole change lives in. The broker has taken the transfer, written its
        // record and given its thread back -- and said nothing, because saying 'accepted' here
        // would be a promise about a disk that has not answered yet.
        assertEquals(1, connection.writesInFlight(),
                "the transfer is at the disk and the thread has been given back");
        assertTrue(driver.all(Performative.Disposition.class).isEmpty(),
                "nothing may be said about this delivery before its record is down");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "and the message is not on the queue either");

        connectionThread.settle(connection);

        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        assertTrue(isAccepted(answer), "now it is accepted: " + answer.state());
        assertEquals(delivery, answer.first().longValue());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(0, connection.writesInFlight());
    }

    @Test
    @DisplayName("one link can have far more transfers at the disk than a thread could wait for")
    void manyTransfersAreAtTheDiskAtOnce() throws Exception {
        attachProducer();
        driver.clear();
        int messages = 200;
        long forcesBefore;

        // The committer is held for the sending, so that "at the disk together" is arranged and not
        // left to how long this machine's fsync takes. This test used to send into a free disk and
        // require fewer than fifty forces; a disk quick enough to finish between two transfers gave
        // it fifty-four, with nothing wrong.
        try (HeldCommitter committer = HeldCommitter.hold(manager)) {
            forcesBefore = manager.forceCount();
            for (int i = 0; i < messages; i++) {
                transferPending(PRODUCER_HANDLE, null, message("order-" + i));
            }

            // The reason the milestone exists, stated as a number. A blocking put held this
            // connection's one thread for each force in turn, so two hundred transfers meant two
            // hundred waits one after another; here they are all at the disk together, and the
            // thread that sent them is back here asking.
            assertEquals(messages, connection.writesInFlight());
            assertTrue(driver.all(Performative.Disposition.class).isEmpty());
            assertEquals(forcesBefore, manager.forceCount(), "and the disk has not been asked yet");

            committer.release();
            connectionThread.settle(connection);
        }

        assertEquals(messages, driver.all(Performative.Disposition.class).size(),
                "every transfer is answered, once");
        assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(1, manager.forceCount() - forcesBefore,
                messages + " transfers that were all waiting when the disk came free are one force, "
                        + "not one each");
    }

    @Test
    @DisplayName("a transfer refused before anything is written is rejected without waiting")
    void aRefusedTransferIsRejectedAtOnce() throws Exception {
        // The refusals stay on the connection's thread, in the order the frames arrived. A sender
        // that named a queue this broker does not have is told so immediately -- it has nothing to
        // do with a disk, and deferring it would make a rejected transfer cost more than an
        // accepted one.
        attachProducer();
        // The queue goes after the link was attached to it, which is the only way to reach a
        // transfer the queue manager refuses: an attach naming a queue that does not exist is
        // refused at the attach, long before any transfer.
        manager.deleteQueue(ORDERS);
        driver.clear();

        long delivery = transferPending(PRODUCER_HANDLE, null, message("order-1"));

        assertEquals(0, connection.writesInFlight(), "nothing was written, so nothing waits");
        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        assertFalse(isAccepted(answer), "the transfer must have been rejected: " + answer.state());
        assertEquals(delivery, answer.first().longValue());
    }

    @Test
    @DisplayName("a sender may give its tag up inside the window, and is not left holding a claim")
    void aClaimIsFiledBeforeTheWaitNotAfterIt() {
        attachClaimingProducer();
        driver.clear();

        long delivery = transferPending(PRODUCER_HANDLE, null, message("order-1"));
        // Inside the window, and legally: the sender has no reason to wait for the broker's
        // disposition before giving up a delivery it no longer cares to ask about. File the claim
        // in the continuation instead of here and this frame arrives before the claim does, finds
        // nothing to release, and the broker keeps a claim that pins the log and burns the tag for
        // as long as the link lives.
        pending(new Performative.Disposition(Boolean.FALSE, UInt.of(delivery), UInt.of(delivery),
                Boolean.TRUE, DeliveryState.ACCEPTED, null));
        connectionThread.settle(connection);

        assertEquals(0, manager.unsettledDeliveryCount(),
                "the claim was released by the frame that gave it up");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "and the message itself is on the queue, which settling says nothing about");
    }

    // -- transactions ------------------------------------------------------------------------

    @Test
    @DisplayName("a discharge is not accepted until the commit record is on the disk")
    void aDischargeIsAcceptedOnlyOnceTheCommitIsDurable() {
        Binary txnId = declareTransaction();
        attachProducer();
        transferSettled(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null),
                message("in-txn"));
        driver.clear();
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "nothing of a transaction is on the queue before its discharge");

        long discharge = transferPending(COORDINATOR_HANDLE, null, discharge(txnId, false));

        // The sharpest line in the broker, seen from the AMQP side. The commit record is written and
        // forced, the thread is back, and the client has not been told -- because telling it would
        // be saying the transaction committed, and the queue says otherwise until the apply runs.
        assertEquals(1, connection.writesInFlight());
        assertTrue(driver.all(Performative.Disposition.class).isEmpty(),
                "a discharge may not be accepted before its commit record is down");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "and the transaction must still look entirely uncommitted");

        connectionThread.settle(connection);

        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        assertTrue(isAccepted(answer), "the discharge is accepted: " + answer.state());
        assertEquals(discharge, answer.first().longValue());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "and all of the transaction arrives, together");
    }

    @Test
    @DisplayName("a discharge that rolls back is accepted only once its records are down")
    void aDischargeThatRollsBackWaitsForItsRecords() {
        // A rollback forces too, and for a reason that is not the obvious one: the abort record
        // needs no force at all -- replay drops an uncommitted transaction when it reaches the end
        // of the log -- but the redelivery records a rollback writes for the messages it hands back
        // carry the backout count, and those do.
        Binary txnId = declareTransaction();
        attachProducer();
        transferSettled(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null),
                message("in-txn"));
        driver.clear();

        transferPending(COORDINATOR_HANDLE, null, discharge(txnId, true));

        assertEquals(1, connection.writesInFlight(),
                "the abort record is at the disk and the thread has been given back");
        assertTrue(driver.all(Performative.Disposition.class).isEmpty(),
                "and nothing is said about the discharge until it is down");

        connectionThread.settle(connection);

        assertTrue(isAccepted(driver.last(Performative.Disposition.class).orElseThrow()),
                "and then the discharge is accepted");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "with the transaction's message gone, which is what a rollback means");
    }

    @Test
    @DisplayName("a rollback that wrote nothing is answered without waiting")
    void anEmptyRollbackNeedsNoWait() {
        // A transaction that was declared and never used. Nothing was logged and nothing is in
        // flight, so there is nothing to force and nothing to hand over -- the frame answers itself,
        // which is also the timing this path had before any of it was converted.
        Binary txnId = declareTransaction();
        driver.clear();
        long forcesBefore = manager.forceCount();

        transferPending(COORDINATOR_HANDLE, null, discharge(txnId, true));

        assertEquals(0, connection.writesInFlight(), "nothing was registered, because nothing was written");
        assertEquals(1, driver.all(Performative.Disposition.class).size(),
                "so the answer was already written by the time the frame returned");
        assertEquals(forcesBefore, manager.forceCount(), "and no force was paid for it");
    }

    // -- the consuming direction ----------------------------------------------------------

    @Test
    @DisplayName("a settlement is not confirmed until the acknowledgement is on the disk")
    void aDispositionIsConfirmedOnlyOnceItIsDurable() throws Exception {
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8));
        attachConsumer(10);
        long delivery = driver.all(Performative.Transfer.class).get(0).deliveryId().longValue();
        driver.clear();

        // Unsettled, so the broker owes a settlement back: that frame is the claim under test.
        pending(new Performative.Disposition(Boolean.TRUE, UInt.of(delivery), UInt.of(delivery),
                Boolean.FALSE, DeliveryState.ACCEPTED, null));

        assertEquals(1, connection.writesInFlight(),
                "the acknowledgement is at the disk and the thread has been given back");
        assertTrue(driver.all(Performative.Disposition.class).isEmpty(),
                "the broker must not confirm a settlement its disk has not taken");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                "and in memory the message is still held");

        connectionThread.settle(connection);

        assertEquals(1, driver.all(Performative.Disposition.class).size(),
                "the settlement is confirmed, once");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
    }

    @Test
    @DisplayName("a disposition over a range is answered once, after all of it is on the disk")
    void aRangeIsAnsweredOnceForTheWholeRange() throws Exception {
        int messages = 10;
        for (int i = 0; i < messages; i++) {
            manager.put(ORDERS, ("order-" + i).getBytes(StandardCharsets.UTF_8));
        }
        attachConsumer(messages);
        List<Performative.Transfer> sent = driver.all(Performative.Transfer.class);
        assertEquals(messages, sent.size());
        long first = sent.get(0).deliveryId().longValue();
        long last = sent.get(messages - 1).deliveryId().longValue();
        driver.clear();
        long forcesBefore;

        // Held, so that the ten records are written before any of them is forced on every machine
        // and not only on one whose disk is slower than the loop that writes them.
        try (HeldCommitter committer = HeldCommitter.hold(manager)) {
            forcesBefore = manager.forceCount();
            pending(new Performative.Disposition(Boolean.TRUE, UInt.of(first), UInt.of(last),
                    Boolean.FALSE, DeliveryState.ACCEPTED, null));

            // One frame answers the range, so one continuation waits for it -- not ten.
            assertEquals(1, connection.writesInFlight(),
                    "a range is one thing to answer, however many deliveries it names");
            assertTrue(driver.all(Performative.Disposition.class).isEmpty());
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "not one of them may leave memory before the records are down");

            committer.release();
            connectionThread.settle(connection);
        }

        assertEquals(1, driver.all(Performative.Disposition.class).size(),
                "and the range is answered with a single frame");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
        assertEquals(1, manager.forceCount() - forcesBefore,
                "the " + messages + " acknowledgements in one range are one force between them");
    }

    @Test
    @DisplayName("a release is answered at once, because it writes nothing to wait for")
    void aReleaseNeedsNoWait() throws Exception {
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8));
        // No credit left afterwards, or the broker hands the released message straight back and the
        // queue depth says the wrong thing.
        attachConsumer(1);
        long delivery = driver.all(Performative.Transfer.class).get(0).deliveryId().longValue();
        driver.clear();
        long forcesBefore = manager.forceCount();

        pending(new Performative.Disposition(Boolean.TRUE, UInt.of(delivery), UInt.of(delivery),
                Boolean.FALSE, DeliveryState.RELEASED, null));

        // A lease is a memory idea: releasing one writes no record, so there is no disk in this
        // path and the answer is immediate. Converting it would have added a hand-off for nothing.
        assertEquals(0, connection.writesInFlight());
        assertEquals(1, driver.all(Performative.Disposition.class).size(),
                "the release is confirmed on the spot");
        assertEquals(forcesBefore, manager.forceCount(), "and nothing was forced");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "the message went back on the queue");
    }

    @Test
    @DisplayName("a rejection is confirmed only once its redelivery record is durable")
    void aRejectionWaitsForItsRedeliveryRecord() throws Exception {
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8));
        attachConsumer(1);
        long delivery = driver.all(Performative.Transfer.class).get(0).deliveryId().longValue();
        driver.clear();

        pending(new Performative.Disposition(Boolean.TRUE, UInt.of(delivery), UInt.of(delivery),
                Boolean.FALSE, DeliveryState.rejected(
                        AmqpError.of(AmqpError.INTERNAL_ERROR, "this consumer could not take it")),
                null));

        // Unlike a release, a rejection writes something: the backout count that decides when this
        // message is poison. So the message goes back only once that record is down, and nothing is
        // said to the consumer before it.
        assertEquals(1, connection.writesInFlight(),
                "the redelivery record is at the disk and the thread has been given back");
        assertTrue(driver.all(Performative.Disposition.class).isEmpty(),
                "and the rejection is not confirmed before it");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "the message must not be deliverable again before its count is down");

        connectionThread.settle(connection);

        assertEquals(1, driver.all(Performative.Disposition.class).size(),
                "and then the rejection is confirmed");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(1, manager.get(ORDERS).orElseThrow().redeliveryCount(),
                "with the failed attempt counted, which is what a rejection means");
    }

    @Test
    @DisplayName("an acknowledgement inside a transaction is answered at once, by its commit")
    void aTransactionalSettlementNeedsNoWaitOfItsOwn() throws Exception {
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8));
        Binary txnId = declareTransaction();
        attachConsumer(10);
        long delivery = driver.all(Performative.Transfer.class).get(0).deliveryId().longValue();
        driver.clear();

        pending(new Performative.Disposition(Boolean.TRUE, UInt.of(delivery), UInt.of(delivery),
                Boolean.FALSE, Transactions.transactionalState(txnId, DeliveryState.ACCEPTED),
                null));

        // Its durability is the commit's business, so it has no force of its own to sit behind.
        assertEquals(0, connection.writesInFlight());
        assertEquals(1, driver.all(Performative.Disposition.class).size());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                "and the message is still held until the transaction resolves");
    }

    // -- the promise itself -------------------------------------------------------------

    @Test
    @DisplayName("every transfer this broker accepted is there after a kill")
    void acceptedTransfersSurviveAKill() throws Exception {
        attachProducer();
        driver.clear();
        int messages = 50;
        for (int i = 0; i < messages; i++) {
            transferPending(PRODUCER_HANDLE, null, message("order-" + i));
        }
        connectionThread.settle(connection);

        List<Performative.Disposition> answers = driver.all(Performative.Disposition.class);
        long accepted = answers.stream().filter(AmqpContinuationTest::isAccepted).count();
        assertEquals(messages, accepted, "the test needs accepted transfers to be worth anything");

        // No clean close: each of those dispositions was a promise, and a kill is what tests it.
        manager.stopAbruptly();
        manager = null;

        try (QueueManager reopened = QueueManager.open(tempDir)) {
            assertEquals(messages, reopened.queueStats(ORDERS).orElseThrow().depth(),
                    "every transfer answered with 'accepted' must come back");
        }
    }

    @Test
    @DisplayName("a connection that goes while a write is at the disk does not take the write with it")
    void aDisconnectDoesNotUndoAWriteAlreadyMade() throws Exception {
        attachProducer();
        driver.clear();
        transferPending(PRODUCER_HANDLE, null, message("order-1"));
        assertEquals(1, connection.writesInFlight());

        // The client vanishes in the window. The record is on the log either way, so the message
        // stands; what must not happen is the continuation touching link state that has been handed
        // back, or the broker failing to finish the write at all.
        connection.onDisconnect();
        connectionThread.drainQuietly(connection);

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "the message was written before the connection went, so it is on the queue");
        assertTrue(driver.all(Performative.Disposition.class).isEmpty(),
                "and nothing was written to a connection that has gone: the frame would go nowhere, "
                        + "and the link state it names was handed back by the disconnect");
    }
}
