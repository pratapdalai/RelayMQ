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
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.QueueManager;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transactions over AMQP, driven frame by frame rather than through a client.
 *
 * <h2>Why both this and the interop test</h2>
 *
 * <p>{@link AmqpInteropTest} proves the happy path works against a client nobody here wrote, which
 * is the only test that can prove that. It cannot reach the failure paths: Qpid's client will not
 * discharge a transaction twice, will not name a transaction that was never declared, and will not
 * put a coordinator where a source belongs. Those are precisely the cases where a broker either
 * answers with a reason or goes quiet, and a broker that goes quiet is one a client waits on
 * forever.
 *
 * <p>So this drives {@link AmqpConnection} through its {@link AmqpConnection.Output}, which exists
 * to be substituted, and asserts on the frames that come back.
 */
class AmqpTransactionTest {

    private static final String ORDERS = "ORDERS";
    private static final int CHANNEL = 0;
    private static final long COORDINATOR_HANDLE = 0;
    private static final long PRODUCER_HANDLE = 1;

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private Driver driver;
    private AmqpConnection connection;
    private final ConnectionThread connectionThread = new ConnectionThread();
    private long nextDeliveryId;

    /** Collects what the connection writes, decoded. */
    private static final class Driver implements AmqpConnection.Output {

        private final List<Object> written = new ArrayList<>();
        private boolean closed;

        @Override
        public ByteBufAllocator alloc() {
            return UnpooledByteBufAllocator.DEFAULT;
        }

        @Override
        public void write(ByteBuf frame) {
            try {
                if (frame.readableBytes() == AmqpFraming.PROTOCOL_HEADER_BYTES
                        && frame.getByte(frame.readerIndex()) == 'A') {
                    byte[] header = new byte[AmqpFraming.PROTOCOL_HEADER_BYTES];
                    frame.getBytes(frame.readerIndex(), header);
                    written.add(header);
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
            closed = true;
        }

        @Override
        public void expectProtocolHeader() {
        }

        /** The most recent performative of the given kind. */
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

        void clear() {
            written.clear();
        }
    }

    @BeforeEach
    void open() throws Exception {
        manager = QueueManager.open(tempDir);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        driver = new Driver();
        connection = new AmqpConnection(manager, SecurityConfig.insecureDevelopment(), driver,
                false, "test", new AmqpLinkRegistry(), connectionThread,
                Runnable::run);

        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open("test-container", null, UInt.of(AmqpConnection.MAX_FRAME_SIZE),
                UShort.of(16), null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024), UInt.of(16),
                null, null, null));
        perform(flowGranting(4096));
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
        ByteBuf empty = Unpooled.EMPTY_BUFFER;
        frame(CHANNEL, performative, empty);
    }

    private static Performative.Flow flowGranting(int credit) {
        return new Performative.Flow(UInt.ZERO, UInt.of(credit), UInt.ZERO, UInt.of(credit),
                null, null, null, null, null, null, null);
    }

    private void attachCoordinator() {
        perform(new Performative.Attach("coordinator", UInt.of(COORDINATOR_HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(0), Terminus.of(true, null),
                Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS)),
                null, null, UInt.ZERO, null, null, null, null));
    }

    private void attachProducer() {
        perform(new Performative.Attach("producer", UInt.of(PRODUCER_HANDLE), Boolean.FALSE,
                UByte.of(0), UByte.of(0), Terminus.of(true, null), Terminus.of(false, ORDERS),
                null, null, UInt.ZERO, null, null, null, null));
    }

    private static final long CONSUMER_HANDLE = 2;

    private void attachConsumer() {
        attachConsumer(10);
    }

    /**
     * Attaches a consuming link with a given credit.
     *
     * <p>The credit matters to a test that wants to see where a message lands: a consumer with
     * credit left is handed the message again the moment it comes back, so a test asking 'did it
     * return to the queue' has to stop granting credit first or it will find the message in flight
     * again and conclude the wrong thing.
     */
    private void attachConsumer(int credit) {
        perform(new Performative.Attach("consumer", UInt.of(CONSUMER_HANDLE), Boolean.TRUE,
                UByte.of(0), UByte.of(0), Terminus.of(true, ORDERS), Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
        perform(new Performative.Flow(UInt.ZERO, UInt.of(1024), UInt.ZERO, UInt.of(1024),
                UInt.of(CONSUMER_HANDLE), UInt.ZERO, UInt.of(credit), null, null, null, null));
    }

    /** The delivery id of the message the broker most recently sent us. */
    private long lastDeliveryId() {
        List<Performative.Transfer> sent = driver.all(Performative.Transfer.class);
        assertFalse(sent.isEmpty(), "the broker was expected to deliver something");
        return sent.get(sent.size() - 1).deliveryId().longValue();
    }

    private void dispose(long deliveryId, Object state) {
        perform(new Performative.Disposition(Boolean.TRUE, UInt.of(deliveryId),
                UInt.of(deliveryId), Boolean.TRUE, state, null));
    }

    /** Sends one message, returning the delivery id it was sent under. */
    private long transfer(long handle, Object state, byte[] body) {
        long deliveryId = nextDeliveryId++;
        ByteBuf payload = Unpooled.buffer(body.length);
        payload.writeBytes(body);
        try {
            frame(CHANNEL, new Performative.Transfer(
                    UInt.of(handle), UInt.of(deliveryId), Binary.of((byte) deliveryId),
                    UInt.ZERO, null, null, null, state, null, null, null), payload);
        } finally {
            payload.release();
        }
        return deliveryId;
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

    private static byte[] declare(Binary globalId) {
        return encoded(new Described(ULong.of(Transactions.DECLARE_CODE),
                globalId == null ? List.of() : List.of(globalId)));
    }

    private static byte[] discharge(Binary txnId, boolean fail) {
        return encoded(new Described(ULong.of(Transactions.DISCHARGE_CODE),
                List.of(txnId, fail)));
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

    /** Declares a transaction and returns the id the broker handed back. */
    private Binary declareTransaction() {
        attachCoordinator();
        driver.clear();
        transfer(COORDINATOR_HANDLE, null, declare(null));
        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        Described state = assertInstanceOf(Described.class, answer.state());
        assertEquals(Transactions.DECLARED_CODE, state.code(), "expected a declared outcome");
        List<?> fields = (List<?>) state.value();
        return (Binary) fields.get(0);
    }

    private static Symbol conditionOf(Performative.Disposition disposition) {
        Described state = assertInstanceOf(Described.class, disposition.state());
        assertEquals(DeliveryState.REJECTED_CODE, state.code(),
                "expected a rejection, got descriptor " + state.code());
        Described error = (Described) ((List<?>) state.value()).get(0);
        return (Symbol) ((List<?>) error.value()).get(0);
    }

    // -- tests -----------------------------------------------------------------------------

    @Test
    @DisplayName("a declare is answered with a transaction id")
    void declareReturnsAnId() {
        Binary txnId = declareTransaction();
        assertEquals(8, txnId.length(), "the id this broker hands out is eight bytes");
        assertEquals(1, manager.openTransactionCount());
    }

    @Test
    @DisplayName("work in a transaction is invisible until the commit, and then it is all there")
    void committedWorkAppearsAtOnce() {
        Binary txnId = declareTransaction();
        attachProducer();
        Object state = Transactions.transactionalState(txnId, null);

        transfer(PRODUCER_HANDLE, state, message("one"));
        transfer(PRODUCER_HANDLE, state, message("two"));
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());

        transfer(COORDINATOR_HANDLE, null, discharge(txnId, false));
        assertEquals(2, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("a transactional transfer is accepted inside its transactional state")
    void transactionalWorkIsAcknowledgedAsTransactional() {
        Binary txnId = declareTransaction();
        attachProducer();
        driver.clear();

        transfer(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null), message("one"));

        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        // The outcome has to come back wrapped, or the client cannot tell "on the queue" from
        // "held in your transaction".
        assertEquals(txnId, Transactions.txnIdOf(answer.state()),
                "the acceptance must name the transaction the message went into");
        Described outcome = assertInstanceOf(Described.class,
                Transactions.unwrap(answer.state()));
        assertEquals(DeliveryState.ACCEPTED_CODE, outcome.code());
        assertTrue(answer.isSettled());
    }

    @Test
    @DisplayName("a rolled back transaction leaves the queue as it was")
    void rolledBackWorkDisappears() {
        Binary txnId = declareTransaction();
        attachProducer();
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null), message("doomed"));

        transfer(COORDINATOR_HANDLE, null, discharge(txnId, true));
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("a transfer naming a transaction nobody declared is rejected, by condition")
    void unknownTransactionOnATransferIsRejected() {
        attachProducer();
        driver.clear();

        Binary invented = Transactions.txnId(99);
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(invented, null), message("lost"));

        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        assertEquals(Transactions.UNKNOWN_ID, conditionOf(answer));
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "a message put into a transaction that does not exist must not reach the queue");
        assertFalse(driver.closed, "one bad transfer must not take the connection down");
    }

    @Test
    @DisplayName("discharging a transaction twice is refused the second time")
    void dischargingTwiceIsRefused() {
        Binary txnId = declareTransaction();
        transfer(COORDINATOR_HANDLE, null, discharge(txnId, false));
        driver.clear();

        transfer(COORDINATOR_HANDLE, null, discharge(txnId, false));
        assertEquals(Transactions.UNKNOWN_ID,
                conditionOf(driver.last(Performative.Disposition.class).orElseThrow()),
                "a client that has lost track of its own transaction should be told, not humoured");
    }

    @Test
    @DisplayName("a declare carrying a global transaction id is refused, not downgraded")
    void globalTransactionsAreRefused() {
        attachCoordinator();
        driver.clear();

        transfer(COORDINATOR_HANDLE, null, declare(Binary.of((byte) 1, (byte) 2, (byte) 3)));

        Performative.Disposition answer = driver.last(Performative.Disposition.class).orElseThrow();
        assertEquals(Symbol.of("amqp:not-implemented"), conditionOf(answer),
                "enlisting in a distributed transaction and getting a local one would be worse "
                        + "than being refused");
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("a coordinator where a source belongs is refused, with the link and not the connection")
    void aCoordinatorInTheSourceIsRefused() {
        perform(new Performative.Attach("backwards", UInt.of(7), Boolean.TRUE,
                UByte.of(0), UByte.of(0),
                Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS)),
                Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));

        Performative.Detach detach = driver.last(Performative.Detach.class).orElseThrow();
        assertNotNull(detach.error());
        assertEquals(Symbol.of("amqp:invalid-field"), detach.error().condition());
        assertFalse(driver.closed);
    }

    @Test
    @DisplayName("a pre-settled message to a coordinator detaches the link rather than going quiet")
    void aPresettledCoordinatorMessageDetachesTheLink() {
        attachCoordinator();
        driver.clear();

        // Pre-settled: the client has asked for a transaction id and declined to hear the answer.
        ByteBuf payload = Unpooled.buffer();
        byte[] body = declare(null);
        payload.writeBytes(body);
        try {
            frame(CHANNEL, new Performative.Transfer(
                    UInt.of(COORDINATOR_HANDLE), UInt.of(99), Binary.of((byte) 99), UInt.ZERO,
                    Boolean.TRUE, null, null, null, null, null, null), payload);
        } finally {
            payload.release();
        }

        Performative.Detach detach = driver.last(Performative.Detach.class).orElseThrow();
        assertNotNull(detach.error());
        assertEquals(0, manager.openTransactionCount(),
                "no transaction may be declared that nobody could ever discharge");
        assertFalse(driver.closed);
        // The client answers with a detach of its own. The broker knows which link that is about.
        perform(new Performative.Detach(UInt.of(COORDINATOR_HANDLE), Boolean.TRUE, null));
        assertFalse(driver.closed);
    }

    @Test
    @DisplayName("detaching the coordinator rolls back what it was holding")
    void detachingTheCoordinatorRollsBack() {
        Binary txnId = declareTransaction();
        attachProducer();
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null), message("orphan"));

        perform(new Performative.Detach(UInt.of(COORDINATOR_HANDLE), Boolean.TRUE, null));

        assertEquals(0, manager.openTransactionCount(),
                "there is no longer any link a discharge could arrive on");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("ending the session rolls back what it was holding")
    void endingTheSessionRollsBack() {
        Binary txnId = declareTransaction();
        attachProducer();
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null), message("orphan"));

        perform(new Performative.End(null));

        assertEquals(0, manager.openTransactionCount());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("closing the connection rolls back every session's transactions")
    void closingRollsBackEverything() {
        Binary txnId = declareTransaction();
        attachProducer();
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null), message("orphan"));

        perform(new Performative.Close(null));

        assertEquals(0, manager.openTransactionCount());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertTrue(driver.closed);
    }

    @Test
    @DisplayName("a dropped socket rolls back whatever was open on it")
    void aDroppedConnectionRollsBack() {
        Binary txnId = declareTransaction();
        attachProducer();
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(txnId, null), message("orphan"));

        connection.onDisconnect();

        assertEquals(0, manager.openTransactionCount());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a message to a coordinator that is neither a declare nor a discharge is rejected")
    void nonsenseToACoordinatorIsRejected() {
        attachCoordinator();
        driver.clear();

        transfer(COORDINATOR_HANDLE, null, message("this is not a declare"));

        assertEquals(Symbol.of("amqp:decode-error"),
                conditionOf(driver.last(Performative.Disposition.class).orElseThrow()));
        assertFalse(driver.closed,
                "a client that mistook the coordinator for a queue should lose the delivery, "
                        + "not the connection");
    }

    @Test
    @DisplayName("two transactions on one session stay apart")
    void twoTransactionsOnOneSessionStayApart() {
        attachCoordinator();
        attachProducer();

        driver.clear();
        transfer(COORDINATOR_HANDLE, null, declare(null));
        Binary first = txnIdOfLastDeclared();
        transfer(COORDINATOR_HANDLE, null, declare(null));
        Binary second = txnIdOfLastDeclared();
        assertFalse(first.equals(second), "each declare is its own transaction");

        transfer(PRODUCER_HANDLE, Transactions.transactionalState(first, null), message("kept"));
        transfer(PRODUCER_HANDLE, Transactions.transactionalState(second, null), message("dropped"));

        transfer(COORDINATOR_HANDLE, null, discharge(second, true));
        transfer(COORDINATOR_HANDLE, null, discharge(first, false));

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "rolling one back must not take the other with it");
    }

    @Test
    @DisplayName("a transactional acknowledgement holds the message until the commit")
    void transactionalAcknowledgementWaitsForTheCommit() throws IOException {
        manager.put(ORDERS, "eat me".getBytes(StandardCharsets.UTF_8));
        Binary txnId = declareTransaction();
        attachConsumer();

        long deliveryId = lastDeliveryId();
        dispose(deliveryId, Transactions.transactionalState(txnId, DeliveryState.ACCEPTED));

        // Still held: acknowledged into the transaction, which has not been discharged. The lease
        // is what holds it, so this is in-flight rather than depth, which counts only the ready.
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                "the message must stay held until the transaction says what to do with it");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged(),
                "nothing is acknowledged until the commit");

        transfer(COORDINATOR_HANDLE, null, discharge(txnId, false));
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
    }

    @Test
    @DisplayName("a rolled back acknowledgement puts the message back on the queue")
    void rolledBackAcknowledgementReturnsTheMessage() throws IOException {
        manager.put(ORDERS, "survivor".getBytes(StandardCharsets.UTF_8));
        Binary txnId = declareTransaction();
        attachConsumer();

        dispose(lastDeliveryId(), Transactions.transactionalState(txnId, DeliveryState.ACCEPTED));
        transfer(COORDINATOR_HANDLE, null, discharge(txnId, true));

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
    }

    @Test
    @DisplayName("a disposition naming an unknown transaction ends the session, "
            + "handing the message back")
    void unknownTransactionOnADispositionEndsTheSession() throws IOException {
        manager.put(ORDERS, "held".getBytes(StandardCharsets.UTF_8));
        attachConsumer();
        long deliveryId = lastDeliveryId();
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
        driver.clear();

        dispose(deliveryId, Transactions.transactionalState(Transactions.txnId(77),
                DeliveryState.ACCEPTED));

        Performative.End end = driver.last(Performative.End.class).orElseThrow(
                () -> new AssertionError("the session should have been ended, not left silent"));
        assertNotNull(end.error());
        assertEquals(Transactions.UNKNOWN_ID, end.error().condition());
        // Ending the session is what makes this safe: the message the client thinks it
        // acknowledged is back on the queue rather than stranded in a lease nobody will discharge.
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        assertFalse(driver.closed, "ending a session is not closing the connection");
    }

    @Test
    @DisplayName("a transactional rejection is applied at once, not held for the commit")
    void aTransactionalRejectionIsNotHeld() throws IOException {
        manager.put(ORDERS, "unwanted".getBytes(StandardCharsets.UTF_8));
        Binary txnId = declareTransaction();
        attachConsumer(1);

        dispose(lastDeliveryId(), Transactions.transactionalState(txnId,
                DeliveryState.rejected(AmqpError.of(AmqpError.INTERNAL_ERROR, "no thanks"))));

        // Holding a rejection back until the commit would keep the message away from every other
        // consumer for as long as the transaction stayed open. So it is applied at once: back on
        // the queue, redelivery counted, before the transaction is discharged at all.
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                "a rejection takes effect when it arrives");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());

        transfer(COORDINATOR_HANDLE, null, discharge(txnId, false));
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged(),
                "the transaction was carrying no acknowledgement to commit");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "and the commit did not quietly take the rejected message away");
    }

    private Binary txnIdOfLastDeclared() {
        List<Performative.Disposition> dispositions =
                driver.all(Performative.Disposition.class);
        Performative.Disposition answer = dispositions.get(dispositions.size() - 1);
        Described state = assertInstanceOf(Described.class, answer.state());
        assertEquals(Transactions.DECLARED_CODE, state.code());
        return (Binary) ((List<?>) state.value()).get(0);
    }
}
