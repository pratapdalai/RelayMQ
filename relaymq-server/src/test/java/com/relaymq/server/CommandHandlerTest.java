package com.relaymq.server;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What each command means, tested without a socket in sight.
 *
 * <p>Keeping command semantics separable from the network is the point of
 * {@link CommandHandler} having no Netty types in it; these tests are the payoff.
 */
class CommandHandlerTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private TestClock clock;
    private QueueManager manager;
    private CommandHandler handler;
    private Session session;

    @BeforeEach
    void setUp() throws IOException {
        clock = TestClock.startingAt(1_700_000_000_000L);
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        handler = new CommandHandler(manager, SecurityConfig.insecureDevelopment());
        session = new Session();
    }

    @AfterEach
    void tearDown() throws IOException {
        manager.close();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private void connectAndDefineOrders() {
        handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "test"));
        handler.handle(session, new Command.DefineQueue(ORDERS, true, 5, "ORDERS.DLQ", 30_000L));
    }

    private static ErrorCode errorCodeOf(Response response) {
        return assertInstanceOf(Response.Error.class, response).errorCode();
    }

    @Test
    @DisplayName("a command before Connect is refused")
    void refusesCommandsBeforeConnect() {
        assertEquals(ErrorCode.NOT_CONNECTED, errorCodeOf(handler.handle(session, new Command.Ping())));
        assertEquals(ErrorCode.NOT_CONNECTED,
                errorCodeOf(handler.handle(session, Command.Get.immediate(ORDERS))));
    }

    @Test
    @DisplayName("Connect agrees the protocol version and opens the session")
    void connectOpensTheSession() {
        Response response = handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "reporting"));

        Response.Connected connected = assertInstanceOf(Response.Connected.class, response);
        assertEquals(Protocol.VERSION, connected.protocolVersion());
        assertEquals(session.sessionId(), connected.sessionId());
        assertTrue(session.isConnected());
        assertEquals("reporting", session.clientId());
    }

    @Test
    @DisplayName("a client asking for another protocol version is told which one this server speaks")
    void refusesUnsupportedProtocolVersion() {
        Response response = handler.handle(session, Command.Connect.anonymous(Protocol.VERSION + 1, "future"));

        assertEquals(ErrorCode.UNSUPPORTED_VERSION, errorCodeOf(response));
        assertTrue(((Response.Error) response).message().contains(VersionRange.SPOKEN.toString()));
        assertFalse(session.isConnected());
    }

    @Test
    @DisplayName("connecting twice on one session is a protocol error")
    void refusesSecondConnect() {
        handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "a"));

        assertEquals(ErrorCode.PROTOCOL_ERROR,
                errorCodeOf(handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "b"))));
    }

    @Test
    @DisplayName("put, get and acknowledge work end to end through the handler")
    void putGetAcknowledge() {
        connectAndDefineOrders();

        Response put = handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of("k", PropertyValue.of("v")),
                        bytes("order-1")));
        long messageId = assertInstanceOf(Response.PutAccepted.class, put).messageId();

        Response got = handler.handle(session, Command.Get.immediate(ORDERS));
        Response.Delivered delivered = assertInstanceOf(Response.Delivered.class, got);
        assertEquals(messageId, delivered.messageId());
        assertEquals("order-1", new String(delivered.body(), StandardCharsets.UTF_8));
        assertEquals(Map.of("k", PropertyValue.of("v")), delivered.properties());
        assertEquals(1, session.leaseCount(), "the session must be recorded as holding the message");

        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.Ack(ORDERS, messageId, 0L)));
        assertEquals(0, session.leaseCount());
    }

    @Test
    @DisplayName("an empty queue answers NoMessage, which is not an error")
    void emptyQueueAnswersNoMessage() {
        connectAndDefineOrders();

        assertInstanceOf(Response.NoMessage.class, handler.handle(session, Command.Get.immediate(ORDERS)));
    }

    @Test
    @DisplayName("an unknown queue is reported as such")
    void reportsUnknownQueue() {
        handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "test"));

        assertEquals(ErrorCode.UNKNOWN_QUEUE,
                errorCodeOf(handler.handle(session, Command.Get.immediate("NO.SUCH.QUEUE"))));
        assertEquals(ErrorCode.UNKNOWN_QUEUE, errorCodeOf(handler.handle(session,
                new Command.Put("NO.SUCH.QUEUE", (byte) 4, 0L, 0L, Map.of(), bytes("x")))));
    }

    @Test
    @DisplayName("defining a queue that exists is reported as such")
    void reportsDuplicateQueue() {
        connectAndDefineOrders();

        assertEquals(ErrorCode.QUEUE_EXISTS, errorCodeOf(handler.handle(session,
                new Command.DefineQueue(ORDERS, true, 5, "ORDERS.DLQ", 30_000L))));
    }

    @Test
    @DisplayName("acknowledging after the lease lapsed gets its own error code")
    void reportsLapsedLease() throws IOException {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("slow")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));

        clock.advance(Duration.ofSeconds(31));
        // Reclaim through housekeeping rather than another Get: a Get would reclaim the lapsed
        // lease and then hand the very same message back to this session, which would make the
        // acknowledgement below legitimately valid and prove nothing.
        manager.runHousekeeping();

        Response response = handler.handle(session, new Command.Ack(ORDERS, messageId, 0L));

        assertEquals(ErrorCode.LEASE_LAPSED, errorCodeOf(response));
        assertTrue(((Response.Error) response).message().contains("redelivery"),
                "the client needs to know the work will be redone: " + response);
    }

    @Test
    @DisplayName("releasing a message returns it with neither count touched")
    void releaseCountsNothing() {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("order-1")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));

        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.Release(ORDERS, messageId)));
        assertEquals(0, session.leaseCount(), "the session no longer holds it");

        Response.Delivered again = assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));
        assertEquals(messageId, again.messageId(), "the same message, back on the queue at once");
        assertEquals(0, again.redeliveryCount(), "a release is not a reported failure");
        assertEquals(0, again.abandonedCount(), "nor a delivery that vanished: the client spoke");
    }

    @Test
    @DisplayName("a message taken back before it was sent is not this session's to settle")
    void takenBackUnsent() throws IOException {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("order-1")))).messageId();
        long txn = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();
        handler.handle(session, Command.Get.immediate(ORDERS));
        handler.takeBackUnsent(session, ORDERS, messageId);

        assertEquals(0, session.leaseCount(), "the session no longer holds it");
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(session, new Command.Ack(ORDERS, messageId, txn))));
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a nack reports a failure where a release does not")
    void nackAndReleaseDifferInWhatTheyCount() {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("order-1")))).messageId();

        handler.handle(session, Command.Get.immediate(ORDERS));
        handler.handle(session, new Command.Nack(ORDERS, messageId));
        Response.Delivered afterNack = assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));
        assertEquals(1, afterNack.redeliveryCount());

        handler.handle(session, new Command.Release(ORDERS, messageId));
        Response.Delivered afterRelease = assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));
        assertEquals(1, afterRelease.redeliveryCount(),
                "the release must not have advanced the count the nack did");
        assertEquals(0, afterRelease.abandonedCount());
    }

    @Test
    @DisplayName("releasing a message this session does not hold gets the lapsed-lease code")
    void releaseOfSomethingNotHeldIsRefused() {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("order-1")))).messageId();

        // Never fetched, so never leased: there is nothing to give back.
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(session, new Command.Release(ORDERS, messageId))));
    }

    @Test
    @DisplayName("every way of settling is refused once the lease has lapsed")
    void everySettlementIsRefusedAfterALapse() throws IOException {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("slow")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));

        clock.advance(Duration.ofSeconds(31));
        // Reclaimed by housekeeping rather than by another Get, which would hand the very same
        // message back to this session and make the settlements below legitimate.
        manager.runHousekeeping();

        // The session still remembers the delivery -- nothing has told it otherwise -- so it is the
        // queue manager that refuses these. Both are needed: the one knows which delivery this
        // session was given, the other knows whether that one is still going on.
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(session, new Command.Nack(ORDERS, messageId))));
        handler.handle(session, Command.Get.immediate(ORDERS));
        clock.advance(Duration.ofSeconds(31));
        manager.runHousekeeping();
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(session, new Command.Release(ORDERS, messageId))));
    }

    @Test
    @DisplayName("one session cannot settle a message leased to another")
    void sessionsCannotSettleEachOthersMessages() {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("mine")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));

        Session other = new Session();
        handler.handle(other, Command.Connect.anonymous(Protocol.VERSION, "interloper"));

        // Every way of settling a delivery, from a session that was never handed it.
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(other, new Command.Ack(ORDERS, messageId, 0L))));
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(other, new Command.Nack(ORDERS, messageId))));
        assertEquals(ErrorCode.LEASE_LAPSED,
                errorCodeOf(handler.handle(other, new Command.Release(ORDERS, messageId))));

        // And none of it moved the message: the consumer doing the work still has it, unblamed.
        assertEquals(1, session.leaseCount(), "the lease must still be the first session's");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.Ack(ORDERS, messageId, 0L)));
    }

    /** Puts one message, has the first session take it and lose it, and the second be given it. */
    private long takenOverBy(Session other) throws IOException {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("slow")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));
        clock.advance(Duration.ofSeconds(31));
        handler.handle(other, Command.Connect.anonymous(Protocol.VERSION, "next"));
        assertEquals(messageId, assertInstanceOf(Response.Delivered.class,
                handler.handle(other, Command.Get.immediate(ORDERS))).messageId());
        return messageId;
    }

    @Test
    @DisplayName("a consumer whose lease ran out cannot settle the delivery that came after its own")
    void aLateSettlementIsNotTheNextConsumers() throws IOException {
        Session other = new Session();
        long messageId = takenOverBy(other);
        long txn = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();

        String never = ((Response.Error) handler.handle(session, new Command.Ack(ORDERS, 999L, 0L)))
                .message().replace("999", Long.toString(messageId));
        for (Command late : List.of(new Command.Ack(ORDERS, messageId, 0L),
                new Command.Ack(ORDERS, messageId, txn), new Command.Nack(ORDERS, messageId),
                new Command.Release(ORDERS, messageId))) {
            Response.Error refused =
                    assertInstanceOf(Response.Error.class, handler.handle(session, late));
            assertEquals(ErrorCode.LEASE_LAPSED, refused.errorCode());
            assertEquals(never, refused.message(), "whoever has it now is nobody's business");
        }

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertInstanceOf(Response.Ok.class,
                handler.handle(other, new Command.Ack(ORDERS, messageId, 0L)));
    }

    @Test
    @DisplayName("nor take it back by leaving")
    void disconnectingLeavesTheNextConsumerAlone() throws IOException {
        Session other = new Session();
        long messageId = takenOverBy(other);
        handler.onDisconnect(session);

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertInstanceOf(Response.Ok.class,
                handler.handle(other, new Command.Ack(ORDERS, messageId, 0L)));
    }

    @Test
    @DisplayName("a branch that cannot be prepared is rolled back, and its session let go of it")
    void aRefusedPrepareLeavesNothingOpen() throws IOException {
        connectAndDefineOrders();
        long messageId = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("slow")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));
        long txn = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();
        handler.handle(session, new Command.Ack(ORDERS, messageId, txn));
        clock.advance(Duration.ofSeconds(31));
        Session other = new Session();
        handler.handle(other, Command.Connect.anonymous(Protocol.VERSION, "next"));
        handler.handle(other, Command.Get.immediate(ORDERS));

        assertEquals(ErrorCode.LEASE_LAPSED, errorCodeOf(handler.handle(session,
                new Command.PrepareTransaction(txn, new Xid(1, new byte[] {1}, new byte[] {1})))));
        assertFalse(session.ownsTransaction(txn));
        assertEquals(0, manager.openTransactionCount(), "one left open would block every delete");
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inFlight());
        assertInstanceOf(Response.Ok.class,
                handler.handle(other, new Command.Ack(ORDERS, messageId, 0L)));
    }

    @Test
    @DisplayName("a message held elsewhere and a message that never existed are refused alike")
    void doesNotRevealWhetherAnotherConsumerHoldsAMessage() {
        connectAndDefineOrders();
        long leasedElsewhere = ((Response.PutAccepted) handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("mine")))).messageId();
        handler.handle(session, Command.Get.immediate(ORDERS));

        Session other = new Session();
        handler.handle(other, Command.Connect.anonymous(Protocol.VERSION, "interloper"));

        Response held = handler.handle(other, new Command.Ack(ORDERS, leasedElsewhere, 0L));
        Response absent = handler.handle(other, new Command.Ack(ORDERS, 999_999L, 0L));

        // The same answer in both cases, deliberately: a client that could tell them apart could
        // probe for message ids and learn which ones another consumer is working on. "The same"
        // means the reply is a function of the id the caller itself supplied and of nothing else,
        // which is what these two assertions say between them.
        String expected = "message %d on " + ORDERS
                + " is not leased to this session; it has gone for redelivery";
        assertEquals(ErrorCode.LEASE_LAPSED, errorCodeOf(held));
        assertEquals(ErrorCode.LEASE_LAPSED, errorCodeOf(absent));
        assertEquals(expected.formatted(leasedElsewhere), ((Response.Error) held).message());
        assertEquals(expected.formatted(999_999L), ((Response.Error) absent).message());
    }

    @Test
    @DisplayName("a transaction commits its puts as one unit")
    void transactionCommits() {
        connectAndDefineOrders();
        long txnId = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();

        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("a")));
        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("b")));

        assertInstanceOf(Response.NoMessage.class, handler.handle(session, Command.Get.immediate(ORDERS)),
                "uncommitted puts must not be deliverable");

        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.CommitTransaction(txnId)));
        assertInstanceOf(Response.Delivered.class, handler.handle(session, Command.Get.immediate(ORDERS)));
    }

    @Test
    @DisplayName("a rolled back transaction leaves nothing behind")
    void transactionRollsBack() {
        connectAndDefineOrders();
        long txnId = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();
        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("doomed")));

        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.RollbackTransaction(txnId)));
        assertInstanceOf(Response.NoMessage.class, handler.handle(session, Command.Get.immediate(ORDERS)));
    }

    @Test
    @DisplayName("one session cannot use, commit or roll back another session's transaction")
    void sessionsCannotTouchEachOthersTransactions() {
        connectAndDefineOrders();
        long txnId = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();

        Session intruder = new Session();
        handler.handle(intruder, Command.Connect.anonymous(Protocol.VERSION, "intruder"));

        assertEquals(ErrorCode.UNKNOWN_TRANSACTION, errorCodeOf(handler.handle(intruder,
                new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("x")))));
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION,
                errorCodeOf(handler.handle(intruder, new Command.CommitTransaction(txnId))));
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION,
                errorCodeOf(handler.handle(intruder, new Command.RollbackTransaction(txnId))));
    }

    @Test
    @DisplayName("an unknown transaction and another session's are answered identically")
    void doesNotRevealWhetherAnotherSessionsTransactionExists() {
        connectAndDefineOrders();
        long realTxnId = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();

        Session intruder = new Session();
        handler.handle(intruder, Command.Connect.anonymous(Protocol.VERSION, "intruder"));

        Response forReal = handler.handle(intruder, new Command.CommitTransaction(realTxnId));
        Response forFictional = handler.handle(intruder, new Command.CommitTransaction(999_999L));

        assertEquals(errorCodeOf(forReal), errorCodeOf(forFictional),
                "the error code must not reveal which transaction ids are in use");
    }

    @Test
    @DisplayName("the broker's default tolerance and the wire's are the same number")
    void theDefaultsAgreeAcrossTheModuleBoundary() {
        // QueueConfig is the broker's; Protocol is what a client asks for when it has no opinion.
        // Two copies, because the wire format deliberately does not depend on the queue
        // implementation -- a protocol that drags one in is a protocol nobody else can implement.
        // This is the only thing keeping them honest, so it is a test rather than a comment.
        assertEquals(QueueConfig.DEFAULT_MAX_ABANDONED, Protocol.DEFAULT_MAX_ABANDONED,
                "a queue defined over the wire would tolerate a different number of unanswered "
                        + "deliveries from one defined in process");
        assertEquals(Protocol.DEFAULT_MAX_ABANDONED,
                new Command.DefineQueue("Q", true, 5, null, 30_000L).maxAbandoned(),
                "and a define that names no limit must ask for that default");
    }

    @Test
    @DisplayName("a disconnecting session rolls back its transaction and returns its messages")
    void disconnectReleasesEverythingTheSessionHeld() {
        connectAndDefineOrders();
        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("held")));
        handler.handle(session, Command.Get.immediate(ORDERS));
        long txnId = ((Response.TransactionBegun) handler.handle(session,
                new Command.BeginTransaction())).txnId();
        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, txnId, Map.of(), bytes("pending")));

        handler.onDisconnect(session);

        // The transactional put is gone, and the leased message is available again.
        Session next = new Session();
        handler.handle(next, Command.Connect.anonymous(Protocol.VERSION, "next"));
        Response.Delivered redelivered = assertInstanceOf(Response.Delivered.class,
                handler.handle(next, Command.Get.immediate(ORDERS)));
        assertEquals("held", new String(redelivered.body(), StandardCharsets.UTF_8));
        assertEquals(0, redelivered.redeliveryCount(),
                "a consumer that vanished reported no failure, so none may be counted against the "
                        + "message: it is what dead-letters it, and nobody has tried it yet");
        assertEquals(1, redelivered.abandonedCount(),
                "it is counted, though, against the limit that bounds a consumer which never "
                        + "succeeds");
        assertInstanceOf(Response.NoMessage.class, handler.handle(next, Command.Get.immediate(ORDERS)),
                "the uncommitted transactional put must not have survived the disconnect");
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("statistics are reported for one queue and for all of them")
    void reportsStatistics() {
        connectAndDefineOrders();
        handler.handle(session, new Command.DefineQueue("SCRATCH", false, 5, null, 30_000L));
        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes("x")));

        Response.Stats one = assertInstanceOf(Response.Stats.class,
                handler.handle(session, new Command.QueueStats(ORDERS)));
        assertEquals(1, one.queues().size());
        assertEquals(1, one.queues().get(0).depth());
        assertTrue(one.queues().get(0).persistent());

        Response.Stats all = assertInstanceOf(Response.Stats.class,
                handler.handle(session, new Command.QueueStats("")));
        assertTrue(all.queues().size() >= 2, "every queue should be listed, got " + all.queues());

        assertEquals(ErrorCode.UNKNOWN_QUEUE,
                errorCodeOf(handler.handle(session, new Command.QueueStats("NO.SUCH.QUEUE"))));
    }

    @Test
    @DisplayName("ping is answered without touching storage")
    void pingIsAnswered() {
        handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "test"));

        assertInstanceOf(Response.Pong.class, handler.handle(session, new Command.Ping()));
    }

    @Test
    @DisplayName("each session gets its own identifier")
    void sessionsAreDistinct() {
        Session other = new Session();

        assertNotEquals(session.sessionId(), other.sessionId());
    }
}
