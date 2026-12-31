package com.relaymq.server;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.HeldForce;
import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.HeldDisk;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-phase commit as a client sees it, and who is allowed to do which half.
 *
 * <p>The core's own tests cover what preparing means to the log. These cover the part that only
 * exists at this layer: a prepared transaction stops belonging to the session that prepared it, so
 * the disconnect that would have rolled it back no longer does, and resolving somebody else's branch
 * is a privileged act while resolving your own is not.
 */
class PreparedTransactionTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private CommandHandler handler;
    private Session session;

    @BeforeEach
    void setUp() throws IOException {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(),
                TestClock.startingAt(1_700_000_000_000L));
        handler = new CommandHandler(manager, SecurityConfig.insecureDevelopment());
        session = connected();
    }

    @AfterEach
    void tearDown() throws IOException {
        manager.close();
    }

    private Session connected() {
        Session fresh = new Session();
        handler.handle(fresh, Command.Connect.anonymous(Protocol.VERSION, "test"));
        return fresh;
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static Xid branch(String name) {
        return new Xid(1, bytes("global-transaction"), bytes(name));
    }

    private void defineOrders() {
        handler.handle(session, new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
    }

    private long beginTransaction(Session on) {
        return assertInstanceOf(Response.TransactionBegun.class,
                handler.handle(on, new Command.BeginTransaction())).txnId();
    }

    private static ErrorCode errorCodeOf(Response response) {
        return assertInstanceOf(Response.Error.class, response).errorCode();
    }

    private List<Xid> inDoubt(Session on) {
        return assertInstanceOf(Response.PreparedTransactions.class,
                handler.handle(on, new Command.PreparedTransactions())).branches();
    }

    private Response put(long txnId, String body) {
        return put(handler, session, txnId, body);
    }
    /** Begins a transaction and prepares it under that name. */
    private long prepare(CommandHandler on, Session as, String name) {
        long txn = assertInstanceOf(Response.TransactionBegun.class,
                on.handle(as, new Command.BeginTransaction())).txnId();
        assertInstanceOf(Response.Ok.class,
                on.handle(as, new Command.PrepareTransaction(txn, branch(name))));
        return txn;
    }


    private static Response put(CommandHandler on, Session as, long txnId, String body) {
        return on.handle(as, new Command.Put(ORDERS, (byte) 4, 0L, txnId,
                java.util.Map.of(), bytes(body)));
    }

    @Test
    @DisplayName("prepare then commit, over the wire")
    void prepareThenCommit() {
        defineOrders();
        long txn = beginTransaction(session);
        assertInstanceOf(Response.PutAccepted.class, put(txn, "order-1"));

        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.PrepareTransaction(txn, branch("a"))));
        assertEquals(List.of(branch("a")), inDoubt(session));

        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.CommitPrepared(branch("a"))));
        assertEquals(List.of(), inDoubt(session));
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("prepare then roll back, over the wire")
    void prepareThenRollback() {
        defineOrders();
        long txn = beginTransaction(session);
        put(txn, "order-1");

        handler.handle(session, new Command.PrepareTransaction(txn, branch("a")));
        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.RollbackPrepared(branch("a"))));

        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(List.of(), inDoubt(session));
    }

    @Test
    @DisplayName("a disconnect does not roll back a prepared transaction")
    void aDisconnectLeavesAPreparedTransactionAlone() throws IOException {
        defineOrders();
        long txn = beginTransaction(session);
        put(txn, "order-1");
        handler.handle(session, new Command.PrepareTransaction(txn, branch("a")));

        // The whole promise, at this layer. onDisconnect rolls back every transaction a departing
        // session owned, and a prepared one is no longer one of those.
        handler.onDisconnect(session);

        Session later = connected();
        assertEquals(List.of(branch("a")), inDoubt(later));
        assertInstanceOf(Response.Ok.class,
                handler.handle(later, new Command.CommitPrepared(branch("a"))));
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a disconnect still rolls back a transaction that was only begun")
    void aDisconnectStillRollsBackAnOpenTransaction() {
        defineOrders();
        long txn = beginTransaction(session);
        put(txn, "order-1");

        handler.onDisconnect(session);

        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                "an open transaction was promised nothing");
        assertEquals(0, manager.openTransactionCount());
    }

    @Test
    @DisplayName("a message a prepared transaction acknowledged does not come back on disconnect")
    void aDisconnectDoesNotReturnReservedMessages() throws IOException {
        defineOrders();
        manager.put(ORDERS, bytes("order-1"));
        long messageId = assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS))).messageId();

        long txn = beginTransaction(session);
        assertInstanceOf(Response.Ok.class,
                handler.handle(session, new Command.Ack(ORDERS, messageId, txn)));
        handler.handle(session, new Command.PrepareTransaction(txn, branch("a")));

        // A departing session hands its leased messages back. This one is not leased to it any more:
        // the broker reserved it when the transaction was prepared.
        handler.onDisconnect(session);

        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().inDoubt());
    }

    @Test
    @DisplayName("a prepared transaction cannot be committed by its old id")
    void aPreparedTransactionIsNotResolvedById() {
        defineOrders();
        long txn = beginTransaction(session);
        put(txn, "order-1");
        handler.handle(session, new Command.PrepareTransaction(txn, branch("a")));

        // It has left the session, so this is the same answer as for a transaction that was never
        // this client's -- which is the honest one: as far as a transaction id goes, it is gone.
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION,
                errorCodeOf(handler.handle(session, new Command.CommitTransaction(txn))));
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION,
                errorCodeOf(handler.handle(session, new Command.RollbackTransaction(txn))));
        assertEquals(List.of(branch("a")), inDoubt(session));
    }

    @Test
    @DisplayName("preparing somebody else's transaction is refused")
    void refusesToPrepareAnotherSessionsTransaction() {
        defineOrders();
        long txn = beginTransaction(session);

        Session other = connected();
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION,
                errorCodeOf(handler.handle(other, new Command.PrepareTransaction(txn, branch("a")))));
    }

    /**
     * The authorization rule, with a real policy behind it.
     *
     * <p>{@code application} may put on {@code ORDERS} and nothing else: no rights over the broker
     * at all. It must still be able to prepare its own transaction and commit it, because that is
     * the whole of what an application does with two-phase commit. What it must not be able to do is
     * resolve a branch it did not prepare, or ask what else is in doubt.
     */
    @Test
    @DisplayName("an application resolves its own branch; anybody else's needs rights")
    void resolvingSomebodyElsesBranchIsPrivileged() throws Exception {
        Path users = tempDir.resolve("users");
        java.nio.file.Files.writeString(users, String.join("\n",
                "application:" + PasswordHash.hash("application-password".toCharArray(), 10_000)
                        + ":application",
                "operator:" + PasswordHash.hash("operator-password".toCharArray(), 10_000)
                        + ":operator",
                ""));
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("application", ORDERS, Permission.PUT),
                AccessPolicy.rule("operator", Protocol.BROKER_TARGET, Permission.ADMIN)));
        CommandHandler secured = new CommandHandler(manager,
                new SecurityConfig(PasswordFileAuthenticator.load(users), policy, null, true));
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, java.time.Duration.ofSeconds(30)));

        Session application = new Session();
        secured.handle(application, new Command.Connect(Protocol.VERSION, "app",
                Credentials.password("application", "application-password".toCharArray())));
        long txn = assertInstanceOf(Response.TransactionBegun.class,
                secured.handle(application, new Command.BeginTransaction())).txnId();
        put(secured, application, txn, "order-1");
        assertInstanceOf(Response.Ok.class,
                secured.handle(application, new Command.PrepareTransaction(txn, branch("a"))));

        // Its own branch, with no rights over the broker. This is the case that must not need an
        // administrator, or two-phase commit would be an operator's feature.
        assertInstanceOf(Response.Ok.class,
                secured.handle(application, new Command.CommitPrepared(branch("a"))));

        // Somebody else's, and the list of them, are both refused.
        Session second = new Session();
        secured.handle(second, new Command.Connect(Protocol.VERSION, "app-2",
                Credentials.password("application", "application-password".toCharArray())));
        long other = assertInstanceOf(Response.TransactionBegun.class,
                secured.handle(second, new Command.BeginTransaction())).txnId();
        put(secured, second, other, "order-2");
        secured.handle(second, new Command.PrepareTransaction(other, branch("b")));

        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(secured.handle(application, new Command.CommitPrepared(branch("b")))));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(secured.handle(application, new Command.RollbackPrepared(branch("b")))));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(secured.handle(application, new Command.PreparedTransactions())));

        Session operator = new Session();
        secured.handle(operator, new Command.Connect(Protocol.VERSION, "ops",
                Credentials.password("operator", "operator-password".toCharArray())));
        assertEquals(List.of(branch("b")),
                assertInstanceOf(Response.PreparedTransactions.class,
                        secured.handle(operator, new Command.PreparedTransactions())).branches());
        // The operator ends the second one's branch, and somebody else uses the name again. That the
        // second one prepared a branch called that is not a right to decide this one.
        put(secured, second, prepare(secured, second, "c"), "too late");
        assertInstanceOf(Response.Ok.class,
                secured.handle(operator, new Command.RollbackPrepared(branch("c"))));
        prepare(secured, application, "c");
        for (Command decided : List.of(new Command.CommitPrepared(branch("c")),
                new Command.RollbackPrepared(branch("c")))) {
            assertEquals(ErrorCode.NOT_AUTHORIZED, errorCodeOf(secured.handle(second, decided)));
        }
        assertInstanceOf(Response.Ok.class,
                secured.handle(application, new Command.CommitPrepared(branch("c"))));
        assertEquals(ErrorCode.UNKNOWN_TRANSACTION, errorCodeOf(
                secured.handle(second, new Command.CommitPrepared(branch("c")))), "it is over");

        assertInstanceOf(Response.Ok.class,
                secured.handle(operator, new Command.RollbackPrepared(branch("b"))),
                "an operator resolves what an application left behind");
    }

    @Test
    @DisplayName("a branch that is taken: the client hears that, and the operator by what")
    void aBranchThatIsTaken() {
        defineOrders();
        long first = beginTransaction(session);
        put(first, "order-1");
        handler.handle(session, new Command.PrepareTransaction(first, branch("a")));
        Session other = connected();
        long second = beginTransaction(other);
        try (LogLines audit = new LogLines(com.relaymq.server.security.Audit.LOGGER_NAME)) {
            Response.Error refused = assertInstanceOf(Response.Error.class,
                    handler.handle(other, new Command.PrepareTransaction(second, branch("a"))));
            assertFalse(refused.message().contains("transaction " + first), refused.message());
            assertEquals(1, audit.with("refused", "session=" + other.sessionId(),
                    "transaction " + second + " cannot be prepared", "transaction " + first + " is")
                    .size(), audit.toString());
        }
    }

    @Test
    @DisplayName("a branch that is taken by a prepare still at the disk: the same is said to both")
    void aBranchThatIsBeingTaken() throws Exception {
        defineOrders();
        long first = beginTransaction(session);
        put(first, "order-1");
        Session other = connected();
        long second = beginTransaction(other);
        CompletableFuture<Response> preparing;
        try (LogLines audit = new LogLines(com.relaymq.server.security.Audit.LOGGER_NAME);
             HeldDisk disk = HeldForce.of(manager)) {
            preparing = CompletableFuture.supplyAsync(
                    () -> handler.handle(session, new Command.PrepareTransaction(first, branch("a"))),
                    task -> new Thread(task, "prepares-first").start());
            disk.awaitReached();
            Response.Error refused = assertInstanceOf(Response.Error.class,
                    handler.handle(other, new Command.PrepareTransaction(second, branch("a"))));
            assertFalse(refused.message().contains("transaction " + first), refused.message());
            assertEquals(1, audit.with("refused", "session=" + other.sessionId(),
                    "transaction " + second + " cannot be prepared", "transaction " + first + " is")
                    .size(), audit.toString());
        }
        assertInstanceOf(Response.Ok.class, preparing.get(20, TimeUnit.SECONDS));
    }

    @Test
    @DisplayName("the branch identifier survives the whole round trip unchanged")
    void theBranchIsNotMangledOnTheWay() {
        defineOrders();
        byte[] global = new byte[Xid.MAX_ID_LENGTH];
        byte[] qualifier = new byte[Xid.MAX_ID_LENGTH];
        for (int i = 0; i < Xid.MAX_ID_LENGTH; i++) {
            global[i] = (byte) i;
            qualifier[i] = (byte) (255 - i);
        }
        Xid awkward = new Xid(Integer.MIN_VALUE, global, qualifier);

        long txn = beginTransaction(session);
        put(txn, "order-1");
        handler.handle(session, new Command.PrepareTransaction(txn, awkward));

        List<Xid> branches = inDoubt(session);
        assertEquals(List.of(awkward), branches);
        assertTrue(java.util.Arrays.equals(qualifier, branches.get(0).branchQualifier()),
                "the qualifier is where two branches of one transaction differ");
    }
}
