package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The administrative commands, and who is allowed to send them.
 *
 * <p>These are the destructive ones. Most of what is tested here is refusal: the whole point of a
 * control plane is that it is reachable by the people who need it and by nobody else, and a purge
 * that the wrong client can send is worse than no purge command at all.
 */
class ControlPlaneTest {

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
        session = new Session();
        handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "test"));
        handler.handle(session, new Command.DefineQueue(ORDERS, true, 5, "", 30_000L));
    }

    @AfterEach
    void tearDown() throws IOException {
        manager.close();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private void put(String body) {
        assertInstanceOf(Response.PutAccepted.class, handler.handle(session,
                new Command.Put(ORDERS, (byte) 4, 0L, 0L, Map.of(), bytes(body))));
    }

    private static ErrorCode errorCodeOf(Response response) {
        return assertInstanceOf(Response.Error.class, response).errorCode();
    }

    /** A handler whose policy grants exactly the roles given, so refusals can be provoked. */
    private CommandHandler handlerFor(AccessPolicy policy) {
        return new CommandHandler(manager,
                new SecurityConfig(
                        credentials -> Principal.anonymous(), policy, null, true));
    }

    /** A session that has authenticated as a principal with these roles. */
    private static Session sessionWithRoles(String... roles) {
        Session session = new Session();
        session.markConnected("test", new Principal("operator", Set.of(roles)));
        return session;
    }

    @Test
    @DisplayName("purge empties the queue and reports the count")
    void purgeReportsWhatItRemoved() {
        put("one");
        put("two");

        Response response = handler.handle(session, new Command.PurgeQueue(ORDERS));

        assertEquals(2L, assertInstanceOf(Response.Purged.class, response).messagesRemoved());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("purging a queue the session was consuming does not leave it holding ghosts")
    void purgeForgetsLeases() {
        put("leased");
        assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));
        assertEquals(1, session.leaseCount());

        handler.handle(session, new Command.PurgeQueue(ORDERS));

        // Were the lease remembered, disconnecting would try to return a message that is gone.
        assertEquals(0, session.leaseCount());
    }

    @Test
    @DisplayName("delete removes the queue")
    void deleteRemovesTheQueue() {
        put("doomed");

        Response response = handler.handle(session, new Command.DeleteQueue(ORDERS));

        assertEquals(1L, assertInstanceOf(Response.Purged.class, response).messagesRemoved());
        assertFalse(manager.queueNames().contains(ORDERS));
        assertEquals(ErrorCode.UNKNOWN_QUEUE,
                errorCodeOf(handler.handle(session, new Command.QueueStats(ORDERS))));
    }

    @Test
    @DisplayName("deleting a queue that an open transaction has used is refused, and says to try again")
    void deleteIsRefusedDuringATransaction() {
        long open = assertInstanceOf(Response.TransactionBegun.class,
                handler.handle(session, new Command.BeginTransaction())).txnId();
        handler.handle(session, new Command.Put(ORDERS, (byte) 4, 0L, open, Map.of(), bytes("one")));

        Response response = handler.handle(session, new Command.DeleteQueue(ORDERS));

        // Not QUEUE_EXISTS: the queue manager reports both through IllegalStateException, and
        // telling the caller "that name is taken" here would be nonsense.
        assertEquals(ErrorCode.INVALID_ARGUMENT, errorCodeOf(response));
        assertTrue(assertInstanceOf(Response.Error.class, response).message().contains("transaction"));
    }

    @Test
    @DisplayName("a transaction somebody has open elsewhere is no reason to keep a queue")
    void deleteDuringSomebodyElsesTransaction() {
        assertInstanceOf(Response.TransactionBegun.class,
                handler.handle(session, new Command.BeginTransaction()));

        assertInstanceOf(Response.Purged.class,
                handler.handle(session, new Command.DeleteQueue(ORDERS)));
    }

    @Test
    @DisplayName("broker information adds up to what the queues say")
    void brokerInfoAgreesWithTheQueues() {
        put("one");
        put("two");
        assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));

        Response.BrokerInfo info = assertInstanceOf(Response.BrokerInfo.class,
                handler.handle(session, new Command.BrokerInfo()));

        assertEquals(Protocol.VERSION, info.protocolVersion());
        assertEquals(1, info.queues());
        assertEquals(1, info.totalDepth(), "one message is still waiting");
        assertEquals(1, info.totalInFlight(), "one message is leased");
        assertEquals(2, info.liveMessages(), "both are still in the log");
        assertEquals(0, info.unsettledDeliveries(), "nobody claimed either of them");
        assertTrue(info.logBytes() > 0);
        assertFalse(info.encrypted(), "this handler has no TLS");
        assertFalse(info.authenticationRequired(), "this handler authenticates nobody");
    }

    @Test
    @DisplayName("a claimed delivery is visible to an operator, because it pins the log")
    void brokerInfoReportsClaimedDeliveries() throws java.io.IOException {
        manager.put(ORDERS, "one".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                QueueManager.PutOptions.defaults().forDelivery(
                        com.relaymq.core.wal.DeliveryKey.of("sender", "link", new byte[] {1})));

        Response.BrokerInfo info = assertInstanceOf(Response.BrokerInfo.class,
                handler.handle(session, new Command.BrokerInfo()));

        // Each claim holds its put record against pruning, so a figure that will not come down is
        // the explanation for a prune that reclaims nothing. An invisible one is a support call.
        assertEquals(1, info.unsettledDeliveries());
    }

    @Test
    @DisplayName("an operator can see what the body cache is doing, because a miss is a disk read")
    void brokerInfoReportsTheBodyCache() {
        put("one");

        Response.BrokerInfo beforeDelivery = assertInstanceOf(Response.BrokerInfo.class,
                handler.handle(session, new Command.BrokerInfo()));
        assertTrue(beforeDelivery.bodyCacheMaxBytes() > 0,
                "the broker must report the budget it is actually running with");
        assertEquals(0, beforeDelivery.bodyCacheMisses(), "nothing has been delivered yet");

        // The body is in the cache from the put, so delivering it must not cost a read. That is the
        // ordinary case, and it is the one whose hit rate an operator reads to tell a healthy broker
        // from one that has started paging on every delivery.
        assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));

        Response.BrokerInfo afterDelivery = assertInstanceOf(Response.BrokerInfo.class,
                handler.handle(session, new Command.BrokerInfo()));
        assertEquals(0, afterDelivery.bodyCacheMisses(),
                "a message put and taken straight back must not have gone to the disk");
    }

    @Test
    @DisplayName("pruning over the wire reports the same numbers the core does")
    void pruneReportsItsResult() {
        put("acknowledged");
        Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                handler.handle(session, Command.Get.immediate(ORDERS)));
        assertInstanceOf(Response.Ok.class, handler.handle(session,
                new Command.Ack(ORDERS, delivered.messageId(), 0L)));

        Response.Pruned pruned = assertInstanceOf(Response.Pruned.class,
                handler.handle(session, new Command.PruneLog()));

        // One default-sized segment holds all of this, and the active segment is never removed, so
        // the interesting assertion is the horizon: everything written so far is redundant.
        assertTrue(pruned.horizonSequence() > 0, "the horizon should have moved past the acked work");
        assertTrue(pruned.segmentsRemaining() >= 1, "the active segment always remains");
    }

    @Test
    @DisplayName("a broker with nothing to reload says so rather than claiming success")
    void reloadWithoutFilesIsRefused() {
        Response response = handler.handle(session, new Command.ReloadSecurity());

        assertEquals(ErrorCode.INVALID_ARGUMENT, errorCodeOf(response));
        assertTrue(assertInstanceOf(Response.Error.class, response).message().contains("restarting"),
                "the refusal should say what the operator must do instead");
    }

    // ----------------------------------------------------------------------------------------
    // Authorization
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a consumer cannot purge the queue it consumes")
    void consumingDoesNotImplyPurging() {
        CommandHandler restricted = handlerFor(AccessPolicy.of(Set.of(
                AccessPolicy.rule("consumer", ORDERS, Permission.CONSUME, Permission.BROWSE))));
        Session consumer = sessionWithRoles("consumer");

        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(consumer, new Command.PurgeQueue(ORDERS))));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(consumer, new Command.DeleteQueue(ORDERS))));
    }

    @Test
    @DisplayName("administering every queue does not grant control of the broker")
    void queueAdminIsNotBrokerAdmin() {
        // The rule an operator would write meaning "this role runs the queues". It must not also
        // mean "this role may prune the log and re-read the user file".
        CommandHandler restricted = handlerFor(AccessPolicy.of(Set.of(
                AccessPolicy.rule("queue-admin", "*", Permission.ADMIN, Permission.BROWSE))));
        Session queueAdmin = sessionWithRoles("queue-admin");

        assertInstanceOf(Response.Purged.class,
                restricted.handle(queueAdmin, new Command.PurgeQueue(ORDERS)));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(queueAdmin, new Command.PruneLog())));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(queueAdmin, new Command.ReloadSecurity())));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(queueAdmin, new Command.BrokerInfo())));
    }

    @Test
    @DisplayName("control of the broker is granted by naming it")
    void brokerTargetGrantsBrokerControl() {
        CommandHandler restricted = handlerFor(AccessPolicy.of(Set.of(
                AccessPolicy.rule("broker-admin", Protocol.BROKER_TARGET,
                        Permission.ADMIN, Permission.BROWSE))));
        Session brokerAdmin = sessionWithRoles("broker-admin");

        assertInstanceOf(Response.BrokerInfo.class,
                restricted.handle(brokerAdmin, new Command.BrokerInfo()));
        assertInstanceOf(Response.Pruned.class,
                restricted.handle(brokerAdmin, new Command.PruneLog()));
        // And it is still not permission over the queues themselves.
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(brokerAdmin, new Command.PurgeQueue(ORDERS))));
    }

    @Test
    @DisplayName("a queue cannot be named as though it were the broker")
    void reservedNamesAreNotQueueNames() {
        Response response = handler.handle(session,
                new Command.DefineQueue(Protocol.BROKER_TARGET, true, 5, "", 30_000L));

        assertEquals(ErrorCode.INVALID_ARGUMENT, errorCodeOf(response));
        assertFalse(manager.queueNames().contains(Protocol.BROKER_TARGET));
    }

    @Test
    @DisplayName("reloading the policy file changes what the broker permits, without a restart")
    void reloadAppliesANewPolicy() throws IOException {
        Path policyFile = tempDir.resolve("policy.txt");
        java.nio.file.Files.writeString(policyFile,
                "operator:" + Protocol.BROKER_TARGET + ":admin,browse\n",
                StandardCharsets.UTF_8);
        AccessPolicy policy = AccessPolicy.load(policyFile);
        CommandHandler reloadable = handlerFor(policy);
        Session operator = sessionWithRoles("operator");

        // Nothing grants anything on ORDERS yet.
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(reloadable.handle(operator, new Command.PurgeQueue(ORDERS))));

        java.nio.file.Files.writeString(policyFile,
                "operator:" + Protocol.BROKER_TARGET + ":admin,browse\n"
                        + "operator:" + ORDERS + ":admin\n",
                StandardCharsets.UTF_8);
        assertInstanceOf(Response.Ok.class,
                reloadable.handle(operator, new Command.ReloadSecurity()));

        // The same session, still connected and still the same principal, is now permitted.
        assertInstanceOf(Response.Purged.class,
                reloadable.handle(operator, new Command.PurgeQueue(ORDERS)));
    }

    @Test
    @DisplayName("a policy file that no longer parses leaves the old policy in force")
    void aBrokenReloadChangesNothing() throws IOException {
        Path policyFile = tempDir.resolve("policy.txt");
        java.nio.file.Files.writeString(policyFile,
                "operator:" + Protocol.BROKER_TARGET + ":admin,browse\n"
                        + "operator:" + ORDERS + ":admin\n",
                StandardCharsets.UTF_8);
        CommandHandler reloadable = handlerFor(AccessPolicy.load(policyFile));
        Session operator = sessionWithRoles("operator");

        java.nio.file.Files.writeString(policyFile, "this is not a rule\n", StandardCharsets.UTF_8);

        // Refused with the file and the line in it, rather than silently applied or half applied.
        Response response = reloadable.handle(operator, new Command.ReloadSecurity());
        assertEquals(ErrorCode.INVALID_ARGUMENT, errorCodeOf(response));
        String message = assertInstanceOf(Response.Error.class, response).message();
        assertTrue(message.contains("policy.txt:1"), "say which line: " + message);
        assertTrue(message.contains("still is"), "say that nothing changed: " + message);

        // And the policy that was in force still is.
        assertInstanceOf(Response.Purged.class,
                reloadable.handle(operator, new Command.PurgeQueue(ORDERS)));
    }

    @Test
    @DisplayName("a refused purge leaves the queue untouched")
    void refusedPurgeChangesNothing() {
        put("still here");
        CommandHandler restricted = handlerFor(AccessPolicy.denyEverything());

        assertEquals(ErrorCode.NOT_AUTHORIZED,
                errorCodeOf(restricted.handle(sessionWithRoles("nobody"),
                        new Command.PurgeQueue(ORDERS))));

        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }
}
