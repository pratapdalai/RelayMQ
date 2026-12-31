package com.relaymq.server;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a rule about topics lets somebody have, and what somebody without one can find out.
 *
 * <p>A subscription is asked for by a filter and kept on a queue, and the policy has rules about
 * neither: they are about topics. So the questions here are whether a filter can take in a topic
 * that no rule covers, and whether the queue's name is a way round.
 */
class TopicRightsTest {

    private static final long LONG = 5_000;

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;
    private LogLines audit;

    /** Everybody's role is their own name. */
    @BeforeEach
    void startBroker() throws Exception {
        Path policy = tempDir.resolve("policy");
        Files.write(policy, List.of(
                "below:orders/*:consume,browse",
                "whole:orders/*:consume,browse",
                "whole:orders:consume,browse",
                "written:orders/#:consume",
                "all:*:put,consume,browse,admin",
                "auditor:$audit/#:consume,browse",
                "auditor:$audit/login:put",
                "producer:orders/*:put",
                "producer:MINE:admin"));
        SecurityConfig security = new SecurityConfig(offered -> {
            String name = ((Credentials.Password) offered).username();
            return new Principal(name, Set.of(name));
        }, AccessPolicy.load(policy), null, true);
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withSecurity(security));
        audit = new LogLines(Audit.LOGGER_NAME);
    }

    @AfterEach
    void stopBroker() throws IOException {
        audit.close();
        server.close();
        manager.close();
    }

    private TestClient as(String user) throws IOException {
        TestClient client = TestClient.open("127.0.0.1", server.port());
        assertInstanceOf(Response.Connected.class, client.send(new Command.Connect(
                Protocol.VERSION, user, Credentials.password(user, "password".toCharArray()))));
        return client;
    }

    private Response ask(String user, Command command) throws IOException {
        try (TestClient client = as(user)) {
            return client.send(command);
        }
    }

    private Response.Error refused(String user, Command command) throws IOException {
        return assertInstanceOf(Response.Error.class, ask(user, command), command.toString());
    }

    private static Command subscribe(String name, String filter) {
        return new Command.Subscribe(name, filter, true);
    }

    private static Command publish(String topic) {
        return new Command.Publish(topic, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(), new byte[1]);
    }

    private static Command put(String queue) {
        return new Command.Put(queue, (byte) 4, 0L, Command.NO_TRANSACTION, Map.of(), new byte[1]);
    }

    /** A subscription made by somebody who could, whatever the policy says now. */
    private String subscribed(String name, String filter) throws IOException {
        Subscription made = new Subscription(name, TopicFilter.parse(filter), "", true);
        manager.createSubscription(made);
        return made.queueName();
    }

    @Test
    @DisplayName("a right to what is below a topic does not reach the topic itself through a #")
    void theRootOfASubtree() throws Exception {
        Response.Error error = refused("below", subscribe("mine", "orders/#"));
        assertEquals(ErrorCode.NOT_AUTHORIZED, error.errorCode());
        assertTrue(error.message().contains("'orders', which 'orders/#' takes in"), error.message());
        assertEquals(1, audit.with("denied", "principal=below", "queue=orders").size());
        assertTrue(manager.subscriptions().isEmpty());

        assertInstanceOf(Response.Subscribed.class, ask("below", subscribe("a", "orders/+")));
        assertInstanceOf(Response.Subscribed.class, ask("below", subscribe("b", "orders/eu/#")));
        assertInstanceOf(Response.Subscribed.class, ask("below", subscribe("c", "orders/+/#")));
        assertInstanceOf(Response.Subscribed.class, ask("whole", subscribe("d", "orders/#")));
        assertInstanceOf(Response.Subscribed.class, ask("written", subscribe("e", "orders/#")),
                "a rule that is the filter was written about the filter");
        assertInstanceOf(Response.Subscribed.class, ask("all", subscribe("f", "#")));
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                refused("whole", subscribe("g", "#")).errorCode());
    }

    @Test
    @DisplayName("nor does a subscription that was let through before")
    void anOlderSubscription() throws Exception {
        String queue = subscribed("old", "orders/#");
        manager.publish("orders", new byte[1]);
        assertEquals(ErrorCode.NOT_AUTHORIZED,
                refused("below", Command.Get.immediate(queue)).errorCode());
        assertInstanceOf(Response.Delivered.class, ask("whole", Command.Get.immediate(queue)));
        assertTrue(assertInstanceOf(Response.Subscriptions.class,
                ask("below", new Command.SubscriptionStats())).subscriptions().isEmpty());
        assertEquals(1, assertInstanceOf(Response.Subscriptions.class,
                ask("whole", new Command.SubscriptionStats())).subscriptions().size());
    }

    @Test
    @DisplayName("a rule for everything is not one for a reserved topic, and # does not take one in")
    void reservedTopics() throws Exception {
        ask("all", subscribe("everything", "#"));
        ask("all", subscribe("any-login", "+/login"));
        assertEquals(0, assertInstanceOf(Response.Published.class,
                ask("auditor", publish("$audit/login"))).delivered());
        assertInstanceOf(Response.Subscribed.class, ask("auditor", subscribe("theirs", "$audit/#")));
        assertEquals(1, assertInstanceOf(Response.Published.class,
                ask("auditor", publish("$audit/login"))).delivered());

        assertEquals(ErrorCode.NOT_AUTHORIZED,
                refused("all", subscribe("mine", "$audit/#")).errorCode());
        List<String> listed = assertInstanceOf(Response.Stats.class,
                ask("all", new Command.QueueStats(""))).queues().stream()
                .map(Response.QueueDepth::queue).toList();
        assertEquals(2, listed.size(), "and it is not listed as a queue either: " + listed);
        assertFalse(listed.contains(Subscription.queueNameOf("theirs")));
    }

    @Test
    @DisplayName("somebody with no rights is told the same of a subscription as of none")
    void namesAreNotGivenAway() throws Exception {
        String there = subscribed("payroll-app", "payroll/run");
        String missing = Subscription.queueNameOf("no-such-app");
        List<Function<String, Command>> commands = List.of(
                Command.Get::immediate,
                queue -> put(queue),
                queue -> new Command.Ack(queue, 1L, Command.NO_TRANSACTION),
                Command.QueueStats::new,
                Command.PurgeQueue::new,
                Command.DeleteQueue::new,
                queue -> publish(queue),
                queue -> subscribe("x", queue),
                queue -> new Command.Unsubscribe(queue.substring(Subscription.QUEUE_PREFIX.length())));
        for (Function<String, Command> command : commands) {
            Response.Error of = refused("nobody", command.apply(there));
            Response.Error none = refused("nobody", command.apply(missing));
            assertEquals(none.errorCode(), of.errorCode());
            assertEquals(none.message().replace("no-such-app", "payroll-app"), of.message());
            assertFalse(of.message().contains("payroll/run"), of.message());
        }
        assertEquals(1, manager.subscriptions().size());
        assertEquals(1, audit.with("denied", "principal=nobody", "permission=browse",
                "queue=payroll/run").size(), "the operator is told which it was: " + audit);
        assertEquals(3, audit.with("denied", "principal=nobody", "permission=consume",
                "queue=payroll/run").size(), "a get, an ack and an unsubscribe: " + audit);
    }

    @Test
    @DisplayName("nor does a rule for every name find out what it does not cover")
    void whatEveryNameDoesNotCover() throws Exception {
        String there = subscribed("theirs", "$audit/#");
        String missing = Subscription.queueNameOf("no-such");
        List<Function<String, Command>> commands = List.of(
                Command.Get::immediate,
                queue -> new Command.Get(queue, LONG, Command.Get.ANY),
                queue -> new Command.Get(queue, 0, "not a selector ("),
                queue -> put(queue),
                queue -> new Command.Ack(queue, 1L, Command.NO_TRANSACTION),
                queue -> new Command.Nack(queue, 1L),
                queue -> new Command.Release(queue, 1L),
                Command.QueueStats::new,
                Command.PurgeQueue::new,
                Command.DeleteQueue::new,
                queue -> new Command.DefineQueue(queue, true, 5, null, 30_000L),
                queue -> new Command.DefineQueue("MINE", true, 5, queue, 30_000L));
        for (Function<String, Command> command : commands) {
            for (String user : List.of("all", "producer")) {
                Response.Error of = refused(user, command.apply(there));
                Response.Error none = refused(user, command.apply(missing));
                assertEquals(none.errorCode(), of.errorCode(), of.message());
                assertEquals(none.message().replace("no-such", "theirs"), of.message());
            }
        }
        assertTrue(manager.queueStats(there).isPresent());
        assertFalse(audit.with("denied", "principal=all", "permission=admin", "queue=$audit/#").isEmpty(),
                "the operator is told: " + audit);
    }

    @Test
    @DisplayName("what a producer may publish to does not say who is subscribed")
    void whatAProducerFindsOut() throws Exception {
        Response.Error of = refused("producer", put(subscribed("billing", "orders/eu")));
        Response.Error none = refused("producer", put(Subscription.queueNameOf("no-such")));
        assertEquals(ErrorCode.NOT_AUTHORIZED, of.errorCode());
        assertEquals(none.errorCode(), of.errorCode());
        assertEquals(none.message().replace("no-such", "billing"), of.message());
        assertEquals(1, audit.with("denied", "principal=producer", "permission=put",
                "queue=RelayMQ.SUB.billing").size(), audit.toString());
    }

    @Test
    @DisplayName("somebody holding a delivery when the right goes is told that, and not that it is nothing")
    void holdingADelivery() throws Exception {
        String queue = subscribed("both", "orders/#");
        manager.publish("orders", new byte[1]);
        try (TestClient all = as("all")) {
            long id = assertInstanceOf(Response.Delivered.class,
                    all.send(Command.Get.immediate(queue))).messageId();
            manager.deleteSubscription("both");
            subscribed("both", "$audit/#");
            for (Command settling : List.of(new Command.Ack(queue, id, Command.NO_TRANSACTION),
                    new Command.Nack(queue, id), new Command.Release(queue, id))) {
                assertEquals(ErrorCode.NOT_AUTHORIZED, assertInstanceOf(Response.Error.class,
                        all.send(settling)).errorCode());
            }
        }
    }

    @Test
    @DisplayName("a name that is taken is only described to somebody who could have taken it")
    void aNameThatIsTaken() throws Exception {
        subscribed("payroll-app", "payroll/run");
        Response.Error error = refused("below", subscribe("payroll-app", "orders/eu"));
        assertEquals(ErrorCode.SUBSCRIPTION_ERROR, error.errorCode());
        assertFalse(error.message().contains("payroll/run"), error.message());
        assertEquals(1, audit.with("denied", "principal=below", "queue=payroll/run").size());
        assertTrue(refused("all", subscribe("payroll-app", "orders/eu")).message()
                .contains("payroll/run"));
    }

    @Test
    @DisplayName("a get that would wait is refused at once, whoever is waiting before it")
    void aGetThatWaits() throws Exception {
        manager.defineQueue(QueueConfig.persistent("PAYROLL"));
        try (TestClient consumer = as("all"); TestClient nobody = as("nobody")) {
            consumer.sendWithoutWaiting(new Command.Get("PAYROLL", 20_000, Command.Get.ANY));
            assertInstanceOf(Response.Pong.class, consumerIsParked(consumer));
            long before = System.nanoTime();
            assertEquals(ErrorCode.NOT_AUTHORIZED, assertInstanceOf(Response.Error.class,
                    nobody.send(new Command.Get("PAYROLL", LONG, Command.Get.ANY))).errorCode());
            assertTrue(System.nanoTime() - before < LONG * 1_000_000, "it did not wait for its turn");
        }
    }

    /** A ping after it on the same connection is answered once the get has been parked. */
    private static Response consumerIsParked(TestClient consumer) throws IOException {
        consumer.sendWithoutWaiting(new Command.Ping());
        return consumer.receive().response();
    }

    @Test
    @DisplayName("nothing is put straight on a subscription's queue, whatever the rights")
    void puttingPastTheTopic() throws Exception {
        String queue = subscribed("billing", "orders/eu");
        Response.Error there = refused("all", put(queue));
        assertEquals(ErrorCode.INVALID_ARGUMENT, there.errorCode());
        assertEquals(there.message().replace("billing", "no-such"),
                refused("all", put(Subscription.queueNameOf("no-such"))).message());
        assertEquals(0, manager.queueStats(queue).orElseThrow().depth());
    }

    @Test
    @DisplayName("a subscription's queue goes when it does, and its topic can always be published to")
    void deletingTheQueueOnly() throws Exception {
        String queue = subscribed("billing", "orders/eu");
        assertTrue(refused("all", new Command.DeleteQueue(queue)).message().contains("unsubscribe"));
        assertEquals(1, assertInstanceOf(Response.Published.class,
                ask("all", publish("orders/eu"))).delivered());
        assertEquals(ErrorCode.INVALID_ARGUMENT, refused("all",
                new Command.DefineQueue("ORDERS", true, 5, queue, 30_000L)).errorCode());
        assertInstanceOf(Response.Ok.class, ask("all", new Command.Unsubscribe("billing")));
        assertTrue(manager.queueStats(queue).isEmpty());
    }

    @Test
    @DisplayName("somebody with no rights cannot keep a queue from being deleted")
    void deletingWhileSomebodyHasATransactionOpen() throws Exception {
        manager.defineQueue(QueueConfig.persistent("OLD"));
        try (TestClient nobody = as("nobody")) {
            assertInstanceOf(Response.TransactionBegun.class,
                    nobody.send(new Command.BeginTransaction()));
            assertInstanceOf(Response.Purged.class, ask("all", new Command.DeleteQueue("OLD")));
        }
    }
}
