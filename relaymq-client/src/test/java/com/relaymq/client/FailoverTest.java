package com.relaymq.client;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.BrokerPair;
import com.relaymq.server.LogLines;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.TestPorts;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A client that has been given every broker of a cluster, and one that has been given a single broker.
 *
 * <p>What a leader and a follower say is taken from real ones. What a broker does at an awkward moment,
 * such as saying nothing, or going away between two answers, is played.
 */
@Timeout(90)
class FailoverTest {

    private static final String ORDERS = "ORDERS";

    private static final Response WELCOME = new Response.Connected(Protocol.VERSION, "scripted");
    private static final Response FOLLOWS =
            new Response.Error(ErrorCode.NOT_LEADER, "this broker is a follower");

    @TempDir
    Path directory;

    private static ClientConfig config(int port, int... others) {
        ClientConfig config = ClientConfig.of("127.0.0.1", port, "client")
                .withRequestTimeout(Duration.ofSeconds(20))
                .withConnectTimeout(Duration.ofSeconds(20))
                .withReconnectPolicy(new ReconnectPolicy(true, ReconnectPolicy.UNLIMITED,
                        Duration.ofMillis(10), Duration.ofMillis(20), 1.5));
        for (int other : others) {
            config = config.withFailover("127.0.0.1", other);
        }
        return config;
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("waited 20 seconds for " + what);
            }
            Thread.sleep(5);
        }
    }

    /** What a broker that leads answers, with everything else left to {@code script}. */
    private static Function<Command, Object> leading(Function<Command, Object> script) {
        return command -> switch (command) {
            case Command.Connect c -> WELCOME;
            case Command.BeginTransaction b -> new Response.TransactionBegun(7);
            case Command.RollbackTransaction r -> new Response.Ok();
            default -> script.apply(command);
        };
    }

    /** What one that follows answers, whatever it is asked. */
    private static Object following(Command command) {
        return command instanceof Command.Connect ? WELCOME : FOLLOWS;
    }

    // ----------------------------------------------------------------------------------------
    // Finding the leader
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("of a follower and a leader it uses the leader, whichever is named first")
    void findsTheLeader() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory);
             RelayMqClient one = RelayMqClient.connect(
                     config(brokers.first.port, brokers.second.port));
             RelayMqClient other = RelayMqClient.connect(
                     config(brokers.second.port, brokers.first.port))) {
            one.defineQueue(QueueDefinition.persistent(ORDERS));
            other.put(ORDERS, "found");
            assertEquals("found", one.get(ORDERS).orElseThrow().bodyAsString());

            assertEquals(1, other.sessionEpoch(), "being told to go elsewhere is not a session");
            assertTrue(other.toString().contains(":" + brokers.first.port), other.toString());
            assertEquals(0, one.brokerStatistics().openTransactions(), "asking left one behind");
        }
    }

    @Test
    @DisplayName("while nobody leads it goes on asking, and leaves no connection behind at any of them")
    void waitsForOneToLead() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        int first = TestPorts.next();
        int second = TestPorts.next();
        try (ScriptedBroker follower = new ScriptedBroker(first, FailoverTest::following);
             ScriptedBroker elected = new ScriptedBroker(second, command -> switch (command) {
                 case Command.BeginTransaction b when asked.incrementAndGet() < 5 -> FOLLOWS;
                 default -> leading(c -> new Response.Pong()).apply(command);
             });
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            client.ping();
            assertEquals(5, asked.get());
            assertEquals(5, follower.received(Command.Connect.class).size(), "once in each round");
            await("the others to be hung up on",
                    () -> follower.openConnections() == 0 && elected.openConnections() == 1);
        }
    }

    @Test
    @DisplayName("nor does it wait out a policy that would have it asleep when one is elected")
    void theWaitBetweenRoundsHasALimit() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        int first = TestPorts.next();
        int second = TestPorts.next();
        // After the second round half a minute, which there is not. A tenth of the time there is, though.
        ReconnectPolicy steep = new ReconnectPolicy(true, ReconnectPolicy.UNLIMITED,
                Duration.ofMillis(50), Duration.ofSeconds(30), 1000);
        try (ScriptedBroker follower = new ScriptedBroker(first, FailoverTest::following);
             ScriptedBroker elected = new ScriptedBroker(second, command -> switch (command) {
                 case Command.BeginTransaction b when asked.incrementAndGet() < 3 -> FOLLOWS;
                 default -> leading(c -> new Response.Pong()).apply(command);
             });
             RelayMqClient client = RelayMqClient.connect(
                     config(first, second).withReconnectPolicy(steep))) {
            client.ping();
            assertEquals(3, asked.get());
        }
    }

    @Test
    @DisplayName("when time is up it says what became of every address")
    void namesEveryAddress() throws Exception {
        int nobody = TestPorts.next();
        try (BrokerPair brokers = new BrokerPair(directory)) {
            ConnectionException failure = assertThrows(ConnectionException.class,
                    () -> RelayMqClient.connect(config(nobody, brokers.second.port)
                            .withConnectTimeout(Duration.ofSeconds(1))));
            String said = failure.getMessage();
            assertTrue(said.contains("127.0.0.1:" + nobody + " (could not connect"), said);
            assertTrue(said.contains("127.0.0.1:" + brokers.second.port + " (NOT_LEADER"), said);
            assertTrue(said.contains("PT1S"), said);
        }
    }

    @Test
    @DisplayName("an address that says nothing leaves time to ask the others")
    void silenceDoesNotUseUpTheTime() throws Exception {
        int silent = TestPorts.next();
        int second = TestPorts.next();
        try (ScriptedBroker hung = new ScriptedBroker(silent, command -> ScriptedBroker.SILENCE);
             ScriptedBroker leader = new ScriptedBroker(second, leading(c -> new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(silent, second)
                     .withConnectTimeout(Duration.ofSeconds(4)))) {
            client.ping();
            assertEquals(1, hung.received.size());
        }
    }

    // ----------------------------------------------------------------------------------------
    // Moving
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("when the leader goes away the client carries on with the one that takes over")
    void followsALeaderThatDied() throws Exception {
        try (LogLines log = new LogLines(RelayMqClient.class.getName());
             BrokerPair brokers = new BrokerPair(directory);
             RelayMqClient client = RelayMqClient.connect(
                     config(brokers.first.port, brokers.second.port))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "before");

            brokers.loseTheFirst();
            await("the client to move", () -> client.isConnected() && client.sessionEpoch() == 2);

            client.put(ORDERS, "after");
            assertEquals("before", client.get(ORDERS).orElseThrow().bodyAsString());
            assertEquals("after", client.get(ORDERS).orElseThrow().bodyAsString());
            assertTrue(client.toString().contains(":" + brokers.second.port), client.toString());
            assertEquals(1, log.with("INFO", "reconnected to 127.0.0.1:" + brokers.second.port).size(),
                    log.toString());
        }
    }

    @Test
    @DisplayName("a command refused by a broker that stopped leading is the caller's, and the next is not")
    void movesWhenToldNotLeader() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory);
             RelayMqClient client = RelayMqClient.connect(
                     config(brokers.first.port, brokers.second.port))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "held");
            RelayMqMessage held = client.get(ORDERS).orElseThrow();
            ClientTransaction open = client.beginTransaction();

            brokers.changePlaces();
            assertTrue(client.isConnected(), "nothing has told it yet");
            BrokerException refused = assertThrows(BrokerException.class,
                    () -> client.put(ORDERS, "refused"));
            assertEquals(ErrorCode.NOT_LEADER, refused.errorCode());

            client.put(ORDERS, "accepted");
            assertEquals(2, client.sessionEpoch());
            assertEquals(2, brokers.second.depth(ORDERS), "the refused one must not have been sent again");

            assertThrows(SessionLostException.class, () -> client.acknowledge(held));
            assertThrows(SessionLostException.class, open::commit);
        }
    }

    @Test
    @DisplayName("a transaction and a message do not cross to the next broker with a call that was waiting")
    void nothingCrossesWhileWaiting() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        CountDownLatch elected = new CountDownLatch(1);
        try (ScriptedBroker old = new ScriptedBroker(first, leading(command -> switch (command) {
                 case Command.Get g -> new Response.Delivered(3, ORDERS, (byte) 4, 0, 0, 0, 0,
                         java.util.Map.of(), new byte[0]);
                 default -> FOLLOWS;
             }));
             ScriptedBroker next = new ScriptedBroker(second, command -> {
                 if (command instanceof Command.Connect) {
                     awaitLatch(elected);
                 }
                 return leading(c -> new Response.Ok()).apply(command);
             });
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            ClientTransaction open = client.beginTransaction();
            RelayMqMessage held = client.get(ORDERS).orElseThrow();
            assertThrows(BrokerException.class, client::ping);

            // Both begin while there is no connection, when the session is still the old one.
            Waiting commit = new Waiting(open::commit);
            Waiting acknowledge = new Waiting(() -> client.acknowledge(held));
            commit.awaitWaiting();
            acknowledge.awaitWaiting();
            assertEquals(1, client.sessionEpoch());
            elected.countDown();

            assertInstanceOf(SessionLostException.class, commit.failure());
            assertInstanceOf(SessionLostException.class, acknowledge.failure());
            assertThrows(SessionLostException.class, open::rollback);
            assertEquals(0, next.received(Command.CommitTransaction.class).size());
            assertEquals(0, next.received(Command.Ack.class).size());
        }
    }

    @Test
    @DisplayName("what the old broker answers once there is a new one belongs to the old session")
    void aLateAnswerIsOfItsOwnSession() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        CountDownLatch allSent = new CountDownLatch(1);
        CountDownLatch moved = new CountDownLatch(1);
        AtomicInteger begun = new AtomicInteger();
        try (ScriptedBroker old = new ScriptedBroker(first, command -> switch (command) {
                 case Command.Ping p -> {
                     awaitLatch(allSent);
                     yield FOLLOWS;
                 }
                 case Command.Get g -> {
                     awaitLatch(moved);
                     yield new Response.Delivered(3, ORDERS, (byte) 4, 0, 0, 0, 0,
                             java.util.Map.of(), new byte[0]);
                 }
                 case Command.BeginTransaction b when begun.incrementAndGet() > 1 -> {
                     awaitLatch(moved);
                     yield new Response.TransactionBegun(8);
                 }
                 default -> leading(c -> new Response.Ok()).apply(command);
             });
             ScriptedBroker next = new ScriptedBroker(second, leading(c -> new Response.Ok()));
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            CompletableFuture<Response> refused = client.sendAsync(new Command.Ping());
            AtomicReference<RelayMqMessage> message = new AtomicReference<>();
            AtomicReference<ClientTransaction> transaction = new AtomicReference<>();
            Waiting get = new Waiting(() -> message.set(client.get(ORDERS).orElseThrow()));
            Waiting begin = new Waiting(() -> transaction.set(client.beginTransaction()));
            get.awaitWaiting();
            begin.awaitWaiting();
            allSent.countDown();
            assertEquals(FOLLOWS, refused.get());
            await("the client to move", () -> client.sessionEpoch() == 2);
            moved.countDown();

            assertNull(get.failure());
            assertNull(begin.failure());
            assertThrows(SessionLostException.class, () -> client.acknowledge(message.get()));
            assertThrows(SessionLostException.class, () -> transaction.get().commit());
            assertEquals(0, next.received(Command.Ack.class).size());
            assertEquals(0, next.received(Command.CommitTransaction.class).size());
        }
    }

    /** A call made on a thread of its own, that is expected to wait and then to fail. */
    private static final class Waiting {
        private final CompletableFuture<Throwable> outcome = new CompletableFuture<>();
        private final Thread thread;

        Waiting(Runnable call) {
            thread = new Thread(() -> {
                try {
                    call.run();
                    outcome.complete(null);
                } catch (Throwable e) {
                    outcome.complete(e);
                }
            }, "failover-test-caller");
            thread.setDaemon(true);
            thread.start();
        }

        void awaitWaiting() throws InterruptedException {
            await("the call to wait", () -> thread.getState() == Thread.State.TIMED_WAITING);
        }

        Throwable failure() throws Exception {
            return outcome.get();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    @DisplayName("everything already sent to the broker that is left gets its own answer")
    void answersStillDueAreNotLost() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        CountDownLatch allSent = new CountDownLatch(1);
        try (ScriptedBroker old = new ScriptedBroker(first, leading(command -> {
                 awaitLatch(allSent);
                 return FOLLOWS;
             }));
             ScriptedBroker next = new ScriptedBroker(second, leading(c -> new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            List<CompletableFuture<Long>> puts = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                puts.add(client.putAsync(ORDERS, new byte[10], PutOptions.defaults()));
            }
            allSent.countDown();

            for (CompletableFuture<Long> put : puts) {
                ExecutionException failure = assertThrows(ExecutionException.class, put::get);
                BrokerException refused = assertInstanceOf(BrokerException.class, failure.getCause(),
                        "a put that was refused must not look like one that may have been stored");
                assertEquals(ErrorCode.NOT_LEADER, refused.errorCode());
            }
            client.ping();
            assertEquals(2, client.sessionEpoch());
            assertEquals(0, next.received(Command.Put.class).size());
            await("the old connection to be closed", () -> old.openConnections() == 0);
        }
    }

    @Test
    @DisplayName("the connection that was left closes without disturbing the one that replaced it")
    void theOldConnectionTakesNothingWithIt() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        CountDownLatch leftBehind = new CountDownLatch(1);
        try (ScriptedBroker old = new ScriptedBroker(first, leading(command ->
                     command instanceof Command.Get ? ScriptedBroker.SILENCE : FOLLOWS));
             ScriptedBroker next = new ScriptedBroker(second, leading(command -> {
                 awaitLatch(leftBehind);
                 return new Response.Pong();
             }));
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            // Never answered, so the old connection is kept for it as long as one is.
            CompletableFuture<Response> parked = client.sendAsync(new Command.Get(ORDERS, 60_000));
            assertThrows(BrokerException.class, client::ping);

            CompletableFuture<Response> onTheNew = client.sendAsync(new Command.Ping());
            assertEquals(2, client.sessionEpoch());
            assertInstanceOf(ConnectionException.class,
                    assertThrows(ExecutionException.class, parked::get).getCause());
            await("the old connection to go", () -> old.openConnections() == 0);
            leftBehind.countDown();

            assertInstanceOf(Response.Pong.class, onTheNew.get());
            assertEquals(2, client.sessionEpoch());
            assertEquals(1, next.received(Command.Connect.class).size());
        }
    }

    @Test
    @DisplayName("a leader short of replicas is still the leader")
    void notReplicatedIsNoReasonToMove() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        try (ScriptedBroker leader = new ScriptedBroker(first, leading(command ->
                     command instanceof Command.Ping ? new Response.Pong()
                             : new Response.Error(ErrorCode.NOT_REPLICATED, "one replica of two")));
             ScriptedBroker other = new ScriptedBroker(second, leading(c -> new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            BrokerException refused = assertThrows(BrokerException.class,
                    () -> client.put(ORDERS, "durable here"));
            assertEquals(ErrorCode.NOT_REPLICATED, refused.errorCode());
            client.ping();

            assertEquals(1, client.sessionEpoch());
            assertEquals(1, leader.received(Command.Put.class).size(), "nothing is sent twice");
            assertEquals(0, other.received.size());
        }
    }

    @Test
    @DisplayName("a consumer that only waits hears at once that its broker has stopped leading")
    void aWaitingConsumerMoves() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory);
             RelayMqClient client = RelayMqClient.connect(
                     config(brokers.first.port, brokers.second.port)
                             .withRequestTimeout(Duration.ofMinutes(10)));
             RelayMqClient producer = RelayMqClient.connect(config(brokers.second.port,
                     brokers.first.port))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            // As long as the broker will hold it, which is for thirty seconds.
            long since = System.nanoTime();
            CompletableFuture<Response> parked = client.sendAsync(new Command.Get(ORDERS, 600_000));
            // Parked, and found nothing there. Looked for any later it would be refused for that alone.
            Thread.sleep(300);

            brokers.changePlaces();
            assertEquals(ErrorCode.NOT_LEADER,
                    assertInstanceOf(Response.Error.class, parked.get()).errorCode());
            assertTrue(System.nanoTime() - since < Duration.ofSeconds(25).toNanos(),
                    "only when the wait was over");
            assertThrows(BrokerException.class, producer::beginTransaction);
            producer.put(ORDERS, "elsewhere");
            assertEquals("elsewhere", client.receive(ORDERS, Duration.ofSeconds(20))
                    .orElseThrow().bodyAsString());
        }
    }

    // ----------------------------------------------------------------------------------------
    // Silence, which is all there is to see of a machine without power
    // ----------------------------------------------------------------------------------------

    /** Leads, and answers what {@code script} does, until it is told to say nothing ever again. */
    private static Function<Command, Object> untilSilent(AtomicBoolean silent,
                                                         Function<Command, Object> script) {
        return command -> silent.get() ? ScriptedBroker.SILENCE : leading(script).apply(command);
    }

    @Test
    @DisplayName("a request to a leader that has gone silent times out, and the next goes to another")
    void leavesALeaderThatGoesSilent() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        AtomicBoolean silent = new AtomicBoolean();
        try (LogLines log = new LogLines(RelayMqClient.class.getName());
             ScriptedBroker old = new ScriptedBroker(first,
                     untilSilent(silent, c -> new Response.Pong()));
             ScriptedBroker next = new ScriptedBroker(second, leading(command ->
                     command instanceof Command.Put ? new Response.PutAccepted(5)
                             : new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(first, second)
                     .withRequestTimeout(Duration.ofSeconds(2)))) {
            client.ping();
            silent.set(true);
            RequestTimeoutException lost = assertThrows(RequestTimeoutException.class,
                    () -> client.put(ORDERS, "lost"));
            assertTrue(lost.getMessage().contains("may or may not have been applied"),
                    lost.getMessage());

            assertEquals(5, client.put(ORDERS, "accepted"));
            assertEquals(2, client.sessionEpoch());
            assertEquals(1, old.received(Command.Put.class).size());
            assertEquals(List.of("accepted"), next.received(Command.Put.class).stream()
                    .map(put -> new String(put.body())).toList(), "nothing is sent twice");
            assertEquals(1, log.with("INFO", "127.0.0.1:" + first + " has stopped answering").size(),
                    log.toString());
        }
    }

    @Test
    @DisplayName("so does a client that has asked for nothing, or that waits for no answer")
    void leavesItWithoutBeingAsked() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        AtomicBoolean silent = new AtomicBoolean();
        try (ScriptedBroker old = new ScriptedBroker(first,
                     untilSilent(silent, c -> new Response.Pong()));
             ScriptedBroker next = new ScriptedBroker(second, leading(c -> new Response.Pong()));
             RelayMqClient idle = RelayMqClient.connect(config(first, second)
                     .withRequestTimeout(Duration.ofSeconds(2)));
             RelayMqClient pipelining = RelayMqClient.connect(config(first, second)
                     .withRequestTimeout(Duration.ofSeconds(2)))) {
            silent.set(true);
            CompletableFuture<Long> put =
                    pipelining.putAsync(ORDERS, new byte[1], PutOptions.defaults());
            await("both to move", () -> idle.sessionEpoch() == 2 && pipelining.sessionEpoch() == 2);

            Throwable lost = assertThrows(ExecutionException.class, put::get).getCause();
            assertInstanceOf(ConnectionException.class, lost);
            assertTrue(lost.getMessage().contains("may or may not have been applied"),
                    lost.getMessage());
            await("the old connections to be closed", () -> old.openConnections() == 0);
            assertEquals(0, next.received(Command.Put.class).size());
            assertEquals(2, idle.sessionEpoch());
            assertEquals(2, pipelining.sessionEpoch());
        }
    }

    @Test
    @DisplayName("a broker that answers a ping is not left for being slow with something else")
    void slowIsNotSilent() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        try (ScriptedBroker slow = new ScriptedBroker(first, leading(command ->
                     command instanceof Command.Ping ? new Response.Pong() : ScriptedBroker.SILENCE));
             ScriptedBroker other = new ScriptedBroker(second, leading(c -> new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(first, second)
                     .withRequestTimeout(Duration.ofSeconds(4)))) {
            CompletableFuture<Response> parked = client.sendAsync(new Command.Get(ORDERS, 600_000));
            assertThrows(RequestTimeoutException.class, () -> client.put(ORDERS, "slow"));
            // Each after a second of silence, and three of those in a row are too many.
            await("it to be asked again", () -> slow.received(Command.Ping.class).size() >= 5);

            assertFalse(parked.isDone());
            assertEquals(1, client.sessionEpoch());
            assertEquals(0, other.received.size());
        }
    }

    @Test
    @DisplayName("a real broker answers a ping while it holds a request open, and so keeps its client")
    void waitingIsNotSilence() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory);
             RelayMqClient client = RelayMqClient.connect(
                     config(brokers.first.port, brokers.second.port)
                             .withRequestTimeout(Duration.ofSeconds(4)))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            assertInstanceOf(Response.NoMessage.class,
                    client.sendAsync(new Command.Get(ORDERS, 6_000)).get());
            assertEquals(1, client.sessionEpoch());
        }
    }

    // ----------------------------------------------------------------------------------------
    // Being refused, and being closed
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a wrong password is told to each broker once, and to the caller at once")
    void aWrongPasswordIsNotRepeated() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        Response wrong = new Response.Error(ErrorCode.AUTHENTICATION_FAILED, "no");
        try (ScriptedBroker one = new ScriptedBroker(first, c -> new ScriptedBroker.AndHangUp(wrong));
             ScriptedBroker other = new ScriptedBroker(second,
                     c -> new ScriptedBroker.AndHangUp(wrong))) {
            BrokerException refused = assertThrows(BrokerException.class,
                    () -> RelayMqClient.connect(config(first, second)));
            assertEquals(ErrorCode.AUTHENTICATION_FAILED, refused.errorCode());
            assertTrue(refused.getMessage().contains(":" + first)
                    && refused.getMessage().contains(":" + second), refused.getMessage());
            assertEquals(1, one.received.size());
            assertEquals(1, other.received.size());
        }
    }

    @Test
    @DisplayName("nor is it repeated to one broker while another is still being asked")
    void onlyTheOthersAreAskedAgain() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        try (ScriptedBroker refusing = new ScriptedBroker(first, c -> new ScriptedBroker.AndHangUp(
                     new Response.Error(ErrorCode.AUTHENTICATION_FAILED, "no")));
             ScriptedBroker follower = new ScriptedBroker(second, FailoverTest::following)) {
            BrokerException refused = assertThrows(BrokerException.class,
                    () -> RelayMqClient.connect(config(first, second)
                            .withConnectTimeout(Duration.ofSeconds(1))));
            assertEquals(ErrorCode.AUTHENTICATION_FAILED, refused.errorCode());
            assertTrue(refused.getMessage().contains("NOT_LEADER"), refused.getMessage());
            assertEquals(1, refusing.received.size());
            int rounds = follower.received(Command.Connect.class).size();
            // Ten milliseconds after the first round, fifteen after the second and twenty from then on.
            assertTrue(rounds > 1 && rounds < 60, rounds + " rounds in a second");
        }
    }

    @Test
    @DisplayName("while reconnecting a refusal is in the log once, however the others word theirs")
    void aRefusalWhileReconnectingIsReportedOnce() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        AtomicInteger connects = new AtomicInteger();
        AtomicInteger asked = new AtomicInteger();
        try (LogLines log = new LogLines(RelayMqClient.class.getName());
             ScriptedBroker refusing = new ScriptedBroker(first, command -> switch (command) {
                 case Command.Connect c when connects.incrementAndGet() > 1 ->
                         new ScriptedBroker.AndHangUp(
                                 new Response.Error(ErrorCode.AUTHENTICATION_FAILED, "no"));
                 default -> leading(c -> new ScriptedBroker.AndHangUp(new Response.Pong()))
                         .apply(command);
             });
             ScriptedBroker follower = new ScriptedBroker(second, command ->
                     command instanceof Command.Connect ? WELCOME : new Response.Error(
                             ErrorCode.NOT_LEADER, "asked " + asked.incrementAndGet() + " times"));
             RelayMqClient client = RelayMqClient.connect(config(first, second))) {
            client.ping();
            await("several rounds", () -> connects.get() >= 6);
            assertEquals(1, log.with("WARNING").size(), log.toString());
            assertEquals(1, log.with("WARNING", "127.0.0.1:" + first, "127.0.0.1:" + second,
                    "AUTHENTICATION_FAILED").size(), log.toString());
        }
    }

    @Test
    @DisplayName("closing the client during a round ends the round")
    void closingEndsTheRound() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        AtomicBoolean gone = new AtomicBoolean();
        try (ScriptedBroker old = new ScriptedBroker(first, leading(command -> {
                 gone.set(true);
                 return new ScriptedBroker.AndHangUp(new Response.Pong());
             }));
             ScriptedBroker silent = new ScriptedBroker(second, command -> ScriptedBroker.SILENCE)) {
            List<Thread> before = reconnectors();
            RelayMqClient client = RelayMqClient.connect(
                    config(first, second).withConnectTimeout(Duration.ofMinutes(10))
                            .withRequestTimeout(Duration.ofMinutes(10)));
            client.ping();
            await("the second to be asked", () -> silent.received.size() == 1);

            client.close();
            assertTrue(gone.get());
            await("the round to end",
                    () -> reconnectors().stream().allMatch(before::contains));
            await("its connection to be closed", () -> silent.openConnections() == 0);
            assertEquals(1, old.received(Command.Connect.class).size(),
                    "the next address was tried for a client that had been closed");
        }
    }

    private static List<Thread> reconnectors() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().equals("relaymq-client-reconnect")).toList();
    }

    // ----------------------------------------------------------------------------------------
    // One address
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("given one address a client stays there, whoever leads")
    void oneAddressIsUsedAsItIs() throws Exception {
        try (BrokerPair brokers = new BrokerPair(directory);
             RelayMqClient onLeader = RelayMqClient.connect(config(brokers.first.port));
             RelayMqClient onFollower = RelayMqClient.connect(config(brokers.second.port))) {
            onLeader.defineQueue(QueueDefinition.persistent(ORDERS));
            brokers.awaitCopied();
            for (int i = 0; i < 2; i++) {
                assertEquals(ErrorCode.NOT_LEADER, assertThrows(BrokerException.class,
                        () -> onFollower.put(ORDERS, "refused")).errorCode());
            }
            assertEquals("follower", onFollower.replicationStatus().role());
            assertEquals(1, onFollower.sessionEpoch());
        }

        int port = TestPorts.next();
        try (ScriptedBroker broker = new ScriptedBroker(port, leading(c -> new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(port))) {
            client.ping();
            assertEquals(List.of(Command.Connect.class, Command.Ping.class),
                    broker.received.stream().map(Object::getClass).toList(), "it is asked nothing else");
        }

        try (ScriptedBroker silent = new ScriptedBroker(port, command ->
                     command instanceof Command.Connect ? WELCOME : ScriptedBroker.SILENCE);
             RelayMqClient client = RelayMqClient.connect(
                     config(port).withRequestTimeout(Duration.ofSeconds(1)))) {
            assertThrows(RequestTimeoutException.class, client::ping);
            assertTrue(client.isConnected(), "there is nowhere else to go");
            assertEquals(1, client.sessionEpoch());
            assertEquals(2, silent.received.size());
        }
    }

    @Test
    @DisplayName("with reconnection off a client that is told to go elsewhere stays where it is")
    void withoutReconnectionItStays() throws Exception {
        int first = TestPorts.next();
        int second = TestPorts.next();
        try (ScriptedBroker old = new ScriptedBroker(first, leading(command ->
                     command instanceof Command.Ping ? new Response.Pong() : FOLLOWS));
             ScriptedBroker next = new ScriptedBroker(second, leading(c -> new Response.Pong()));
             RelayMqClient client = RelayMqClient.connect(config(first, second)
                     .withReconnectPolicy(ReconnectPolicy.none()))) {
            assertThrows(BrokerException.class, () -> client.put(ORDERS, "refused"));
            client.ping();
            assertEquals(1, client.sessionEpoch());
            assertEquals(0, next.received.size());
        }
    }

    @Test
    @DisplayName("the list keeps its order, survives every other setting, and refuses a repeat")
    void theListOfAddresses() {
        ClientConfig config = config(7001, 7002, 7003);
        assertEquals("[127.0.0.1:7001, 127.0.0.1:7002, 127.0.0.1:7003]",
                config.addresses().toString());
        ClientConfig changed = config.withRequestTimeout(Duration.ofSeconds(1))
                .withConnectTimeout(Duration.ofSeconds(1))
                .withReconnectPolicy(ReconnectPolicy.none())
                .withCredentials("user", "secret".toCharArray())
                .withTls(ClientTlsConfig.systemTrust());
        assertEquals(config.addresses(), changed.addresses());
        assertTrue(changed.toString().contains("127.0.0.1:7001, 127.0.0.1:7002, 127.0.0.1:7003 as"),
                changed.toString());

        assertThrows(IllegalArgumentException.class, () -> config.withFailover("127.0.0.1", 7001));
        assertThrows(IllegalArgumentException.class, () -> config.withFailover("127.0.0.1", 7003));
        assertThrows(IllegalArgumentException.class, () -> config.withFailover("127.0.0.1", 0));

        ClientConfig one = new ClientConfig("127.0.0.1", 7001, "client", Duration.ofSeconds(1),
                Duration.ofSeconds(1), ReconnectPolicy.none(), 1, config.credentials(), null);
        assertEquals(1, one.addresses().size());
        assertFalse(one.toString().contains("7002"));
    }
}
