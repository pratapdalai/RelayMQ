package com.relaymq.client;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import com.relaymq.server.LogLines;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.TestBrokers;
import com.relaymq.server.TestPorts;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A client and brokers of other releases: which version they settle on, and what a client does when
 * it is refused, or let down, while it is reconnecting.
 */
@Timeout(60)
class ClientVersionTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path directory;

    private final int port = TestPorts.next();

    private ClientConfig config() {
        return config(port);
    }

    private static ClientConfig config(int port) {
        return ClientConfig.of("127.0.0.1", port, "client")
                .withRequestTimeout(Duration.ofSeconds(10))
                .withConnectTimeout(Duration.ofSeconds(5))
                .withReconnectPolicy(new ReconnectPolicy(true, ReconnectPolicy.UNLIMITED,
                        Duration.ofMillis(10), Duration.ofMillis(20), 1.5));
    }

    private interface WithBroker {
        void run() throws Exception;
    }

    private void whileBrokerSpeaks(VersionRange versions, WithBroker test) throws Exception {
        try (QueueManager manager = QueueManager.open(directory, WriteAheadLog.Config.durable(),
                Clock.systemUTC());
             RelayMqServer server = TestBrokers.speaking(versions, manager,
                     ServerConfig.ephemeral().withPort(port))) {
            test.run();
        }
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

    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a client follows its broker through an upgrade and back")
    void agreesAgainOnEachReconnection() throws Exception {
        RelayMqClient[] client = new RelayMqClient[1];
        try {
            whileBrokerSpeaks(VersionRange.only(12), () -> {
                client[0] = RelayMqClient.connect(config());
                assertEquals(OptionalInt.of(12), client[0].protocolVersion());
                client[0].defineQueue(QueueDefinition.persistent(ORDERS));
                client[0].put(ORDERS, "under the old one");
                assertEquals(12, client[0].brokerStatistics().protocolVersion());
                assertEquals(12, client[0].brokerStatistics().oldestProtocolVersion());
            });
            await("the client to notice", () -> !client[0].isConnected());
            assertEquals(OptionalInt.empty(), client[0].protocolVersion());

            whileBrokerSpeaks(new VersionRange(12, 13), () -> {
                assertEquals("under the old one", client[0].get(ORDERS).orElseThrow().bodyAsString());
                assertEquals(OptionalInt.of(13), client[0].protocolVersion());
                assertEquals(13, client[0].brokerStatistics().protocolVersion());
                assertEquals(12, client[0].brokerStatistics().oldestProtocolVersion());
                assertEquals(1, client[0].brokerStatistics().logFormat());
            });
            await("the client to notice", () -> !client[0].isConnected());

            whileBrokerSpeaks(VersionRange.only(12), () -> {
                client[0].put(ORDERS, "rolled back");
                assertEquals(OptionalInt.of(12), client[0].protocolVersion());
            });
        } finally {
            if (client[0] != null) {
                client[0].close();
            }
        }
    }

    @Test
    @DisplayName("a client that speaks only the version before is served in it")
    void anOlderClientIsServed() throws Exception {
        whileBrokerSpeaks(VersionRange.SPOKEN, () -> {
            try (RelayMqClient client = RelayMqClient.connect(config(), VersionRange.only(12))) {
                assertEquals(OptionalInt.of(12), client.protocolVersion());
                client.defineQueue(QueueDefinition.persistent(ORDERS));
                client.put(ORDERS, "hello");
                assertEquals("hello", client.get(ORDERS).orElseThrow().bodyAsString());
                assertEquals(Protocol.VERSION, client.brokerStatistics().protocolVersion(), "what the broker can speak");
            }
        });
    }

    @Test
    @DisplayName("a client refused at first is told why, and does not go on trying")
    void aRefusalOnConnectingIsThrown() throws Exception {
        whileBrokerSpeaks(VersionRange.only(12), () -> {
            BrokerException refused = assertThrows(BrokerException.class,
                    () -> RelayMqClient.connect(config(), VersionRange.only(13)));
            assertEquals(ErrorCode.UNSUPPORTED_VERSION, refused.errorCode());
            assertTrue(refused.getMessage().contains("speaks protocol version 12")
                    && refused.getMessage().contains("upgrade the broker"), refused.getMessage());
        });

        // Nobody holds that client, so one that went on trying would do it for ever.
        int elsewhere = TestPorts.next();
        try (ScriptedBroker broker = new ScriptedBroker(elsewhere, command ->
                new ScriptedBroker.AndHangUp(new Response.Error(ErrorCode.UNSUPPORTED_VERSION,
                        "this broker speaks protocol version 14")))) {
            assertThrows(BrokerException.class, () -> RelayMqClient.connect(config(elsewhere)));
            Thread.sleep(300);
            assertEquals(1, broker.received.size(), "it waits 10 to 20ms between attempts");
        }
    }

    @Test
    @DisplayName("an answer in a version the client did not offer is not a connection")
    void aVersionNotOfferedIsRefused() throws Exception {
        try (ScriptedBroker broker = new ScriptedBroker(port,
                command -> new Response.Connected(Protocol.VERSION + 1, "from the future"))) {
            ConnectionException refused = assertThrows(ConnectionException.class,
                    () -> RelayMqClient.connect(config()));
            assertTrue(refused.getMessage().contains("did not offer"), refused.getMessage());
            assertEquals(1, broker.received.size());
        }
    }

    @Test
    @DisplayName("a client refused while reconnecting says why, once in the log and to every caller")
    void aRefusalWhileReconnectingIsReported() throws Exception {
        AtomicInteger connects = new AtomicInteger();
        Response accepted = new Response.Connected(Protocol.VERSION, "scripted");
        try (LogLines log = new LogLines(RelayMqClient.class.getName());
             ScriptedBroker broker = new ScriptedBroker(port, command -> switch (command) {
            case Command.Connect c when connects.incrementAndGet() == 1 -> accepted;
            case Command.Connect c -> new Response.Error(ErrorCode.UNSUPPORTED_VERSION,
                    "this broker speaks protocol version 14");
            default -> new ScriptedBroker.AndHangUp(new Response.Pong());
        });
             RelayMqClient client = RelayMqClient.connect(
                     config().withConnectTimeout(Duration.ofMillis(500)))) {
            client.ping();
            await("several refusals", () -> connects.get() >= 5);

            ConnectionException failure = assertThrows(ConnectionException.class, client::ping);
            assertTrue(failure.getMessage().contains("this broker speaks protocol version 14"),
                    failure.getMessage());
            assertEquals(ErrorCode.UNSUPPORTED_VERSION, assertInstanceOf(BrokerException.class,
                    failure.getCause()).errorCode());
            assertEquals(1, log.with("WARNING").size(), log.toString());
        }
    }

    @Test
    @DisplayName("a client whose password was changed says so once, and not each time it is told to wait")
    void aWrongPasswordIsReportedOnce() throws Exception {
        AtomicInteger connects = new AtomicInteger();
        try (LogLines log = new LogLines(RelayMqClient.class.getName());
             ScriptedBroker broker = new ScriptedBroker(port, command -> {
                 if (!(command instanceof Command.Connect)) {
                     return new ScriptedBroker.AndHangUp(new Response.Pong());
                 }
                 int turn = connects.incrementAndGet();
                 return turn == 1 ? new Response.Connected(Protocol.VERSION, "scripted")
                         : turn == 2 ? new Response.Error(ErrorCode.TOO_MANY_CONNECTIONS, "full")
                         : turn % 5 == 0 ? new Response.Error(ErrorCode.AUTHENTICATION_FAILED, "no")
                         : new Response.Error(ErrorCode.TOO_MANY_ATTEMPTS,
                                 "too many; try again in " + (1000 - turn) + " seconds");
             });
             RelayMqClient client = RelayMqClient.connect(config())) {
            client.ping();
            await("a dozen refusals", () -> connects.get() >= 14);

            // Full, then told twice to wait without having been told why, then why. After that, nothing new.
            assertEquals(3, log.with("WARNING").size(), log.toString());
            assertEquals(1, log.with("WARNING", "AUTHENTICATION_FAILED").size(), log.toString());
        }
    }

    @Test
    @DisplayName("a broker that goes away as it lets the client back in does not strand the client")
    void survivesABrokerThatLeavesAtOnce() throws Exception {
        AtomicInteger connects = new AtomicInteger();
        Response accepted = new Response.Connected(Protocol.VERSION, "scripted");
        int flaky = 100;
        try (ScriptedBroker broker = new ScriptedBroker(port, command -> switch (command) {
            case Command.Connect c -> connects.incrementAndGet() <= flaky && connects.get() > 1
                    ? new ScriptedBroker.AndHangUp(accepted) : accepted;
            default -> connects.get() == 1
                    ? new ScriptedBroker.AndHangUp(new Response.Pong()) : new Response.Pong();
        });
             RelayMqClient client = RelayMqClient.connect(config())) {
            client.ping();
            await("the client to outlast it", () -> connects.get() > flaky && client.isConnected());
            client.ping();

            // A hundred of those seldom hit the moment that matters, which is a close between the
            // answer being read and being acted on. So here is a channel for which it has passed.
            Response.Connected answer = new Response.Connected(Protocol.VERSION, "scripted");
            EmbeddedChannel gone = new EmbeddedChannel();
            gone.close();
            assertThrows(ConnectionException.class, () -> client.use(gone, answer));
            client.ping();
        }
    }

    @Test
    @DisplayName("a handshake nobody answers does not leave its socket behind")
    void anUnansweredHandshakeIsHungUpOn() throws Exception {
        // While reconnecting, and not on the first connect: a client that fails that one is shut
        // down altogether, which closes its sockets whatever else it does.
        AtomicInteger connects = new AtomicInteger();
        try (ScriptedBroker broker = new ScriptedBroker(port, command -> switch (command) {
            case Command.Connect c when connects.incrementAndGet() == 1 ->
                    new Response.Connected(Protocol.VERSION, "scripted");
            case Command.Connect c -> ScriptedBroker.SILENCE;
            default -> new ScriptedBroker.AndHangUp(new Response.Pong());
        });
             RelayMqClient client = RelayMqClient.connect(
                     config().withRequestTimeout(Duration.ofMillis(200)))) {
            client.ping();
            await("five attempts", () -> connects.get() >= 6);

            await("all but the last to be hung up on", () -> broker.openConnections() <= 1);
        }
    }

    @Test
    @DisplayName("a broker too old to requeue is not asked to, and the connection lives on")
    void aBrokerThatCannotRequeue() throws Exception {
        whileBrokerSpeaks(new VersionRange(12, 13), () -> {
            try (RelayMqClient client = RelayMqClient.connect(config())) {
                BrokerException refusal =
                        assertThrows(BrokerException.class, () -> client.requeue(ORDERS));
                assertEquals(ErrorCode.UNSUPPORTED_VERSION, refusal.errorCode());
                assertTrue(refusal.getMessage().contains("cannot requeue"), refusal.getMessage());
                client.ping();
                assertEquals(1, client.sessionEpoch(), "it was not cut off for asking");
            }
        });
    }
}
