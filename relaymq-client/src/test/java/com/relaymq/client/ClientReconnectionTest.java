package com.relaymq.client;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a reconnection does, and what it deliberately does not do.
 *
 * <p>A reconnection restores the connection but not the session. The broker rolls back a session's
 * open transactions and returns its leased messages the moment the connection drops, so anything
 * held across the gap refers to work that has already been undone. These tests pin down that the
 * client says so loudly rather than carrying on as though nothing happened.
 */
@Timeout(90)
class ClientReconnectionTest extends BrokerTestBase {

    private static final String ORDERS = "ORDERS";

    @Test
    @DisplayName("the client reconnects by itself after the broker comes back")
    void reconnectsAfterTheBrokerReturns() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("resilient"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            assertEquals(1, client.sessionEpoch());

            restartBroker();

            awaitTrue("the client to reconnect", client::isConnected);
            assertEquals(2, client.sessionEpoch(), "a reconnection must count as a new session");

            // And it works again.
            client.put(ORDERS, "after-reconnect");
            assertEquals("after-reconnect", client.get(ORDERS).orElseThrow().bodyAsString());
        }
    }

    @Test
    @DisplayName("a request made while the broker is away succeeds once it returns")
    void requestsWaitForReconnection() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("patient"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "before");

            shutDownBroker();
            awaitTrue("the client to notice the broker is gone", () -> !client.isConnected());

            // Bring the broker back on another thread while a request is waiting for a connection.
            Thread revive = new Thread(() -> {
                try {
                    Thread.sleep(150);
                    restartBroker();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }, "revive-broker");
            revive.start();

            client.put(ORDERS, "after");
            revive.join();

            assertEquals(2, client.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("a transaction from before a reconnection is refused, not silently committed")
    void staleTransactionIsRefused() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("interrupted"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            ClientTransaction stale = client.beginTransaction();
            stale.put(ORDERS, "never-to-be-committed");

            restartBroker();
            awaitTrue("the client to reconnect", client::isConnected);

            SessionLostException failure = assertThrows(SessionLostException.class, stale::commit);
            assertTrue(failure.getMessage().contains("rolled it back"), failure.getMessage());

            // And nothing from it survived.
            assertEquals(0, client.queueStatistics(ORDERS).depth(),
                    "a transaction broken by a disconnect must commit nothing");
        }
    }

    @Test
    @DisplayName("putting into a transaction from before a reconnection is refused too")
    void staleTransactionRefusesFurtherWork() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("interrupted"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            ClientTransaction stale = client.beginTransaction();

            restartBroker();
            awaitTrue("the client to reconnect", client::isConnected);

            assertThrows(SessionLostException.class, () -> stale.put(ORDERS, "doomed"));
            assertThrows(SessionLostException.class, stale::rollback);
        }
    }

    @Test
    @DisplayName("acknowledging a message from before a reconnection is refused")
    void staleMessageCannotBeAcknowledged() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("consumer"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "work");
            RelayMqMessage held = client.get(ORDERS).orElseThrow();

            restartBroker();
            awaitTrue("the client to reconnect", client::isConnected);

            SessionLostException failure = assertThrows(SessionLostException.class,
                    () -> client.acknowledge(held));
            assertTrue(failure.getMessage().contains("acknowledge nothing"), failure.getMessage());
            assertThrows(SessionLostException.class, () -> client.negativeAcknowledge(held));

            // The message really is back, and the next consumer gets it.
            RelayMqMessage returned = client.get(ORDERS).orElseThrow();
            assertEquals(held.id(), returned.id());
        }
    }

    @Test
    @DisplayName("a message received after reconnecting can be acknowledged normally")
    void freshMessagesWorkAfterReconnection() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("consumer"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "work");

            restartBroker();
            awaitTrue("the client to reconnect", client::isConnected);

            RelayMqMessage fresh = client.get(ORDERS).orElseThrow();
            client.acknowledge(fresh);

            assertEquals(0, client.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("with reconnection disabled, a lost connection is final")
    void withoutReconnectionTheConnectionIsFinal() throws Exception {
        ClientConfig noRetry = clientConfig("brittle")
                .withReconnectPolicy(ReconnectPolicy.none());

        try (RelayMqClient client = RelayMqClient.connect(noRetry)) {
            client.ping();

            shutDownBroker();
            awaitTrue("the client to notice", () -> !client.isConnected());

            assertThrows(ConnectionException.class, client::ping);

            restartBroker();
            Thread.sleep(300);
            assertFalse(client.isConnected(), "a policy of none must mean none");
            assertThrows(ConnectionException.class, client::ping);
        }
    }

    @Test
    @DisplayName("a request in flight when the connection drops fails promptly instead of hanging")
    void outstandingRequestsFailFast() throws Exception {
        ClientConfig noRetry = clientConfig("abandoned")
                .withReconnectPolicy(ReconnectPolicy.none())
                .withRequestTimeout(Duration.ofSeconds(30));

        try (RelayMqClient client = RelayMqClient.connect(noRetry)) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            shutDownBroker();

            long start = System.nanoTime();
            assertThrows(ConnectionException.class, () -> client.put(ORDERS, "into-the-void"));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

            assertTrue(elapsedMillis < 10_000,
                    "a dropped connection must fail the request rather than wait out the 30s "
                            + "request timeout; took " + elapsedMillis + "ms");
            assertEquals(0, client.outstandingRequests(), "nothing may be left waiting");
        }
    }

    @Test
    @DisplayName("messages acknowledged before a crash stay acknowledged across the reconnection")
    void acknowledgedWorkStaysDone() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("durable"))) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.put(ORDERS, "done");
            client.put(ORDERS, "not-done");
            client.acknowledge(client.get(ORDERS).orElseThrow());

            restartBroker();
            awaitTrue("the client to reconnect", client::isConnected);

            assertEquals("not-done", client.get(ORDERS).orElseThrow().bodyAsString(),
                    "the acknowledged message must stay gone and the other must return");
            assertEquals(0, client.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("the session epoch advances once per reconnection, so callers can detect one")
    void sessionEpochTracksReconnections() throws Exception {
        try (RelayMqClient client = RelayMqClient.connect(quickReconnectConfig("counter"))) {
            assertEquals(1, client.sessionEpoch());

            for (int expected = 2; expected <= 4; expected++) {
                restartBroker();
                int target = expected;
                awaitTrue("session " + target, () -> client.isConnected() && client.sessionEpoch() == target);
                assertEquals(expected, client.sessionEpoch());
            }
        }
    }
}
