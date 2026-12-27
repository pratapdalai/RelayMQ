package com.relaymq.server;

import com.relaymq.api.PropertyValue;
import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Selectors over a real socket, including the one case only a parked consumer can show. */
@Timeout(30)
class SelectorIntegrationTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void setUp() throws Exception {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private TestClient client(String clientId) throws IOException {
        return TestClient.openAndConnect(server.bindAddress(), server.port(), clientId);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private void put(TestClient client, String body, String region) throws IOException {
        Response response = client.send(new Command.Put(ORDERS, (byte) 4, 0L, 0L,
                Map.of("region", PropertyValue.of(region)), bytes(body)));
        assertInstanceOf(Response.PutAccepted.class, response);
    }

    private static String bodyOf(Response response) {
        return new String(assertInstanceOf(Response.Delivered.class, response).body(),
                StandardCharsets.UTF_8);
    }

    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a selector sent over the wire picks the matching message")
    void selectorOverTheWire() throws Exception {
        try (TestClient client = client("selector")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            put(client, "eu", "EU");
            put(client, "us", "US");

            Response delivered = client.send(
                    new Command.Get(ORDERS, Command.Get.NO_WAIT, "region = 'US'"));

            assertEquals("us", bodyOf(delivered));
        }
    }

    @Test
    @DisplayName("a get whose selector matches nothing is answered NoMessage, not an error")
    void noMatchIsNoMessage() throws Exception {
        try (TestClient client = client("selector")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            put(client, "eu", "EU");

            Response response = client.send(
                    new Command.Get(ORDERS, Command.Get.NO_WAIT, "region = 'US'"));

            // Nothing for you is not a failure. The queue is not empty, but it has nothing this
            // consumer asked for, which is the same answer as an empty queue from its point of view.
            assertInstanceOf(Response.NoMessage.class, response);
        }
    }

    @Test
    @DisplayName("a malformed selector is refused with the code JMS turns into InvalidSelectorException")
    void malformedSelectorIsRefused() throws Exception {
        try (TestClient client = client("selector")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));

            Response response = client.send(
                    new Command.Get(ORDERS, Command.Get.NO_WAIT, "region = "));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertEquals(ErrorCode.INVALID_SELECTOR, error.errorCode());
            assertTrue(error.message().contains("character"),
                    "the refusal should say where the trouble is: " + error.message());
        }
    }

    @Test
    @DisplayName("a broken selector does not take the connection down")
    void aBrokenSelectorIsNotFatal() throws Exception {
        try (TestClient client = client("selector")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            put(client, "eu", "EU");

            client.send(new Command.Get(ORDERS, Command.Get.NO_WAIT, "nonsense &&"));

            // The session is still good: a client that sends a bad selector gets an answer, not a
            // dropped socket, and may carry on.
            assertEquals("eu", bodyOf(client.send(Command.Get.immediate(ORDERS))));
        }
    }

    @Test
    @DisplayName("a client that sends no selector still gets the next message")
    void noSelectorIsUnaffected() throws Exception {
        try (TestClient client = client("selector")) {
            client.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));
            put(client, "eu", "EU");

            assertEquals("eu", bodyOf(client.send(Command.Get.immediate(ORDERS))));
        }
    }

    @Test
    @DisplayName("a parked consumer is woken by a message its selector matches")
    void aParkedConsumerIsWokenByItsOwnMatch() throws Exception {
        try (TestClient consumer = client("consumer"); TestClient producer = client("producer")) {
            producer.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));

            CompletableFuture<Response> parked = CompletableFuture.supplyAsync(() -> {
                try {
                    return consumer.send(new Command.Get(ORDERS, 3_000L, "region = 'US'"));
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });

            // Something it does not want, then something it does. The first must not wake it.
            put(producer, "eu", "EU");
            put(producer, "us", "US");

            assertEquals("us", bodyOf(parked.get(20, TimeUnit.SECONDS)));
        }
    }

    @Test
    @DisplayName("a consumer waiting for something rare does not block the consumer behind it")
    void aPickySelectorDoesNotStarveTheQueueBehindIt() throws Exception {
        try (TestClient picky = client("picky");
             TestClient ordinary = client("ordinary");
             TestClient producer = client("producer")) {
            producer.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));

            // Parked for well under the test client's own ten-second read timeout: a get held for
            // exactly as long as the client will wait is abandoned at the instant the broker is
            // still legitimately holding it, which is a timeout in the test and not in the broker.
            //
            // The picky consumer parks first, so it is at the head of the queue of waiters, and it
            // wants something that never arrives. Before selectors, a waiter that could not be served
            // meant the queue was empty and draining stopped there -- which would hold the second
            // consumer behind a message it would happily have taken.
            CompletableFuture<Response> never = CompletableFuture.supplyAsync(() -> {
                try {
                    return picky.send(new Command.Get(ORDERS, 3_000L, "region = 'MARS'"));
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            Thread.sleep(200);

            CompletableFuture<Response> served = CompletableFuture.supplyAsync(() -> {
                try {
                    return ordinary.send(new Command.Get(ORDERS, 3_000L, "region = 'EU'"));
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            Thread.sleep(200);

            put(producer, "eu", "EU");

            assertEquals("eu", bodyOf(served.get(20, TimeUnit.SECONDS)),
                    "the second consumer should have been served past the first");
            assertInstanceOf(Response.NoMessage.class, never.get(20, TimeUnit.SECONDS),
                    "and the first should still have timed out with nothing");
        }
    }

    @Test
    @DisplayName("a parked consumer with no selector still ends a fruitless drain")
    void aPlainConsumerStillStopsTheRound() throws Exception {
        try (TestClient consumer = client("consumer"); TestClient producer = client("producer")) {
            producer.send(new Command.DefineQueue(ORDERS, true, 5, null, 30_000L));

            CompletableFuture<Response> parked = CompletableFuture.supplyAsync(() -> {
                try {
                    return consumer.send(new Command.Get(ORDERS, 3_000L, Command.Get.ANY));
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            Thread.sleep(200);

            put(producer, "anything", "EU");

            assertEquals("anything", bodyOf(parked.get(20, TimeUnit.SECONDS)));
        }
    }
}
