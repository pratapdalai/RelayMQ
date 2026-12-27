package com.relaymq.server;

import com.relaymq.api.PropertyValue;
import com.relaymq.core.QueueManager;
import com.relaymq.core.topic.Subscription;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Topics over a real socket: publishing, subscribing, and what each client is told. */
@Timeout(30)
class TopicIntegrationTest {

    private static final String ORDERS = "orders/eu/new";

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

    private static String bodyOf(Response response) {
        return new String(assertInstanceOf(Response.Delivered.class, response).body(),
                StandardCharsets.UTF_8);
    }

    private String subscribe(TestClient client, String name, String filter, boolean durable)
            throws IOException {
        Response response = client.send(new Command.Subscribe(name, filter, durable));
        return assertInstanceOf(Response.Subscribed.class, response).queue();
    }

    private int publishWithLines(TestClient client, String body, int lines) throws IOException {
        Response response = client.send(new Command.Publish(ORDERS, (byte) 4, 0L, 0L,
                Map.of("lines", PropertyValue.of(lines)), bytes(body)));
        return assertInstanceOf(Response.Published.class, response).delivered();
    }

    private int publish(TestClient client, String topic, String body) throws IOException {
        Response response = client.send(new Command.Publish(topic, (byte) 4, 0L, 0L,
                Map.of(), bytes(body)));
        return assertInstanceOf(Response.Published.class, response).delivered();
    }

    @Test
    @DisplayName("a subscriber is told the queue to get from, and gets from it")
    void subscribeThenGet() throws Exception {
        try (TestClient subscriber = client("sub"); TestClient publisher = client("pub")) {
            String queue = subscribe(subscriber, "billing", "orders/#", true);

            // The whole of the client-side design: there is no second delivery path for topics.
            assertEquals(Subscription.queueNameOf("billing"), queue);
            assertEquals(1, publish(publisher, ORDERS, "order-1"));
            assertEquals("order-1", bodyOf(subscriber.send(Command.Get.immediate(queue))));
        }
    }

    @Test
    @DisplayName("every subscriber gets its own copy and acknowledges it separately")
    void fanOutOverTheWire() throws Exception {
        try (TestClient one = client("one"); TestClient two = client("two");
             TestClient publisher = client("pub")) {
            String queueOne = subscribe(one, "one", "orders/#", true);
            String queueTwo = subscribe(two, "two", "orders/+/new", true);

            assertEquals(2, publish(publisher, ORDERS, "order-1"));

            Response first = one.send(Command.Get.immediate(queueOne));
            assertEquals("order-1", bodyOf(first));
            long id = assertInstanceOf(Response.Delivered.class, first).messageId();
            assertInstanceOf(Response.Ok.class, one.send(new Command.Ack(queueOne, id, 0L)));

            // Acknowledged by the first subscriber, still waiting for the second.
            assertEquals("order-1", bodyOf(two.send(Command.Get.immediate(queueTwo))));
        }
    }

    @Test
    @DisplayName("a publication nobody is subscribed to is answered with zero, not an error")
    void publishWithNoSubscribers() throws Exception {
        try (TestClient publisher = client("pub")) {
            assertEquals(0, publish(publisher, ORDERS, "nobody-wants-this"));
        }
    }

    @Test
    @DisplayName("a wildcard in a publication is refused with INVALID_TOPIC")
    void wildcardPublicationIsRefused() throws Exception {
        try (TestClient publisher = client("pub")) {
            Response response = publisher.send(new Command.Publish("orders/#", (byte) 4, 0L, 0L,
                    Map.of(), bytes("x")));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertEquals(ErrorCode.INVALID_TOPIC, error.errorCode());
            assertTrue(error.message().contains("wildcard"), error.message());
            // The connection is still usable: a refused publication is an answer, not a fault.
            assertEquals(0, publish(publisher, ORDERS, "and-this-still-works"));
        }
    }

    @Test
    @DisplayName("a malformed topic filter is refused when the subscription is made")
    void malformedFilterIsRefused() throws Exception {
        try (TestClient subscriber = client("sub")) {
            Response response = subscriber.send(
                    new Command.Subscribe("bad", "orders/#/new", false));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertEquals(ErrorCode.INVALID_TOPIC, error.errorCode());
            assertTrue(error.message().contains("last level"), error.message());
        }
    }

    @Test
    @DisplayName("a malformed selector on a subscription is refused with INVALID_SELECTOR")
    void malformedSelectorIsRefused() throws Exception {
        try (TestClient subscriber = client("sub")) {
            Response response = subscriber.send(
                    new Command.Subscribe("bad", "orders/#", "region =", false));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertEquals(ErrorCode.INVALID_SELECTOR, error.errorCode());
        }
    }

    @Test
    @DisplayName("subscribing again with the same request is accepted and idempotent")
    void resubscribeIsIdempotent() throws Exception {
        try (TestClient subscriber = client("sub"); TestClient publisher = client("pub")) {
            String first = subscribe(subscriber, "billing", "orders/#", true);
            String second = subscribe(subscriber, "billing", "orders/#", true);

            // A JMS durable subscriber re-subscribes on every connect. Refusing the second would
            // make every reconnection a two-step dance.
            assertEquals(first, second);
            assertEquals(1, publish(publisher, ORDERS, "order-1"),
                    "there is one subscription, not two");
        }
    }

    @Test
    @DisplayName("subscribing under a taken name but asking for something else is refused")
    void conflictingResubscribeIsRefused() throws Exception {
        try (TestClient subscriber = client("sub")) {
            subscribe(subscriber, "billing", "orders/#", true);
            Response response = subscriber.send(
                    new Command.Subscribe("billing", "shipments/#", true));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertEquals(ErrorCode.SUBSCRIPTION_ERROR, error.errorCode());
            assertTrue(error.message().contains("orders/#"),
                    "the refusal should say what is actually there: " + error.message());
        }
    }

    @Test
    @DisplayName("unsubscribing removes the subscription, and doing it twice says so")
    void unsubscribe() throws Exception {
        try (TestClient subscriber = client("sub"); TestClient publisher = client("pub")) {
            subscribe(subscriber, "billing", "orders/#", true);
            publish(publisher, ORDERS, "order-1");

            assertInstanceOf(Response.Ok.class,
                    subscriber.send(new Command.Unsubscribe("billing")));
            assertEquals(0, publish(publisher, ORDERS, "order-2"));

            Response.Error again = assertInstanceOf(Response.Error.class,
                    subscriber.send(new Command.Unsubscribe("billing")));
            assertEquals(ErrorCode.SUBSCRIPTION_ERROR, again.errorCode());
        }
    }

    @Test
    @DisplayName("a selector on a subscription filters before the message is stored")
    void selectorFiltersAtFanOut() throws Exception {
        try (TestClient subscriber = client("sub"); TestClient publisher = client("pub")) {
            Response subscribed = subscriber.send(
                    new Command.Subscribe("big", "orders/#", "lines > 10", true));
            String queue = assertInstanceOf(Response.Subscribed.class, subscribed).queue();

            assertEquals(0, publishWithLines(publisher, "small", 3),
                    "a publication the subscriber does not want reaches nobody");
            assertEquals(1, publishWithLines(publisher, "large", 30));

            assertEquals("large", bodyOf(subscriber.send(Command.Get.immediate(queue))));
            assertInstanceOf(Response.NoMessage.class,
                    subscriber.send(Command.Get.immediate(queue)),
                    "the one it did not want was never stored for it");
        }
    }

    @Test
    @DisplayName("a parked get on a subscription is woken by a publication")
    void aParkedSubscriberIsWoken() throws Exception {
        try (TestClient subscriber = client("sub"); TestClient publisher = client("pub")) {
            String queue = subscribe(subscriber, "billing", "orders/#", true);

            // Three seconds, not ten: TestClient's own socket timeout is ten, and a wait that long
            // races it -- the collision RelayMqClient.waitForMessage documents.
            CompletableFuture<Response> parked = CompletableFuture.supplyAsync(() -> {
                try {
                    return subscriber.send(new Command.Get(queue, 3_000L, ""));
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });

            assertEquals(1, publish(publisher, ORDERS, "order-1"));
            assertEquals("order-1", bodyOf(parked.join()),
                    "a subscription is a queue, so a long poll on one works like any other");
        }
    }

    @Test
    @DisplayName("a queue cannot be defined under the prefix subscriptions use")
    void reservedPrefixOverTheWire() throws Exception {
        try (TestClient admin = client("admin")) {
            Response response = admin.send(new Command.DefineQueue(
                    Subscription.queueNameOf("billing"), true, 5, 100, null, 30_000L));

            Response.Error error = assertInstanceOf(Response.Error.class, response);
            assertTrue(error.message().contains("reserved"), error.message());
        }
    }

    @Test
    @DisplayName("a publication carries the topic to every subscriber, wildcards and all")
    void deliveredMessageNamesItsTopic() throws Exception {
        try (TestClient subscriber = client("sub"); TestClient publisher = client("pub")) {
            String queue = subscribe(subscriber, "audit", "orders/#", true);
            publish(publisher, ORDERS, "order-1");

            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    subscriber.send(Command.Get.immediate(queue)));

            // A wildcard subscriber cannot tell the topic from the queue it read, so the copy says.
            assertEquals(PropertyValue.of(ORDERS),
                    delivered.properties().get(Subscription.TOPIC_PROPERTY));
        }
    }
}
