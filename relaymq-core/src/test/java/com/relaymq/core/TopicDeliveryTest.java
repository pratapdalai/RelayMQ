package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.topic.TopicException;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Publishing to a topic: who gets a copy, what each copy is, and what survives a restart.
 *
 * <p>The design being tested is that a subscription is a queue and a publication is a fan-out of
 * copies into those queues. Most of what follows is therefore about the seams: that the copies are
 * independent of one another, that one record on the disk reconstitutes all of them, and that a
 * subscriber's selector keeps messages out of its queue rather than skipping them once they are in.
 */
class TopicDeliveryTest {

    private static final String ORDERS = "orders/eu/new";

    @TempDir
    Path tempDir;

    private MutableClock clock;
    private QueueManager manager;

    @BeforeEach
    void setUp() throws IOException {
        clock = MutableClock.startingAt(1_700_000_000_000L);
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (manager != null) {
            manager.close();
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Subscribes durably with no selector. */
    private void subscribe(String name, String filter) throws IOException {
        manager.createSubscription(
                new Subscription(name, TopicFilter.parse(filter), "", true));
    }

    private void subscribe(String name, String filter, String selector) throws IOException {
        manager.createSubscription(
                new Subscription(name, TopicFilter.parse(filter), selector, true));
    }

    private void subscribeNonDurable(String name, String filter) throws IOException {
        manager.createSubscription(
                new Subscription(name, TopicFilter.parse(filter), "", false));
    }

    private int depth(String subscription) {
        return manager.queueStats(Subscription.queueNameOf(subscription))
                .map(QueueManager.QueueStats::depth)
                .orElse(0);
    }

    /** Takes one message from a subscription, as its subscriber would. */
    private Optional<Message> take(String subscription) throws IOException {
        return manager.get(Subscription.queueNameOf(subscription));
    }

    private String bodyOf(String subscription) throws IOException {
        return new String(take(subscription).orElseThrow().body(), StandardCharsets.UTF_8);
    }

    // -- fan-out ---------------------------------------------------------------------------

    @Test
    @DisplayName("every matching subscription gets its own copy")
    void fanOut() throws IOException {
        subscribe("billing", "orders/eu/new");
        subscribe("audit", "orders/#");
        subscribe("shipping", "orders/+/new");

        QueueManager.PublishResult result = manager.publish(ORDERS, bytes("order-1"));

        assertEquals(3, result.delivered());
        assertEquals(ORDERS, result.topic());
        assertEquals(1, depth("billing"));
        assertEquals(1, depth("audit"));
        assertEquals(1, depth("shipping"));
        assertEquals("order-1", bodyOf("billing"));
        assertEquals("order-1", bodyOf("audit"));
        assertEquals("order-1", bodyOf("shipping"));
    }

    @Test
    @DisplayName("a subscription whose filter does not cover the topic gets nothing")
    void noMatchNoCopy() throws IOException {
        subscribe("eu", "orders/eu/#");
        subscribe("us", "orders/us/#");

        assertEquals(1, manager.publish(ORDERS, bytes("order-1")).delivered());
        assertEquals(1, depth("eu"));
        assertEquals(0, depth("us"));
    }

    @Test
    @DisplayName("a publication nobody wants is discarded, and counted as discarded")
    void discardedWithNoSubscribers() throws IOException {
        // The rule that surprises people: a topic holds nothing, so there is nobody for a
        // publication to be kept for. Counted rather than merely allowed, because "my messages
        // vanished" is the first thing a new publisher reports.
        QueueManager.PublishResult result = manager.publish(ORDERS, bytes("order-1"));

        assertTrue(result.discarded());
        assertEquals(0, result.delivered());
        assertEquals(1, manager.publications());
        assertEquals(1, manager.publicationsDiscarded());
        assertEquals(0, manager.publicationCopies());
    }

    @Test
    @DisplayName("each copy is its own message with its own id")
    void copiesAreIndependentMessages() throws IOException {
        subscribe("one", "orders/#");
        subscribe("two", "orders/#");

        QueueManager.PublishResult result = manager.publish(ORDERS, bytes("order-1"));

        List<Long> ids = result.messageIds();
        assertEquals(2, ids.size());
        assertNotEquals(ids.get(0), ids.get(1), "two copies are two messages");
        assertEquals(ids.get(0), take("one").orElseThrow().id());
        assertEquals(ids.get(1), take("two").orElseThrow().id());
    }

    @Test
    @DisplayName("one subscriber acknowledging leaves the others' copies alone")
    void acknowledgementIsPerSubscription() throws IOException {
        subscribe("one", "orders/#");
        subscribe("two", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));

        Message taken = take("one").orElseThrow();
        assertTrue(manager.acknowledge(Subscription.queueNameOf("one"), taken.id()));

        assertEquals(0, depth("one"));
        assertEquals(1, depth("two"), "the other subscriber has not read its copy yet");
        assertEquals("order-1", bodyOf("two"));
    }

    @Test
    @DisplayName("a copy carries the topic it was published to and the subscription it came through")
    void copiesSayWhereTheyCameFrom() throws IOException {
        // A wildcard subscriber cannot tell the topic from its own queue's name, so the copy has to
        // say. This is what JMSDestination is built from on the way out.
        subscribe("audit", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));

        Message copy = take("audit").orElseThrow();
        assertEquals(PropertyValue.of(ORDERS), copy.properties().get(Subscription.TOPIC_PROPERTY));
        assertEquals(PropertyValue.of("audit"),
                copy.properties().get(Subscription.SUBSCRIPTION_PROPERTY));
    }

    @Test
    @DisplayName("the publisher's own properties ride along on every copy")
    void propertiesAreCarried() throws IOException {
        subscribe("audit", "orders/#");
        manager.publish(ORDERS, bytes("order-1"), QueueManager.PutOptions.defaults()
                .withProperties(Map.of("region", PropertyValue.of("EU"),
                        "lines", PropertyValue.of(3))));

        Message copy = take("audit").orElseThrow();
        assertEquals(PropertyValue.of("EU"), copy.properties().get("region"));
        assertEquals(PropertyValue.of(3), copy.properties().get("lines"),
                "the type survives the fan-out as it survives a put");
    }

    // -- selectors -------------------------------------------------------------------------

    @Test
    @DisplayName("a subscription's selector keeps a message out of its queue rather than skipping it")
    void selectorFiltersAtFanOut() throws IOException {
        subscribe("big", "orders/#", "lines > 10");
        subscribe("all", "orders/#");

        manager.publish(ORDERS, bytes("small"), QueueManager.PutOptions.defaults()
                .withProperties(Map.of("lines", PropertyValue.of(3))));
        manager.publish(ORDERS, bytes("large"), QueueManager.PutOptions.defaults()
                .withProperties(Map.of("lines", PropertyValue.of(30))));

        // The point of filtering here rather than at get: the subscriber that wants one message in
        // two has one message on its queue, not two with one of them permanently unwanted. A
        // durable subscriber offline for a week is the case this protects.
        assertEquals(1, depth("big"));
        assertEquals(2, depth("all"));
        assertEquals("large", bodyOf("big"));
    }

    @Test
    @DisplayName("an unmatched copy is never made, so the scan counter never moves")
    void noScanForTopics() throws IOException {
        subscribe("big", "orders/#", "lines > 10");
        manager.publish(ORDERS, bytes("small"), QueueManager.PutOptions.defaults()
                .withProperties(Map.of("lines", PropertyValue.of(3))));

        assertEquals(0, depth("big"));
        take("big");
        assertEquals(0, manager.selectorScans(),
                "a subscription's selector is spent at fan-out, so delivery scans nothing");
    }

    @Test
    @DisplayName("a selector naming a property the publication has not got selects nothing")
    void absentPropertyIsUnknown() throws IOException {
        subscribe("picky", "orders/#", "region = 'EU'");
        manager.publish(ORDERS, bytes("no-region"));

        assertEquals(0, depth("picky"),
                "unknown is not true, and only true delivers -- the same rule as on a queue");
    }

    @Test
    @DisplayName("a selector on the message id selects nothing, because there is not one yet")
    void messageIdIsAbsentAtFanOut() throws IOException {
        // A publication becomes several messages with several ids, so there is no one id to compare
        // against. Absent rather than invented: see MessageFields.
        subscribe("byId", "orders/#", "JMSMessageID IS NULL");
        subscribe("byRealId", "orders/#", "JMSMessageID = 'ID:1'");
        manager.publish(ORDERS, bytes("order-1"));

        assertEquals(1, depth("byId"));
        assertEquals(0, depth("byRealId"));
    }

    @Test
    @DisplayName("a selector on a header field the broker does keep works at fan-out")
    void headerFieldsAreSelectable() throws IOException {
        subscribe("urgent", "orders/#", "JMSPriority > 5");
        manager.publish(ORDERS, bytes("normal"));
        manager.publish(ORDERS, bytes("urgent"),
                QueueManager.PutOptions.defaults().withPriority((byte) 9));

        assertEquals(1, depth("urgent"));
        assertEquals("urgent", bodyOf("urgent"));
    }

    @Test
    @DisplayName("a selector that cannot be parsed is refused when the subscription is made")
    void malformedSelectorRefusedAtSubscribe() {
        com.relaymq.api.selector.SelectorException e = assertThrows(
                com.relaymq.api.selector.SelectorException.class,
                () -> subscribe("bad", "orders/#", "region ="));
        assertTrue(e.getMessage().contains("character"), e.getMessage());
        assertTrue(manager.subscriptions().isEmpty(),
                "a subscription whose selector was refused was not created");
    }

    // -- durability ------------------------------------------------------------------------

    @Test
    @DisplayName("a durable subscription and its messages survive a restart")
    void durableSubscriptionSurvives() throws IOException {
        subscribe("billing", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));
        manager.publish(ORDERS, bytes("order-2"));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);

        assertEquals(1, manager.subscriptions().size());
        Subscription back = manager.subscriptions().get(0);
        assertEquals("billing", back.name());
        assertEquals("orders/#", back.filter().text());
        assertTrue(back.durable());
        assertEquals(2, depth("billing"));
        assertEquals("order-1", bodyOf("billing"));
    }

    @Test
    @DisplayName("a durable subscription accumulates while nobody is listening")
    void durableSubscriptionAccumulatesOffline() throws IOException {
        // The whole point of a durable subscription: there is no consumer here at all, and the
        // broker has been round the restart twice.
        subscribe("friday", "orders/#");
        manager.publish(ORDERS, bytes("one"));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.publish(ORDERS, bytes("two"));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        assertEquals(2, depth("friday"));
        assertEquals("one", bodyOf("friday"));
        assertEquals("two", bodyOf("friday"));
    }

    @Test
    @DisplayName("a restart gives every copy back its body from the one record that holds it")
    void bodiesComeBackFromOneRecord() throws IOException {
        subscribe("one", "orders/#");
        subscribe("two", "orders/#");
        subscribe("three", "orders/#");
        manager.publish(ORDERS, bytes("the-one-body"));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);

        // Three messages, three ids, one record on the disk carrying the body. Each copy reads it
        // back from there, which is the half of the single-record design that saves the bytes.
        assertEquals("the-one-body", bodyOf("one"));
        assertEquals("the-one-body", bodyOf("two"));
        assertEquals("the-one-body", bodyOf("three"));
    }

    @Test
    @DisplayName("a non-durable subscription is gone after a restart, and so are its messages")
    void nonDurableSubscriptionDoesNotSurvive() throws IOException {
        subscribeNonDurable("session", "orders/#");
        subscribe("billing", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));
        assertEquals(1, depth("session"));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);

        assertEquals(List.of("billing"),
                manager.subscriptions().stream().map(Subscription::name).toList());
        assertEquals(0, depth("session"), "its queue held nothing on disk, by design");
        assertEquals(1, depth("billing"));
    }

    @Test
    @DisplayName("a publication reaching only non-durable subscriptions writes no record at all")
    void nonDurableOnlyPublicationIsNotLogged() throws IOException {
        subscribeNonDurable("session", "orders/#");
        QueueManager.LogStats before = manager.logStats();
        manager.publish(ORDERS, bytes("order-1"));
        QueueManager.LogStats after = manager.logStats();

        assertEquals(1, depth("session"));
        assertEquals(before.bytes(), after.bytes(),
                "there is nothing to recover, so there is nothing to write");
    }

    @Test
    @DisplayName("a mixed fan-out logs the durable copies and only those")
    void mixedFanOut() throws IOException {
        subscribeNonDurable("session", "orders/#");
        subscribe("billing", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));

        assertEquals(1, depth("session"));
        assertEquals(1, depth("billing"));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        assertEquals(1, depth("billing"));
        assertEquals(0, depth("session"));
    }

    // -- unsubscribing ----------------------------------------------------------------------

    @Test
    @DisplayName("unsubscribing removes the subscription and everything waiting on it")
    void unsubscribe() throws IOException {
        subscribe("billing", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));
        assertEquals(1, depth("billing"));

        assertTrue(manager.deleteSubscription("billing"));

        assertTrue(manager.subscriptions().isEmpty());
        assertEquals(0, depth("billing"));
        assertFalse(manager.queueNames().contains(Subscription.queueNameOf("billing")),
                "the queue goes with the subscription, or its messages are unreachable");
        assertTrue(manager.publish(ORDERS, bytes("order-2")).discarded());
    }

    @Test
    @DisplayName("unsubscribing survives a restart")
    void unsubscribeIsDurable() throws IOException {
        subscribe("billing", "orders/#");
        manager.publish(ORDERS, bytes("order-1"));
        manager.deleteSubscription("billing");
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);

        assertTrue(manager.subscriptions().isEmpty(),
                "a subscription deleted and then replayed back would accumulate for ever");
        assertEquals(0, depth("billing"));
    }

    @Test
    @DisplayName("unsubscribing something that is not there says so rather than failing")
    void unsubscribeUnknown() throws IOException {
        assertFalse(manager.deleteSubscription("nobody"));
    }

    @Test
    @DisplayName("a durable subscription can be made again after being removed")
    void resubscribeAfterUnsubscribe() throws IOException {
        subscribe("billing", "orders/#");
        manager.publish(ORDERS, bytes("one"));
        manager.deleteSubscription("billing");
        subscribe("billing", "orders/#");

        assertEquals(0, depth("billing"), "a new subscription starts empty, not where the old left off");
        manager.publish(ORDERS, bytes("two"));
        assertEquals("two", bodyOf("billing"));
    }

    // -- refusals and reserved names ----------------------------------------------------------

    @Test
    @DisplayName("publishing to a wildcard is refused")
    void noWildcardPublication() throws IOException {
        subscribe("audit", "orders/#");
        assertThrows(TopicException.class, () -> manager.publish("orders/#", bytes("x")));
        assertThrows(TopicException.class, () -> manager.publish("orders/+/new", bytes("x")));
        assertEquals(0, depth("audit"), "nothing was published, so nothing was delivered");
    }

    @Test
    @DisplayName("two subscriptions cannot share a name")
    void duplicateSubscription() throws IOException {
        subscribe("billing", "orders/#");
        assertThrows(IllegalStateException.class, () -> subscribe("billing", "shipments/#"));
        assertEquals("orders/#", manager.subscription("billing").orElseThrow().filter().text());
    }

    @Test
    @DisplayName("a queue cannot be created under the prefix subscriptions use")
    void reservedQueuePrefix() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> manager.defineQueue(QueueConfig.persistent(
                        Subscription.queueNameOf("billing"))));
        assertTrue(e.getMessage().contains("reserved"), e.getMessage());
    }

    @Test
    @DisplayName("a subscription cannot be named so as to look like a backing queue")
    void reservedSubscriptionName() {
        assertThrows(IllegalArgumentException.class,
                () -> subscribe(Subscription.QUEUE_PREFIX + "x", "orders/#"));
        assertThrows(IllegalArgumentException.class, () -> subscribe("  ", "orders/#"));
    }

    @Test
    @DisplayName("a publication cannot carry a delivery key, and says why")
    void noDeliveryKeyOnAPublication() throws IOException {
        subscribe("audit", "orders/#");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> manager.publish(ORDERS, bytes("x"), QueueManager.PutOptions.defaults()
                        .forDelivery(com.relaymq.core.wal.DeliveryKey.of("sender", "link", bytes("t1")))));
        assertTrue(e.getMessage().contains("one message per subscription"), e.getMessage());
    }

    // -- ordering and expiry -------------------------------------------------------------------

    @Test
    @DisplayName("a subscription keeps publications in the order they were published")
    void orderWithinASubscription() throws IOException {
        subscribe("audit", "orders/#");
        manager.publish(ORDERS, bytes("one"));
        manager.publish(ORDERS, bytes("two"));
        manager.publish(ORDERS, bytes("three"));

        assertEquals("one", bodyOf("audit"));
        assertEquals("two", bodyOf("audit"));
        assertEquals("three", bodyOf("audit"));
    }

    @Test
    @DisplayName("priority reorders a subscription's queue as it reorders any other")
    void priorityWithinASubscription() throws IOException {
        subscribe("audit", "orders/#");
        manager.publish(ORDERS, bytes("normal"));
        manager.publish(ORDERS, bytes("urgent"),
                QueueManager.PutOptions.defaults().withPriority((byte) 9));

        assertEquals("urgent", bodyOf("audit"), "a subscription's queue is a queue");
    }

    @Test
    @DisplayName("a publication's time to live expires every copy of it")
    void expiryAppliesToEveryCopy() throws IOException {
        subscribe("one", "orders/#");
        subscribe("two", "orders/#");
        manager.publish(ORDERS, bytes("brief"), QueueManager.PutOptions.defaults()
                .withTimeToLive(java.time.Duration.ofSeconds(5)));

        clock.advance(java.time.Duration.ofSeconds(6));

        assertTrue(take("one").isEmpty());
        assertTrue(take("two").isEmpty(), "the expiry travels with the message, not the queue");
    }

    // -- counters ---------------------------------------------------------------------------

    @Test
    @DisplayName("the publication counters say how far a publication went")
    void counters() throws IOException {
        subscribe("one", "orders/#");
        subscribe("two", "orders/#");
        manager.publish(ORDERS, bytes("delivered"));
        manager.publish("shipments/eu", bytes("nobody-wants-this"));

        assertEquals(2, manager.publications());
        assertEquals(2, manager.publicationCopies(), "one publication, two copies");
        assertEquals(1, manager.publicationsDiscarded());
    }
}
