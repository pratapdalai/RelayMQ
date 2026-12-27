package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.selector.Selector;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.MessageFields;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Delivering under a selector: which message is taken, and what happens to the others. */
class SelectorDeliveryTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private MutableClock clock;
    private QueueManager manager;

    @BeforeEach
    void setUp() throws IOException {
        clock = MutableClock.startingAt(1_700_000_000_000L);
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
    }

    @AfterEach
    void tearDown() throws IOException {
        manager.close();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Puts a message carrying one property. */
    private long put(String body, String name, PropertyValue value) throws IOException {
        return manager.put(ORDERS, bytes(body),
                QueueManager.PutOptions.defaults().withProperties(Map.of(name, value)));
    }

    private Optional<Message> get(String selector) throws IOException {
        return manager.get(ORDERS, Selector.parse(selector));
    }

    private static String bodyOf(Message message) {
        return new String(message.body(), StandardCharsets.UTF_8);
    }

    private int depth() {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a selector takes the matching message and leaves the rest")
    void takesTheMatch() throws IOException {
        put("eu", "region", PropertyValue.of("EU"));
        put("us", "region", PropertyValue.of("US"));

        assertEquals("us", bodyOf(get("region = 'US'").orElseThrow()));
        assertEquals(1, depth(),
                "the message that did not match should still be ready for somebody else");
    }

    @Test
    @DisplayName("nothing matching means nothing delivered, even on a queue that is not empty")
    void noMatchDeliversNothing() throws IOException {
        put("eu", "region", PropertyValue.of("EU"));

        assertTrue(get("region = 'US'").isEmpty());
        assertEquals(1, depth(),
                "and the message is still there, waiting for a consumer that wants it");
    }

    @Test
    @DisplayName("a message a selector passed over is untouched: not leased, not counted")
    void skippedMessagesAreUntouched() throws IOException {
        put("eu", "region", PropertyValue.of("EU"));
        put("us", "region", PropertyValue.of("US"));

        get("region = 'US'").orElseThrow();

        QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
        assertEquals(1, stats.inFlight(), "only the delivered message should be in flight");
        assertEquals(1, stats.depth());

        // The passed-over message must be deliverable to the next consumer as a first attempt, with
        // no delivery counted against it. A selector is not a claim.
        Message eu = manager.get(ORDERS).orElseThrow();
        assertEquals("eu", bodyOf(eu));
        assertEquals(0, eu.redeliveryCount());
        assertEquals(0, eu.abandonedCount());
        assertFalse(eu.isRedelivered());
    }

    @Test
    @DisplayName("among matching messages, priority and arrival order hold exactly as always")
    void orderingHoldsAmongMatches() throws IOException {
        // Interleaved so that neither arrival order nor priority alone would produce the answer.
        manager.put(ORDERS, bytes("low-first"), QueueManager.PutOptions.defaults()
                .withPriority((byte) 1).withProperties(Map.of("take", PropertyValue.of(true))));
        manager.put(ORDERS, bytes("high-skip"), QueueManager.PutOptions.defaults()
                .withPriority((byte) 9).withProperties(Map.of("take", PropertyValue.of(false))));
        manager.put(ORDERS, bytes("high-second"), QueueManager.PutOptions.defaults()
                .withPriority((byte) 9).withProperties(Map.of("take", PropertyValue.of(true))));
        manager.put(ORDERS, bytes("low-third"), QueueManager.PutOptions.defaults()
                .withPriority((byte) 1).withProperties(Map.of("take", PropertyValue.of(true))));

        List<String> order = new ArrayList<>();
        for (Optional<Message> next = get("take = TRUE"); next.isPresent(); next = get("take = TRUE")) {
            order.add(bodyOf(next.get()));
        }

        // Highest priority first, then oldest first -- the queue's own order, with the non-matching
        // message simply absent rather than displacing anything.
        assertEquals(List.of("high-second", "low-first", "low-third"), order);
    }

    @Test
    @DisplayName("two consumers with different selectors read the same queue without interfering")
    void twoSelectorsShareAQueue() throws IOException {
        put("eu-1", "region", PropertyValue.of("EU"));
        put("us-1", "region", PropertyValue.of("US"));
        put("eu-2", "region", PropertyValue.of("EU"));

        assertEquals("eu-1", bodyOf(get("region = 'EU'").orElseThrow()));
        assertEquals("us-1", bodyOf(get("region = 'US'").orElseThrow()));
        assertEquals("eu-2", bodyOf(get("region = 'EU'").orElseThrow()));
        assertTrue(get("region = 'US'").isEmpty());
    }

    @Test
    @DisplayName("no selector takes the next message whatever its properties")
    void noSelectorTakesAnything() throws IOException {
        put("first", "region", PropertyValue.of("EU"));

        assertEquals("first", bodyOf(manager.get(ORDERS).orElseThrow()));
    }

    @Test
    @DisplayName("a selector mentioning a property the message has not got does not match it")
    void absentPropertyDoesNotMatch() throws IOException {
        manager.put(ORDERS, bytes("bare"));

        assertTrue(get("region = 'EU'").isEmpty());
        assertTrue(get("region IS NULL").isPresent(), "but IS NULL reaches it");
    }

    @Test
    @DisplayName("an expired message is swept before the selector ever sees it")
    void expiryDoesNotWaitForASelector() throws IOException {
        manager.put(ORDERS, bytes("doomed"), QueueManager.PutOptions.defaults()
                .withTimeToLive(Duration.ofMillis(100))
                .withProperties(Map.of("region", PropertyValue.of("EU"))));

        clock.advance(Duration.ofMillis(200));

        // The point: a message no selector matches must still expire on time. Expiry does not consult
        // selectors, so a queue cannot fill with messages nobody wants and nothing removes.
        assertTrue(get("region = 'US'").isEmpty());
        assertEquals(0, depth(),
                "the expired message should be gone, not merely unmatched");
    }

    @Test
    @DisplayName("a selector sees the broker's own header fields, not just properties")
    void headerFieldsAreSelectable() throws IOException {
        manager.put(ORDERS, bytes("urgent"), QueueManager.PutOptions.defaults()
                .withPriority((byte) 9));
        manager.put(ORDERS, bytes("ordinary"), QueueManager.PutOptions.defaults()
                .withPriority((byte) 1));

        assertEquals("ordinary", bodyOf(get("JMSPriority < 5").orElseThrow()));
        assertEquals("urgent", bodyOf(get("JMSPriority = 9").orElseThrow()));
    }

    @Test
    @DisplayName("delivery mode answers from the broker's own flag, for any producer")
    void deliveryModeComesFromTheBroker() throws IOException {
        manager.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
        manager.put(ORDERS, bytes("logged"));
        manager.put("SCRATCH", bytes("not-logged"));

        assertTrue(manager.get(ORDERS, Selector.parse("JMSDeliveryMode = 'PERSISTENT'")).isPresent());
        assertTrue(manager.get("SCRATCH", Selector.parse("JMSDeliveryMode = 'NON_PERSISTENT'"))
                .isPresent());
    }

    @Test
    @DisplayName("the scan counter says how much work a selector cost")
    void scansAreCounted() throws IOException {
        put("a", "region", PropertyValue.of("EU"));
        put("b", "region", PropertyValue.of("EU"));
        put("c", "region", PropertyValue.of("US"));

        long before = manager.selectorScans();
        assertEquals("c", bodyOf(get("region = 'US'").orElseThrow()));

        // Three looked at to find the third. This is the figure that tells an operator a selector is
        // walking the queue rather than taking from the head of it.
        assertEquals(3, manager.selectorScans() - before);
    }

    @Test
    @DisplayName("a get with no selector does not pay for a scan")
    void noSelectorDoesNotScan() throws IOException {
        put("a", "region", PropertyValue.of("EU"));
        put("b", "region", PropertyValue.of("EU"));

        long before = manager.selectorScans();
        manager.get(ORDERS).orElseThrow();

        assertEquals(1, manager.selectorScans() - before,
                "the first message, taken without evaluating anything");
    }

    @Test
    @DisplayName("a fruitless get on a deep queue walks all of it, and says so")
    void fruitlessGetScansEverything() throws IOException {
        for (int i = 0; i < 20; i++) {
            put("m" + i, "region", PropertyValue.of("EU"));
        }

        long before = manager.selectorScans();
        assertTrue(get("region = 'US'").isEmpty());

        assertEquals(20, manager.selectorScans() - before,
                "the cost of asking for something a queue has not got is the whole queue");
    }

    @Test
    @DisplayName("a selector survives a restart, because the property types did")
    void selectorsWorkAfterRecovery() throws IOException {
        put("two-as-text", "n", PropertyValue.of("2"));
        put("two-as-number", "n", PropertyValue.of(2));
        manager.close();

        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);

        // The whole reason the type went into the log. Before a restart these two answer "n > 1"
        // differently; a broker that stored both as text would answer the same for both afterwards.
        assertEquals("two-as-number", bodyOf(get("n > 1").orElseThrow()));
        assertTrue(get("n > 1").isEmpty());
        assertEquals("two-as-text", bodyOf(get("n = '2'").orElseThrow()));
    }

    @Test
    @DisplayName("the resolver reads a message's fields and properties together")
    void messageFieldsResolves() {
        Message message = new Message(42L, ORDERS, (byte) 7, true,
                1_700_000_000_000L, 1_700_000_060_000L, 2, 0,
                Map.of("region", PropertyValue.of("EU")), bytes("x"));

        MessageFields fields = MessageFields.of(message);

        assertEquals(PropertyValue.of(7), fields.resolve(MessageFields.PRIORITY));
        assertEquals(PropertyValue.of(1_700_000_000_000L), fields.resolve(MessageFields.TIMESTAMP));
        assertEquals(PropertyValue.of(1_700_000_060_000L), fields.resolve(MessageFields.EXPIRATION));
        assertEquals(PropertyValue.of("PERSISTENT"), fields.resolve(MessageFields.DELIVERY_MODE));
        assertEquals(PropertyValue.of(true), fields.resolve(MessageFields.REDELIVERED));
        assertEquals(PropertyValue.of("ID:42"), fields.resolve(MessageFields.MESSAGE_ID));
        assertEquals(PropertyValue.of("EU"), fields.resolve("region"));
        assertEquals(null, fields.resolve("absent"));
    }
}
