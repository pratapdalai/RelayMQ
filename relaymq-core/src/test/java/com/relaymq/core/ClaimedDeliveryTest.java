package com.relaymq.core;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deliveries a sender claimed, and what makes a resend different from a second message.
 *
 * <p>The test that carries the feature is {@link #aClaimSurvivesTheBrokerDying()}. Everything else
 * here can be had with a map; surviving a restart is the only version of this that answers the
 * question a producer is actually asking, because the failure that leaves it unsure whether its
 * message arrived is most often the one where the broker is what went away.
 *
 * <p>Every restart here goes through {@link QueueManager#stopAbruptly()}: nothing written, nothing
 * forced, the log left exactly as a {@code kill -9} would leave it.
 */
class ClaimedDeliveryTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open() throws IOException {
        QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock);
        if (manager.queueStats(ORDERS).isEmpty()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
        }
        return manager;
    }

    private static DeliveryKey key(String tag) {
        return DeliveryKey.of("sender-1", "link-a", tag.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static long claim(QueueManager manager, DeliveryKey key, String body)
            throws IOException {
        return manager.put(ORDERS, bytes(body),
                QueueManager.PutOptions.defaults().forDelivery(key));
    }

    private static int depth(QueueManager manager) {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    // -- the basic bargain -----------------------------------------------------------------

    @Test
    @DisplayName("a resend under the same tag is answered, not stored again")
    void aResendIsNotStoredTwice() throws IOException {
        try (QueueManager manager = open()) {
            long first = claim(manager, key("t1"), "order-1");
            long second = claim(manager, key("t1"), "order-1");

            assertEquals(first, second, "the resend must be answered with the id it already has");
            assertEquals(1, depth(manager), "and there must be exactly one message");
            assertEquals(1, manager.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a different tag is a different message, even with identical content")
    void aDifferentTagIsADifferentMessage() throws IOException {
        try (QueueManager manager = open()) {
            // Deduplication is on what the sender said, not on what the message contains. Two
            // identical orders are two orders; it is not the broker's place to decide otherwise.
            assertNotEquals(claim(manager, key("t1"), "same"), claim(manager, key("t2"), "same"));
            assertEquals(2, depth(manager));
        }
    }

    @Test
    @DisplayName("an unclaimed put is never deduplicated")
    void unclaimedPutsAreUntouched() throws IOException {
        try (QueueManager manager = open()) {
            manager.put(ORDERS, bytes("one"));
            manager.put(ORDERS, bytes("one"));
            assertEquals(2, depth(manager));
            assertEquals(0, manager.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("settling releases the tag, so the sender may use it again")
    void settlingReleasesTheTag() throws IOException {
        try (QueueManager manager = open()) {
            long first = claim(manager, key("t1"), "order-1");
            assertTrue(manager.settleDelivery(key("t1")));
            assertEquals(0, manager.unsettledDeliveryCount());

            long second = claim(manager, key("t1"), "order-2");
            // A tag is only unique among unsettled deliveries. Holding it forever would mean
            // silently dropping the next genuine message that happened to reuse it.
            assertNotEquals(first, second, "after settling, the same tag is a new delivery");
            assertEquals(2, depth(manager));
        }
    }

    @Test
    @DisplayName("settling something the broker is not holding is not an error")
    void settlingTwiceIsHarmless() throws IOException {
        try (QueueManager manager = open()) {
            claim(manager, key("t1"), "order-1");
            assertTrue(manager.settleDelivery(key("t1")));
            assertFalse(manager.settleDelivery(key("t1")),
                    "a sender settling twice, or after a restart, is normal and must not throw");
            assertFalse(manager.settleDelivery(key("never-seen")));
        }
    }

    @Test
    @DisplayName("the claim outlives the message it was made for")
    void theClaimOutlivesTheMessage() throws IOException {
        try (QueueManager manager = open()) {
            long id = claim(manager, key("t1"), "order-1");
            Message taken = manager.get(ORDERS).orElseThrow();
            assertTrue(manager.acknowledge(ORDERS, taken.id()));
            assertEquals(0, depth(manager));

            // The message has been consumed, but the sender still has not settled, so a resend is
            // still a resend. Answering it as new would put a duplicate on a queue whose consumer
            // has already dealt with the original.
            assertEquals(id, claim(manager, key("t1"), "order-1"));
            assertEquals(0, depth(manager), "and nothing is put back");
        }
    }

    // -- the part that needs the log -------------------------------------------------------

    @Test
    @DisplayName("a claim survives the broker dying")
    void aClaimSurvivesTheBrokerDying() throws IOException {
        long id;
        QueueManager first = open();
        try {
            id = claim(first, key("t1"), "order-1");
        } finally {
            first.stopAbruptly();
        }

        try (QueueManager second = open()) {
            assertEquals(1, second.unsettledDeliveryCount(),
                    "the claim has to be rebuilt by replay, or the answer below is a guess");
            assertEquals(id, claim(second, key("t1"), "order-1"),
                    "a producer resending after the broker restarted must not create a duplicate");
            assertEquals(1, depth(second));
            assertEquals(id, second.recordedDelivery(key("t1"), ORDERS).orElseThrow());
        }
    }

    @Test
    @DisplayName("a settlement survives the broker dying, so the tag stays reusable")
    void aSettlementSurvivesTheBrokerDying() throws IOException {
        QueueManager first = open();
        long id;
        try {
            id = claim(first, key("t1"), "order-1");
            first.settleDelivery(key("t1"));
        } finally {
            first.stopAbruptly();
        }

        try (QueueManager second = open()) {
            assertEquals(0, second.unsettledDeliveryCount(),
                    "a settlement that did not survive would make the broker drop the next "
                            + "genuine message that reused this tag");
            assertNotEquals(id, claim(second, key("t1"), "order-2"));
            assertEquals(2, depth(second));
        }
    }

    @Test
    @DisplayName("a claim pins its record against pruning, and settling unpins it")
    void aClaimPinsItsRecord() throws IOException {
        try (QueueManager manager = open()) {
            long putSequence = manager.logStats().nextSequence();
            claim(manager, key("t1"), "order-1");
            Message taken = manager.get(ORDERS).orElseThrow();
            manager.acknowledge(ORDERS, taken.id());

            // Acknowledged, so nothing else pins the put -- but the claim does, because that record
            // is the only evidence the broker ever took this delivery.
            long pinned = manager.pruneLog().horizonSequence();
            assertTrue(pinned <= putSequence,
                    "the claim must hold the horizon at or below its own put record, not " + pinned);
            assertEquals(1, manager.unsettledDeliveryCount());

            manager.settleDelivery(key("t1"));
            long released = manager.pruneLog().horizonSequence();
            assertTrue(released > pinned,
                    "with the claim gone the horizon must move past it: was " + pinned
                            + ", now " + released);
        }
    }

    // -- transactions ----------------------------------------------------------------------

    @Test
    @DisplayName("a claim made in a transaction that rolled back can be sent again")
    void aRolledBackClaimIsReleased() throws IOException {
        try (QueueManager manager = open()) {
            long txn = manager.beginTransaction();
            long first = manager.put(ORDERS, bytes("order-1"),
                    QueueManager.PutOptions.defaults().inTransaction(txn).forDelivery(key("t1")));
            manager.rollback(txn);

            assertEquals(0, manager.unsettledDeliveryCount(),
                    "the transaction took nothing, so the broker is holding no such delivery");
            long second = claim(manager, key("t1"), "order-1");
            assertNotEquals(first, second,
                    "a sender resending after a rollback is sending something this broker does "
                            + "not have, and must be allowed to");
            assertEquals(1, depth(manager));
        }
    }

    @Test
    @DisplayName("a claim made in a transaction that committed is remembered, across a kill")
    void aCommittedClaimIsRemembered() throws IOException {
        long id;
        QueueManager first = open();
        try {
            long txn = first.beginTransaction();
            id = first.put(ORDERS, bytes("order-1"),
                    QueueManager.PutOptions.defaults().inTransaction(txn).forDelivery(key("t1")));
            first.commit(txn);
            assertEquals(1, first.unsettledDeliveryCount());
        } finally {
            first.stopAbruptly();
        }

        try (QueueManager second = open()) {
            assertEquals(id, claim(second, key("t1"), "order-1"));
            assertEquals(1, depth(second));
        }
    }

    @Test
    @DisplayName("an uncommitted claim dies with its transaction, as the message does")
    void anUncommittedClaimDiesWithTheBroker() throws IOException {
        QueueManager first = open();
        try {
            long txn = first.beginTransaction();
            first.put(ORDERS, bytes("order-1"),
                    QueueManager.PutOptions.defaults().inTransaction(txn).forDelivery(key("t1")));
        } finally {
            first.stopAbruptly();
        }

        try (QueueManager second = open()) {
            assertEquals(0, second.unsettledDeliveryCount());
            assertEquals(0, depth(second), "the message went too, and the two must agree");
            claim(second, key("t1"), "order-1");
            assertEquals(1, depth(second));
        }
    }

    // -- the queue a claim is on -----------------------------------------------------------

    @Test
    @DisplayName("a claim on one queue is no answer for a message going to another")
    void aClaimIsOnAQueue() throws IOException {
        QueueManager first = open();
        long id;
        try {
            first.defineQueue(QueueConfig.persistent("ELSEWHERE"));
            claim(first, key("t1"), "order-1");
            assertTrue(first.recordedDelivery(key("t1"), "ELSEWHERE").isEmpty());
            assertEquals(0, first.unsettledDeliveries("sender-1", "link-a", "ELSEWHERE").size());
            assertEquals(0, first.forgetDeliveries("sender-1", "link-a", "ELSEWHERE"));

            id = first.put("ELSEWHERE", bytes("another"),
                    QueueManager.PutOptions.defaults().forDelivery(key("t1")));
            assertEquals(1, depth(first));
            assertEquals(1, first.queueStats("ELSEWHERE").orElseThrow().depth());
            assertEquals(id, first.recordedDelivery(key("t1"), "ELSEWHERE").orElseThrow());
        } finally {
            first.stopAbruptly();
        }
        try (QueueManager second = open()) {
            assertEquals(1, depth(second));
            assertEquals(1, second.queueStats("ELSEWHERE").orElseThrow().depth());
            assertEquals(id, second.recordedDelivery(key("t1"), "ELSEWHERE").orElseThrow());
            assertEquals(1, second.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("claims go with the queue they were on, and stay gone")
    void claimsGoWithTheirQueue() throws IOException {
        QueueManager first = open();
        try {
            first.defineQueue(QueueConfig.persistent("ELSEWHERE"));
            claim(first, key("t1"), "order-1");
            first.put("ELSEWHERE", bytes("another"),
                    QueueManager.PutOptions.defaults().forDelivery(key("t2")));

            first.deleteQueue("ELSEWHERE");
            assertEquals(1, first.unsettledDeliveryCount(), "nothing is left that could release it");
            assertTrue(first.recordedDelivery(key("t1"), ORDERS).isPresent());
        } finally {
            first.stopAbruptly();
        }
        try (QueueManager second = open()) {
            assertEquals(1, second.unsettledDeliveryCount());
            assertTrue(second.recordedDelivery(key("t1"), ORDERS).isPresent());
        }
    }

    @Test
    @DisplayName("claims go with the subscription they were on, and stay gone")
    void claimsGoWithTheirSubscription() throws IOException {
        QueueManager first = open();
        try {
            Subscription news = new Subscription("news", TopicFilter.parse("prices"), "", true);
            first.createSubscription(news);
            first.put(news.queueName(), bytes("price"),
                    QueueManager.PutOptions.defaults().forDelivery(key("t1")));
            assertEquals(1, first.unsettledDeliveryCount());

            first.deleteSubscription("news");
            assertEquals(0, first.unsettledDeliveryCount());
        } finally {
            first.stopAbruptly();
        }
        try (QueueManager second = open()) {
            assertEquals(0, second.unsettledDeliveryCount());
        }
    }

    // -- bookkeeping -----------------------------------------------------------------------

    @Test
    @DisplayName("claims are listed per sender and link")
    void claimsAreListedPerLink() throws IOException {
        try (QueueManager manager = open()) {
            claim(manager, key("t1"), "a");
            claim(manager, key("t2"), "b");
            manager.put(ORDERS, bytes("c"), QueueManager.PutOptions.defaults()
                    .forDelivery(DeliveryKey.of("sender-1", "link-b", bytes("t1"))));
            manager.put(ORDERS, bytes("d"), QueueManager.PutOptions.defaults()
                    .forDelivery(DeliveryKey.of("sender-2", "link-a", bytes("t1"))));

            assertEquals(2, manager.unsettledDeliveries("sender-1", "link-a", ORDERS).size());
            assertEquals(1, manager.unsettledDeliveries("sender-1", "link-b", ORDERS).size());
            assertEquals(1, manager.unsettledDeliveries("sender-2", "link-a", ORDERS).size());
            assertEquals(0, manager.unsettledDeliveries("sender-3", "link-a", ORDERS).size());
            assertEquals(4, manager.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("forgetting a link drops its claims and nobody else's, for good")
    void forgettingALinkDropsItsClaims() throws IOException {
        QueueManager first = open();
        try {
            claim(first, key("t1"), "a");
            claim(first, key("t2"), "b");
            first.put(first.queueNames().iterator().next(), bytes("c"),
                    QueueManager.PutOptions.defaults()
                            .forDelivery(DeliveryKey.of("sender-2", "link-a", bytes("t1"))));

            assertEquals(2, first.forgetDeliveries("sender-1", "link-a", ORDERS));
            assertEquals(1, first.unsettledDeliveryCount(), "sender-2 kept its claim");
        } finally {
            first.stopAbruptly();
        }

        try (QueueManager second = open()) {
            // Logged, not merely forgotten: a sender that closed its link said it will never
            // resume, and a restart must not resurrect claims nothing can release.
            assertEquals(1, second.unsettledDeliveryCount());
            assertEquals(0, second.unsettledDeliveries("sender-1", "link-a", ORDERS).size());
        }
    }

    @Test
    @DisplayName("the index is bounded, and says so rather than dropping a claim")
    void theIndexIsBounded() throws IOException {
        try (QueueManager manager = open()) {
            manager.limitUnsettledDeliveries(2);
            claim(manager, key("t1"), "a");
            claim(manager, key("t2"), "b");

            IllegalStateException refused = assertThrows(IllegalStateException.class,
                    () -> claim(manager, key("t3"), "c"));
            assertTrue(refused.getMessage().contains("settle"),
                    "the refusal should say what the sender is doing wrong: " + refused.getMessage());
            assertEquals(2, depth(manager), "the third message was refused, not quietly dropped");

            // A resend of something already held is still answered: it claims nothing new.
            assertEquals(manager.recordedDelivery(key("t1"), ORDERS).orElseThrow(),
                    claim(manager, key("t1"), "a"));

            manager.settleDelivery(key("t1"));
            claim(manager, key("t3"), "c");
            assertEquals(3, depth(manager));
        }
    }

    @Test
    @DisplayName("a claim on a non-persistent queue works while the broker lives")
    void nonPersistentClaims() throws IOException {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
            DeliveryKey key = DeliveryKey.of("sender-1", "link-a", bytes("t1"));
            long id = manager.put("SCRATCH", bytes("a"),
                    QueueManager.PutOptions.defaults().forDelivery(key));

            assertEquals(id, manager.put("SCRATCH", bytes("a"),
                    QueueManager.PutOptions.defaults().forDelivery(key)));
            assertEquals(1, manager.queueStats("SCRATCH").orElseThrow().depth());
            // Nothing is logged for it, because there is no record to rebuild from -- and no
            // message to rebuild either, so the two stay consistent.
            assertEquals(1, manager.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a tag is checked for shape before it is trusted")
    void tagsAreValidated() {
        assertThrows(IllegalArgumentException.class,
                () -> DeliveryKey.of("s", "l", new byte[0]));
        assertThrows(IllegalArgumentException.class,
                () -> DeliveryKey.of("s", "l", new byte[DeliveryKey.MAX_TAG_BYTES + 1]));
        assertThrows(NullPointerException.class, () -> DeliveryKey.of(null, "l", bytes("t")));

        // Value equality, by hand, because this is a map key whose tag is an array.
        assertEquals(DeliveryKey.of("s", "l", bytes("t")), DeliveryKey.of("s", "l", bytes("t")));
        assertEquals(DeliveryKey.of("s", "l", bytes("t")).hashCode(),
                DeliveryKey.of("s", "l", bytes("t")).hashCode());
        assertNotEquals(DeliveryKey.of("s", "l", bytes("t")), DeliveryKey.of("s", "l", bytes("u")));
    }

    @Test
    @DisplayName("a claimed delivery cannot be mutated through the key it was made with")
    void keysAreDefensivelyCopied() throws IOException {
        try (QueueManager manager = open()) {
            byte[] tag = bytes("t1");
            DeliveryKey key = DeliveryKey.of("sender-1", "link-a", tag);
            long id = claim(manager, key, "order-1");

            tag[0] = 'X';
            assertEquals(id, claim(manager, DeliveryKey.of("sender-1", "link-a", bytes("t1")),
                    "order-1"), "the key kept its own copy of the tag");

            List<DeliveryKey> held = manager.unsettledDeliveries("sender-1", "link-a", ORDERS);
            held.get(0).tag()[0] = 'Y';
            assertEquals(id, manager.recordedDelivery(key("t1"), ORDERS).orElseThrow(),
                    "and hands out copies too");
        }
    }

    @Test
    @DisplayName("the log statistics count what is being held")
    void statisticsReportClaims() throws IOException {
        try (QueueManager manager = open()) {
            assertEquals(0, manager.logStats().unsettledDeliveries());
            claim(manager, key("t1"), "a");
            assertEquals(1, manager.logStats().unsettledDeliveries());
            manager.settleDelivery(key("t1"));
            assertEquals(0, manager.logStats().unsettledDeliveries());
        }
    }

    @Test
    @DisplayName("a get after recovery returns the claimed message exactly once")
    void aClaimedMessageIsStillJustAMessage() throws IOException {
        QueueManager first = open();
        try {
            claim(first, key("t1"), "order-1");
            claim(first, key("t1"), "order-1");
            claim(first, key("t2"), "order-2");
        } finally {
            first.stopAbruptly();
        }

        try (QueueManager second = open()) {
            Optional<Message> one = second.get(ORDERS);
            Optional<Message> two = second.get(ORDERS);
            assertTrue(one.isPresent() && two.isPresent());
            assertEquals("order-1", new String(one.get().body(), StandardCharsets.UTF_8));
            assertEquals("order-2", new String(two.get().body(), StandardCharsets.UTF_8));
            assertTrue(second.get(ORDERS).isEmpty(), "and the resend is not waiting behind them");
        }
    }
}
