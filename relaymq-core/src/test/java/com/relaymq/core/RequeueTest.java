package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.QueueManager.Requeued;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sending dead letters back: which messages go, where to, and that one is never on two queues or on
 * none.
 */
class RequeueTest {

    private static final String ORDERS = "ORDERS";
    private static final String DEAD = QueueConfig.DEFAULT_DEAD_LETTER_QUEUE;
    private static final int ALL = Integer.MAX_VALUE;

    @TempDir
    Path temp;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(temp.resolve("data"), WriteAheadLog.Config.durable(), clock);
    }

    @AfterEach
    void close() throws IOException {
        manager.close();
    }

    private void restart() throws IOException {
        close();
        open();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(Message message) {
        return new String(message.body(), StandardCharsets.UTF_8);
    }

    /** A queue that gives a message up at its first failure. */
    private void define(String name) throws IOException {
        manager.defineQueue(new QueueConfig(name, true, 0, DEAD, Duration.ofSeconds(30)));
    }

    private void failNext(String queue) throws IOException {
        manager.negativeAcknowledge(queue, manager.get(queue).orElseThrow().id());
    }

    /** Puts a message on a queue and has it given up on. */
    private long deadLetter(String queue, String body) throws IOException {
        long id = manager.put(queue, bytes(body));
        failNext(queue);
        return id;
    }

    private Requeued requeueAll() throws IOException {
        return manager.requeue(DEAD, null, ALL, "", origin -> true);
    }

    /** The next message of a queue, which stays there. */
    private Message look(String queue) throws IOException {
        Message next = manager.get(queue).orElseThrow();
        assertTrue(manager.release(queue, next.id()));
        return next;
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    /** What was done by a request that did not come to the end of the queue. */
    private static Requeued stopped(Requeued part) {
        assertFalse(part.next().isEmpty(), part.toString());
        return new Requeued(part.moved(), part.waiting(), part.inFlight(), part.noSource(),
                part.noQueue(), part.refused(), part.full(), part.faulty(), "");
    }

    private static Requeued moved(int messages) {
        return new Requeued(messages, 0, 0, 0, 0, 0, 0, 0, "");
    }

    @Test
    @DisplayName("each message goes back to the queue it came from, as it was before it failed")
    void backWhereTheyCameFrom() throws IOException {
        define(ORDERS);
        define("PAYMENTS");
        long order = manager.put(ORDERS, bytes("order"), PutOptions.defaults().withPriority(7)
                .withProperties(Map.of("region", PropertyValue.of("eu"))));
        long arrived = clock.millis();
        failNext(ORDERS);
        clock.advance(Duration.ofMinutes(5));
        long payment = deadLetter("PAYMENTS", "payment");

        assertEquals(moved(2), requeueAll());

        for (int attempt = 0; attempt < 2; attempt++) {
            assertEquals(0, depth(DEAD));
            Message back = manager.get(ORDERS).orElseThrow();
            assertEquals(order, back.id());
            assertEquals("order", text(back));
            assertEquals(7, back.priority());
            assertEquals(arrived, back.enqueueTime());
            assertEquals(0, back.redeliveryCount());
            assertEquals(0, back.abandonedCount());
            assertEquals(Map.of("region", PropertyValue.of("eu")), back.properties(),
                    "nothing is left on it to say that it was ever dead-lettered");
            assertEquals(payment, manager.get("PAYMENTS").orElseThrow().id());
            restart(); // And the log says the same.
        }
    }

    @Test
    @DisplayName("a message that comes back has all its attempts again, and may be dead-lettered again")
    void aNewStart() throws IOException {
        manager.defineQueue(new QueueConfig(ORDERS, true, 2, DEAD, Duration.ofSeconds(30)));
        long id = manager.put(ORDERS, bytes("poison"));
        for (int round = 0; round < 3; round++) {
            for (int failure = 0; failure < 3; failure++) {
                assertEquals(1, depth(ORDERS), "round " + round + ", failure " + failure);
                failNext(ORDERS);
            }
            assertEquals(1, depth(DEAD));
            assertEquals(ORDERS, look(DEAD).sourceQueue());
            restart();
            assertEquals(moved(1), requeueAll());
            restart();
        }
        assertEquals(id, manager.get(ORDERS).orElseThrow().id());
        QueueManager.QueueStats dead = manager.queueStats(DEAD).orElseThrow();
        assertEquals(dead.totalEnqueued(), dead.totalAcknowledged(), "and the totals add up");
    }

    @Test
    @DisplayName("the body is still there when the log has been pruned behind it")
    void theLogKeepsWhatItNeeds() throws IOException {
        close();
        manager = QueueManager.open(temp.resolve("data"),
                new WriteAheadLog.Config(
                        WriteAheadLog.Config.durable().syncPolicy(), 512, 0), clock);
        define(ORDERS);
        define("FILLER");
        deadLetter(ORDERS, "kept");
        fill();
        // Neither the put nor the record that brought it here is in the segment this is written to.
        assertEquals(moved(1), requeueAll());
        fill();
        assertTrue(manager.pruneLog().segmentsRemoved() > 0, "nothing was removed");
        assertEquals("kept", text(look(ORDERS)));
        restart();
        assertEquals("kept", text(manager.get(ORDERS).orElseThrow()));
    }

    /** Fills some segments with records of messages that are gone. */
    private void fill() throws IOException {
        for (int i = 0; i < 20; i++) {
            manager.put("FILLER", new byte[256]);
        }
        manager.purgeQueue("FILLER");
    }

    @Test
    @DisplayName("wherever the log ends, a message is on one of the two queues and not on both")
    void neverOnNeitherNorOnBoth() throws IOException {
        define(ORDERS);
        deadLetter(ORDERS, "whole");
        long before = logBytes(temp.resolve("data"));
        assertEquals(moved(1), requeueAll());
        close();

        long after = logBytes(temp.resolve("data"));
        assertTrue(after > before);
        int went = 0;
        for (long end = before; end <= after; end++) {
            Path copy = temp.resolve("cut-" + end);
            cutCopy(temp.resolve("data"), copy, end);
            try (QueueManager recovered = QueueManager.open(copy, WriteAheadLog.Config.durable(), clock)) {
                int there = recovered.queueStats(DEAD).orElseThrow().depth();
                int back = recovered.queueStats(ORDERS).orElseThrow().depth();
                assertEquals(1, there + back, "with " + (after - end) + " bytes missing");
                went += back;
            }
        }
        assertEquals(1, went, "only with all of it written has the message moved");
        open();
    }

    private static long logBytes(Path data) throws IOException {
        try (var files = Files.walk(data)) {
            Path only = files.filter(file -> file.toString().endsWith(".seg")).reduce((a, b) -> {
                throw new AssertionError("more than one segment");
            }).orElseThrow();
            return Files.size(only);
        }
    }

    private static void cutCopy(Path from, Path to, long end) throws IOException {
        List<Path> files;
        try (var walk = Files.walk(from)) {
            files = walk.toList();
        }
        for (Path file : files) {
            Path target = to.resolve(from.relativize(file));
            if (Files.isDirectory(file)) {
                Files.createDirectories(target);
                continue;
            }
            Files.copy(file, target);
            if (target.toString().endsWith(".seg")) {
                try (RandomAccessFile segment = new RandomAccessFile(target.toFile(), "rw")) {
                    segment.setLength(end);
                }
            }
        }
    }

    @Test
    @DisplayName("a named queue takes them all, those that no queue gave up on included")
    void toANamedQueue() throws IOException {
        define(ORDERS);
        define("REPAIR");
        deadLetter(ORDERS, "gave up on");
        manager.put(DEAD, bytes("put there by hand"));

        Requeued left = requeueAll();
        assertEquals(new Requeued(1, 1, 0, 1, 0, 0, 0, 0, ""), left);
        failNext(ORDERS);

        assertEquals(moved(2), manager.requeue(DEAD, "REPAIR", ALL, "", origin -> {
            throw new AssertionError("the named queue is the caller's business");
        }));
        assertEquals(0, depth(ORDERS));
        assertEquals(2, depth("REPAIR"));
    }

    @Test
    @DisplayName("a queue that is not there, or is the same one, is refused")
    void noSuchQueue() throws IOException {
        define(ORDERS);
        deadLetter(ORDERS, "stays");
        for (String[] pair : new String[][] {{"NOPE", null}, {DEAD, "NOPE"}, {DEAD, DEAD}}) {
            assertThrows(IllegalArgumentException.class,
                    () -> manager.requeue(pair[0], pair[1], ALL, "", origin -> true));
        }
        assertEquals(1, depth(DEAD));
    }

    @Test
    @DisplayName("a message somebody has taken from the dead letter queue stays with them")
    void takenMessagesStay() throws IOException {
        define(ORDERS);
        long taken = deadLetter(ORDERS, "taken");
        clock.advance(Duration.ofMillis(1));
        long held = deadLetter(ORDERS, "in doubt");
        clock.advance(Duration.ofMillis(1));
        deadLetter(ORDERS, "free");
        assertEquals(taken, manager.get(DEAD).orElseThrow().id());
        assertEquals(held, manager.get(DEAD).orElseThrow().id());
        long txn = manager.beginTransaction();
        manager.acknowledge(DEAD, held, txn);
        Xid branch = new Xid(1, bytes("g"), bytes("b"));
        manager.prepare(txn, branch);

        assertEquals(new Requeued(1, 0, 2, 0, 0, 0, 0, 0, ""), requeueAll());
        assertEquals("free", text(manager.get(ORDERS).orElseThrow()));

        // One whose lease has run out is nobody's, before housekeeping has come round to say so.
        clock.advance(Duration.ofSeconds(31));
        assertEquals(new Requeued(1, 0, 1, 0, 0, 0, 0, 0, ""), requeueAll());
        manager.commitPrepared(branch);
        assertEquals(moved(0), requeueAll());
    }

    @Test
    @DisplayName("messages from a queue that has been deleted stay, and the others go")
    void theQueueIsGone() throws IOException {
        define(ORDERS);
        define("GONE");
        deadLetter("GONE", "homeless");
        clock.advance(Duration.ofMillis(1));
        deadLetter(ORDERS, "order");
        manager.deleteQueue("GONE");

        assertEquals(new Requeued(1, 1, 0, 0, 1, 0, 0, 0, ""), requeueAll());
        assertEquals(1, depth(DEAD));
        assertFalse(manager.queueNames().contains("GONE"));
    }

    @Test
    @DisplayName("whether a queue may be written to is asked once, and the answer is kept to")
    void whoMayWrite() throws IOException {
        for (String queue : List.of(ORDERS, "SECRET")) {
            define(queue);
            deadLetter(queue, "one");
            deadLetter(queue, "two");
        }
        List<String> asked = new ArrayList<>();
        assertEquals(new Requeued(2, 2, 0, 0, 0, 2, 0, 0, ""), manager.requeue(DEAD, null, ALL, "", origin -> {
            asked.add(origin);
            return origin.equals(ORDERS);
        }));
        assertEquals(List.of(ORDERS, "SECRET"), asked.stream().sorted().toList());
        assertEquals(0, depth("SECRET"));
    }

    @Test
    @DisplayName("a few can be tried first, those that would be delivered first")
    void onlyAFew() throws IOException {
        define(ORDERS);
        deadLetter(ORDERS, "later");
        manager.put(ORDERS, bytes("urgent"), PutOptions.defaults().withPriority(9));
        failNext(ORDERS);
        clock.advance(Duration.ofMillis(1));
        deadLetter(ORDERS, "last");

        assertEquals(new Requeued(1, 2, 0, 0, 0, 0, 0, 0, ""),
                stopped(manager.requeue(DEAD, null, 1, "", origin -> true)));
        assertEquals("urgent", text(manager.get(ORDERS).orElseThrow()));
        assertEquals(new Requeued(1, 1, 0, 0, 0, 0, 0, 0, ""),
                stopped(manager.requeue(DEAD, null, 1, "", origin -> true)));
        assertEquals("later", text(manager.get(ORDERS).orElseThrow()));
    }

    @Test
    @DisplayName("a long queue is moved a part at a time, by number and by size")
    void aPartAtATime() throws IOException {
        manager.defineQueue(new QueueConfig("REPAIR", true, 5, DEAD, Duration.ofSeconds(30)));
        manager.defineQueue(new QueueConfig("SMALL", false, 5, null, Duration.ofSeconds(30)));
        for (int i = 0; i < 300; i++) {
            manager.put("SMALL", bytes("m" + i));
        }
        assertEquals(new Requeued(256, 44, 0, 0, 0, 0, 0, 0, ""),
                stopped(manager.requeue("SMALL", "REPAIR", ALL, "", null)));
        assertEquals(moved(44), manager.requeue("SMALL", "REPAIR", ALL, "", null));

        for (int i = 0; i < 5; i++) {
            manager.put("SMALL", new byte[2 * 1024 * 1024]);
        }
        assertEquals(new Requeued(2, 3, 0, 0, 0, 0, 0, 0, ""),
                stopped(manager.requeue("SMALL", "REPAIR", ALL, "", null)));
    }

    @Test
    @DisplayName("one that fails again meanwhile is not sent round again in the place of one behind it")
    void goesOnFromWhereItStopped() throws IOException {
        define(ORDERS);
        for (int i = 0; i < 5; i++) {
            deadLetter(ORDERS, "m" + i);
        }
        Requeued first = manager.requeue(DEAD, null, 2, "", origin -> true);
        assertEquals(2, first.moved());
        assertEquals(3, first.waiting());
        failNext(ORDERS);
        failNext(ORDERS);

        // Ahead of the other three, since they are as old as they were.
        assertEquals("m0", text(look(DEAD)));
        assertEquals(new Requeued(3, 2, 0, 0, 0, 0, 0, 0, ""),
                manager.requeue(DEAD, null, ALL, first.next(), origin -> true));
        assertEquals("m2", text(look(ORDERS)));
    }

    @Test
    @DisplayName("and what is no place to go on from is refused")
    void noSuchPlace() throws IOException {
        define(ORDERS);
        deadLetter(ORDERS, "m");
        for (String place : List.of("4", "4.1.x", "4.1.2.3", "10.1.1", "x.1.1")) {
            assertThrows(IllegalArgumentException.class,
                    () -> manager.requeue(DEAD, null, ALL, place, origin -> true), place);
        }
        assertEquals(1, depth(DEAD));
    }

    @Test
    @DisplayName("however many messages it moves, it forces the log once, and before they are there")
    void oneForce() throws IOException {
        define(ORDERS);
        for (int i = 0; i < 5; i++) {
            deadLetter(ORDERS, "m" + i);
        }
        long before = manager.forceCount();
        assertEquals(moved(5), requeueAll());
        assertEquals(1, manager.forceCount() - before);
    }

    /** Has the log say something that this release would not write. */
    private void alsoInTheLog(LogRecord... records) throws IOException {
        close();
        try (WriteAheadLog log = WriteAheadLog.open(temp.resolve("data").resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> { });
            for (LogRecord record : records) {
                log.append(record);
            }
            log.sync();
        }
        open();
    }

    private static LogRecord.Put onTheDeadLetterQueue(long id, String source) {
        return new LogRecord.Put(LogRecord.AUTOCOMMIT, id, DEAD, (byte) 4, 1_700_000_000_000L, 0, 0,
                Map.of(Message.SOURCE_QUEUE, PropertyValue.of(source)), bytes("from " + source));
    }

    @Test
    @DisplayName("a source that a client made up before that was stopped sends no message astray")
    void sourcesInAnOlderLog() throws IOException {
        manager.defineQueue(new QueueConfig(DEAD, true, 5, null, Duration.ofSeconds(30)));
        manager.createSubscription(
                new Subscription("audit", TopicFilter.parse("orders/#"), "", true));
        alsoInTheLog(onTheDeadLetterQueue(101, DEAD),
                onTheDeadLetterQueue(102, Subscription.queueNameOf("audit")));

        assertEquals(new Requeued(0, 2, 0, 1, 1, 0, 0, 0, ""), requeueAll());
        assertEquals(0, depth(Subscription.queueNameOf("audit")));
    }

    @Test
    @DisplayName("and one that an older log has on both queues is not put twice on one")
    void onBothInAnOlderLog() throws IOException {
        define(ORDERS);
        manager.defineQueue(new QueueConfig(DEAD, true, 5, null, Duration.ofSeconds(30)));
        alsoInTheLog(onTheDeadLetterQueue(101, ORDERS),
                new LogRecord.Put(LogRecord.AUTOCOMMIT, 101, ORDERS, (byte) 4, 1_700_000_000_000L, 0, 0,
                        Map.of(), bytes("the other")));

        assertEquals(new Requeued(0, 1, 0, 0, 0, 0, 0, 1, ""), requeueAll());
        assertEquals("the other", text(look(ORDERS)));
        assertEquals(1, depth(ORDERS));
    }

    @Test
    @DisplayName("a queue that is full takes no more, and the messages for others still go")
    void aFullQueue() throws IOException {
        define(ORDERS);
        define("PAYMENTS");
        for (int i = 0; i < 4; i++) {
            deadLetter(ORDERS, "order " + i);
        }
        clock.advance(Duration.ofMillis(1));
        deadLetter("PAYMENTS", "payment");
        manager.put(ORDERS, bytes("waiting"));
        manager.limitQueueDepth(3);

        assertEquals(new Requeued(3, 2, 0, 0, 0, 0, 2, 0, ""), requeueAll());
        assertEquals(3, depth(ORDERS));
        assertEquals(1, depth("PAYMENTS"));
        assertEquals(2, depth(DEAD), "they are where they were, and nothing has been lost");
    }

    @Test
    @DisplayName("a disk that is nearly full stops it, and it says so when it has done nothing")
    void aFullDisk() throws IOException {
        long mib = 1024 * 1024;
        AtomicLong free = new AtomicLong(1000 * mib);
        manager.requireFreeSpace(500 * mib, free::get);
        define(ORDERS);
        for (int i = 0; i < 3; i++) {
            if (i == 2) {
                manager.put(DEAD, new byte[] {1});
            }
            manager.put(ORDERS, new byte[(int) mib]);
            failNext(ORDERS);
        }
        // Room for two of them above the floor. The third would go below it.
        free.set(502 * mib + 512);
        clock.advance(Duration.ofSeconds(2));
        Requeued first = requeueAll();
        assertEquals(new Requeued(2, 2, 0, 1, 0, 0, 0, 0, ""), stopped(first));

        free.set(400 * mib);
        clock.advance(Duration.ofSeconds(2));
        assertEquals(ResourceLimitException.Limit.FREE_SPACE,
                assertThrows(ResourceLimitException.class, this::requeueAll).limit());
        assertEquals(2, depth(DEAD));

        free.set(1000 * mib);
        clock.advance(Duration.ofSeconds(2));
        assertEquals(new Requeued(1, 1, 0, 0, 0, 0, 0, 0, ""),
                manager.requeue(DEAD, null, ALL, first.next(), origin -> true),
                "the one that stays has been counted");
    }

    @Test
    @DisplayName("a message moved between a queue in memory and one on disk is what its new queue is")
    void inMemoryAndOnDisk() throws IOException {
        manager.defineQueue(new QueueConfig("MEMORY", false, 0, DEAD, Duration.ofSeconds(30)));
        define(ORDERS);
        manager.put("MEMORY", bytes("light"));
        failNext("MEMORY");
        long order = deadLetter(ORDERS, "heavy");

        assertEquals(moved(2), manager.requeue(DEAD, "MEMORY", ALL, "", null));
        Message inMemory = manager.get("MEMORY").orElseThrow();
        assertFalse(inMemory.persistent());
        assertEquals("light", text(inMemory));
        assertEquals("heavy", text(manager.get("MEMORY").orElseThrow()));

        clock.advance(Duration.ofSeconds(31));
        assertEquals(moved(2), manager.requeue("MEMORY", ORDERS, ALL, "", null));
        restart();
        Message first = manager.get(ORDERS).orElseThrow();
        assertTrue(first.persistent());
        assertEquals("light", text(first));
        assertEquals(order, manager.get(ORDERS).orElseThrow().id());
        assertTrue(manager.get(ORDERS).isEmpty());
    }

    @Test
    @DisplayName("a message that is past its time is not sent back to be tried")
    void expiredMessagesAreNotMoved() throws IOException {
        define(ORDERS);
        manager.put(ORDERS, bytes("stale"), PutOptions.defaults().withTimeToLive(Duration.ofSeconds(10)));
        failNext(ORDERS);
        clock.advance(Duration.ofSeconds(11));
        assertEquals(moved(0), requeueAll());
        assertEquals(0, depth(ORDERS));
    }

    @Test
    @DisplayName("no client can say where a message was dead-lettered from")
    void theSourceIsTheBrokersToSay() throws IOException {
        define("PAYROLL");
        define(ORDERS);
        deadLetter(ORDERS, "makes the dead letter queue");
        manager.purgeQueue(DEAD);
        Map<String, PropertyValue> forged = Map.of("RELAYMQ_SourceQueue", PropertyValue.of("PAYROLL"),
                "mine", PropertyValue.of(1));

        manager.put(DEAD, bytes("forged"), PutOptions.defaults().withProperties(forged));
        assertEquals(new Requeued(0, 1, 0, 1, 0, 0, 0, 0, ""), requeueAll());
        assertEquals(0, depth("PAYROLL"));
        assertEquals(Map.of("mine", PropertyValue.of(1)), look(DEAD).properties());
    }

    @Test
    @DisplayName("nor buy a message more attempts by saying how many it has had")
    void norHowOftenItHasFailed() throws IOException {
        manager.defineQueue(new QueueConfig(ORDERS, true, 1, DEAD, Duration.ofSeconds(30)));
        manager.put(ORDERS, bytes("poison"), PutOptions.defaults().withProperties(Map.of(
                "RELAYMQ_SourceQueue", PropertyValue.of("X"),
                "RELAYMQ_RedeliveryCount", PropertyValue.of(1_000))));
        failNext(ORDERS);
        failNext(ORDERS);
        assertEquals(1, depth(DEAD));
    }

    @Test
    @DisplayName("a broker that does not lead moves nothing")
    void onlyTheLeader() throws IOException {
        define(ORDERS);
        deadLetter(ORDERS, "stays");
        manager.demote("somebody-else");
        assertThrows(NotLeaderException.class, this::requeueAll);
    }
}
