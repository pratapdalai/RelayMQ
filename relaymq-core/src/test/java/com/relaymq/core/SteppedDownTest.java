package com.relaymq.core;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.core.wal.CorruptLogException;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a broker that has stopped leading still has in hand from when it did.
 *
 * <p>There are two such things. One is a write that was at the disk: its record is in the log, and
 * what it does to the queues has yet to be done. The other is what is in its memory and in no log. The
 * next leader knows nothing of that, and gives the ids and numbers of it to messages and transactions
 * of its own.
 */
class SteppedDownTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path here;

    @TempDir
    Path there;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);
    private final Gate gate = new Gate();
    private QueueManager first;
    private QueueManager second;

    @BeforeEach
    void open() throws IOException {
        first = QueueManager.open(here, WriteAheadLog.Config.durable(), clock, ReplicationRole.LEADER);
        first.beginEpoch("first");
        first.defineQueue(QueueConfig.persistent(ORDERS));
        second = QueueManager.open(there, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.FOLLOWER);
    }

    @AfterEach
    void close() throws IOException {
        first.stopAbruptly();
        second.stopAbruptly();
    }

    private static void replicate(QueueManager from, QueueManager to) throws IOException {
        long next;
        while ((next = to.nextSequence()) < from.nextSequence()) {
            to.applyReplicated(from.epoch(), next, from.readReplicationRecords(next, 64, 1 << 20));
        }
    }

    private void secondTakesOver() throws IOException {
        first.demote("second");
        second.promote("second");
    }

    private void firstTakesOver() throws IOException {
        second.demote("first");
        first.promote("first");
    }

    /** That this does not happen before the write the gate is holding has been applied. */
    private void waitsForTheGate(Callable<?> work) throws Exception {
        CompletableFuture<?> working = CompletableFuture.supplyAsync(() -> {
            try {
                return work.call();
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        });
        gate.awaitQueued(1);
        assertThrows(TimeoutException.class, () -> working.get(200, TimeUnit.MILLISECONDS),
                "it went ahead of a write that is in the log and not yet on the queues");
        gate.runNext();
        working.get(10, TimeUnit.SECONDS);
    }

    /** Who it tells its clients to go to. */
    private static String leaderOf(QueueManager manager) {
        return manager.replicationState().leaderId();
    }

    private static List<Long> waiting(QueueManager manager) throws IOException {
        List<Long> ids = new ArrayList<>();
        for (var next = manager.get(ORDERS); next.isPresent(); next = manager.get(ORDERS)) {
            ids.add(next.get().id());
        }
        return ids;
    }

    /** A transaction that takes the message there is and puts another, committed as far as the disk. */
    private void commitWithoutApplying() throws IOException {
        long txn = first.beginTransaction();
        first.acknowledge(ORDERS, first.get(ORDERS).orElseThrow().id(), txn);
        first.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(txn));
        first.commitAsync(txn, gate);
    }

    @Test
    @DisplayName("a commit nobody else has is not applied to queues rebuilt without it")
    void aCommitThatIsCutAway() throws Exception {
        long kept = first.put(ORDERS, new byte[] {1});
        replicate(first, second);
        long agreed = first.nextSequence();
        commitWithoutApplying();
        secondTakesOver();

        waitsForTheGate(() -> first.repairDivergence(second.epoch(), agreed));
        assertEquals("second", leaderOf(first), "and not itself, which had the last epoch in its log");
        replicate(second, first);
        firstTakesOver();
        assertEquals(List.of(kept), waiting(first));
    }

    @Test
    @DisplayName("nor to queues sent afresh by the leader")
    void aCommitBeforeAReseed() throws Exception {
        long kept = first.put(ORDERS, new byte[] {1});
        replicate(first, second);
        commitWithoutApplying();
        secondTakesOver();

        waitsForTheGate(() -> first.reseedFrom(second.epoch(), 0, 1));
        replicate(second, first);
        firstTakesOver();
        assertEquals(List.of(kept), waiting(first));
    }

    @Test
    @DisplayName("a put everybody has is on its queue before the leader's next record takes it off")
    void aPutThatIsKept() throws Exception {
        CompletableFuture<Long> put =
                first.putAsync(ORDERS, new byte[] {1}, PutOptions.defaults(), gate);
        gate.awaitQueued(1);
        replicate(first, second);
        secondTakesOver();
        second.acknowledge(ORDERS, second.get(ORDERS).orElseThrow().id());

        waitsForTheGate(() -> {
            replicate(second, first);
            return null;
        });
        assertTrue(put.isDone());
        firstTakesOver();
        assertEquals(List.of(), waiting(first));
    }

    @Test
    @DisplayName("what was in no log is gone by the time it follows, and its ids are the next leader's")
    void whatOnlyItKnew() throws IOException {
        first.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
        replicate(first, second);
        long id = first.put("SCRATCH", new byte[] {1});
        first.createSubscription(new Subscription("live", TopicFilter.parse("prices"), "", false));
        secondTakesOver();
        assertEquals(id, second.put(ORDERS, new byte[] {2}), "or this shows nothing");
        replicate(second, first);
        firstTakesOver();

        assertTrue(first.queueStats("SCRATCH").isEmpty(),
                "settling its message would have let go of the other one's record");
        assertEquals(List.of(), List.copyOf(first.subscriptions()));
        assertEquals(0, first.publish("prices", new byte[] {3}).delivered());
        assertEquals(List.of(id), waiting(first));
    }

    @Test
    @DisplayName("whoever waits for a message here is told when it stops leading, and not again until it has led")
    void saysThatItSteppedDown() throws IOException {
        List<ReplicationRole> told = new ArrayList<>();
        first.addActivityListener(new QueueManager.ActivityListener() {
            @Override
            public void onQueueActivity(String queue) {
            }

            @Override
            public void onSteppedDown() {
                told.add(first.role());
            }
        });
        first.demote("second");
        first.demote("second");
        assertEquals(List.of(ReplicationRole.FOLLOWER), told, "asked now, it has to refuse");
        first.promote("first");
        first.demote("");
        assertEquals(2, told.size());
    }

    @Test
    @DisplayName("it reads its log again once, and not for every batch it is sent after that")
    void readAgainOnlyOnce() throws IOException {
        AtomicInteger forgotten = new AtomicInteger();
        first.addActivityListener(new QueueManager.ActivityListener() {
            @Override
            public void onQueueActivity(String queue) {
            }

            @Override
            public void onForgotten() {
                forgotten.incrementAndGet();
            }
        });
        replicate(first, second);
        secondTakesOver();
        assertEquals(0, forgotten.get(), "it may be the next to lead");
        for (int i = 0; i < 3; i++) {
            second.put(ORDERS, new byte[] {1});
            replicate(second, first);
            assertEquals(1, forgotten.get(), "after batch " + i);
        }
        assertEquals(3, first.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("nor is a subscription left without its queue by a repair or a reseed")
    void aSubscriptionWithoutItsQueue() throws IOException {
        replicate(first, second);
        long agreed = first.nextSequence();
        for (int i = 0; i < 2; i++) {
            first.createSubscription(new Subscription("live", TopicFilter.parse("prices"), "", true));
            secondTakesOver();
            if (i == 0) {
                first.repairDivergence(second.epoch(), agreed);
            } else {
                first.reseedFrom(second.epoch(), 0, 1);
            }
            replicate(second, first);
            firstTakesOver();
            assertEquals(List.of(), List.copyOf(first.subscriptions()));
            assertEquals(0, first.publish("prices", new byte[] {3}).delivered());
            replicate(first, second);
            agreed = first.nextSequence();
        }
    }

    @Test
    @DisplayName("a message it had leased out is counted as rejected by the next leader's consumer")
    void rejectedElsewhere() throws IOException {
        long id = first.put(ORDERS, new byte[] {1});
        replicate(first, second);
        first.get(ORDERS).orElseThrow();
        secondTakesOver();
        second.get(ORDERS).orElseThrow();
        second.negativeAcknowledge(ORDERS, id);
        replicate(second, first);
        firstTakesOver();
        assertEquals(1, first.get(ORDERS).orElseThrow().redeliveryCount());
    }

    @Test
    @DisplayName("a branch that is in no log does not stand in the way of one with its number")
    void aBranchInNoLog() throws IOException {
        first.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
        replicate(first, second);
        long mine = first.beginTransaction();
        first.put("SCRATCH", new byte[] {1}, PutOptions.defaults().inTransaction(mine));
        first.prepare(mine, branch(1));
        secondTakesOver();
        long theirs = second.beginTransaction();
        assertEquals(mine, theirs, "or this shows nothing");
        second.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(theirs));
        second.prepare(theirs, branch(2));
        replicate(second, first);
        firstTakesOver();

        assertEquals(List.of(branch(2)), first.preparedTransactions());
        first.commitPrepared(branch(2));
        assertEquals(1, waiting(first).size());
    }

    private static Xid branch(int number) {
        return new Xid(1, new byte[] {(byte) number}, new byte[] {1});
    }

    @Test
    @DisplayName("a broker that leads again without having followed still has all it had")
    void nobodyElseLed() throws IOException {
        first.defineQueue(QueueConfig.nonPersistent("SCRATCH"));
        first.put("SCRATCH", new byte[] {1});
        first.demote("");
        assertEquals(first.nextSequence(),
                first.applyReplicated(first.epoch(), first.nextSequence(), List.of()));
        first.promote("first");
        assertEquals(1, first.queueStats("SCRATCH").orElseThrow().depth());
    }

    @Test
    @DisplayName("a broker that could not read its log to follow reads it again before it leads")
    void aRebuildThatFailed() throws IOException {
        long kept = first.put(ORDERS, new byte[] {1});
        replicate(first, second);
        secondTakesOver();
        damageOrMendTheFirstRecord();
        assertThrows(CorruptLogException.class, () -> replicate(second, first));

        damageOrMendTheFirstRecord();
        firstTakesOver();
        assertEquals(List.of(kept), waiting(first), "it had let go of everything to read it again");
    }

    /** Turns over one byte of the first record in the first broker's log. Twice is not at all. */
    private void damageOrMendTheFirstRecord() throws IOException {
        try (var segments = Files.newDirectoryStream(here.resolve("wal"), "*.seg")) {
            Path only = segments.iterator().next();
            try (RandomAccessFile file = new RandomAccessFile(only.toFile(), "rw")) {
                long at = 20 + 8; // Past the segment's header, and the length and checksum.
                file.seek(at);
                int was = file.read();
                file.seek(at);
                file.write(was ^ 0xFF);
            }
        }
    }

    @Test
    @DisplayName("the body of a message that was cut away is not that of the next one with its id")
    void aBodyThatIsCutAway() throws IOException {
        replicate(first, second);
        long agreed = first.nextSequence();
        long id = first.put(ORDERS, new byte[] {1});
        secondTakesOver();
        assertEquals(id, second.put(ORDERS, new byte[] {2}), "or this shows nothing");

        first.repairDivergence(second.epoch(), agreed);
        replicate(second, first);
        firstTakesOver();
        Message message = first.get(ORDERS).orElseThrow();
        assertEquals(id, message.id());
        assertEquals(2, message.body()[0]);
    }

    @Test
    @DisplayName("nor that of one the leader sent afresh")
    void aBodyBeforeAReseed() throws IOException {
        replicate(first, second);
        long id = first.put(ORDERS, new byte[] {1});
        secondTakesOver();
        assertEquals(id, second.put(ORDERS, new byte[] {2}), "or this shows nothing");

        first.reseedFrom(second.epoch(), 0, 1);
        replicate(second, first);
        firstTakesOver();
        assertEquals(2, first.get(ORDERS).orElseThrow().body()[0]);
    }

    @Test
    @DisplayName("a message that was cut away does not hold the log back from being pruned")
    void aPinThatIsCutAway() throws IOException {
        first.put(ORDERS, new byte[] {1});
        replicate(first, second);
        long agreed = first.nextSequence();
        first.put(ORDERS, new byte[] {2});
        assertEquals(2, first.logStats().liveMessages());
        secondTakesOver();

        first.repairDivergence(second.epoch(), agreed);
        assertEquals(1, first.logStats().liveMessages(), "the one that both of them have");
    }

    @Test
    @DisplayName("message ids go on from what the log has, as they would after a restart")
    void idsAfterARepair() throws IOException {
        long kept = first.put(ORDERS, new byte[] {1});
        replicate(first, second);
        long agreed = first.nextSequence();
        first.put(ORDERS, new byte[] {2});
        secondTakesOver();

        first.repairDivergence(second.epoch(), agreed);
        replicate(second, first);
        firstTakesOver();
        assertEquals(kept + 1, first.put(ORDERS, new byte[] {3}));
    }

    @Test
    @DisplayName("a sender whose message was cut away can send it again")
    void aClaimThatIsCutAway() throws IOException {
        replicate(first, second);
        long agreed = first.nextSequence();
        PutOptions claimed = PutOptions.defaults()
                .forDelivery(DeliveryKey.of("sender", "link", new byte[] {1}));
        first.put(ORDERS, new byte[] {1}, claimed);
        secondTakesOver();

        first.repairDivergence(second.epoch(), agreed);
        replicate(second, first);
        firstTakesOver();
        long again = first.put(ORDERS, new byte[] {1}, claimed);
        assertEquals(List.of(again), waiting(first), "or it is told of a message that nobody has");
    }
}
