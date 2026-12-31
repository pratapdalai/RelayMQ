package com.relaymq.core;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.RecordCodec;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transactions that a replica saw begin and that end when it has been through something since: a
 * restart, a repair of its log, or having led.
 *
 * <p>A transaction's records mean nothing until the one that ends it, and may be a long way from it. A
 * replica that has let go of the first ones by then has every byte its leader has on its disk, agrees
 * about where the log ends, and is missing messages that were acknowledged to somebody. Nothing says
 * so until it is the one that leads.
 */
class ReplicaTransactionTest {

    private static final String ORDERS = "ORDERS";
    private static final Xid BRANCH = new Xid(1, new byte[] {1}, new byte[] {2});
    private static final DeliveryKey T1 = DeliveryKey.of("sender", "link", new byte[] {1});

    @TempDir
    Path here;

    @TempDir
    Path there;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);
    private QueueManager leader;
    private QueueManager follower;

    @BeforeEach
    void open() throws IOException {
        leader = open(here, ReplicationRole.LEADER);
        leader.beginEpoch("first");
        leader.defineQueue(QueueConfig.persistent(ORDERS));
        follower = open(there, ReplicationRole.FOLLOWER);
    }

    private QueueManager open(Path directory, ReplicationRole role) throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), clock, role);
    }

    private void replicate() throws IOException {
        long from;
        while ((from = follower.nextSequence()) < leader.nextSequence()) {
            follower.applyReplicated(leader.epoch(), from,
                    leader.readReplicationRecords(from, 64, 1 << 20));
        }
    }

    private void restartFollower() throws IOException {
        follower.stopAbruptly();
        follower = open(there, ReplicationRole.FOLLOWER);
    }

    /** The leader goes and the follower takes over. */
    private QueueManager failOver() throws IOException {
        leader.stopAbruptly();
        follower.promote("second");
        return follower;
    }

    private static int depth(QueueManager manager) {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    @Test
    @DisplayName("a replica that restarts in the middle of a transaction has all of it at the commit")
    void committedAfterARestart() throws IOException {
        leader.put(ORDERS, new byte[] {1});
        long txn = leader.beginTransaction();
        leader.acknowledge(ORDERS, leader.get(ORDERS).orElseThrow().id(), txn);
        long id = leader.put(ORDERS, new byte[] {2},
                PutOptions.defaults().inTransaction(txn).forDelivery(T1));
        replicate();
        restartFollower();
        leader.commit(txn);
        replicate();

        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next), "the one that was put, and not the one that was taken");
            assertEquals(id, next.recordedDelivery(T1, ORDERS).orElseThrow());
            Message message = next.get(ORDERS).orElseThrow();
            assertEquals(id, message.id());
            assertEquals(2, message.body()[0]);
        }
    }

    @Test
    @DisplayName("and one it saw prepared")
    void preparedBeforeARestart() throws IOException {
        long txn = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1}, PutOptions.defaults().inTransaction(txn));
        leader.prepare(txn, BRANCH);
        replicate();
        restartFollower();
        assertEquals(1, follower.recoveryReport().transactionsInDoubt());
        assertEquals(List.of(BRANCH), follower.preparedTransactions());
        assertEquals(1, follower.preparedTransactionCount());
        leader.commitPrepared(BRANCH);
        replicate();

        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
            assertEquals(List.of(), next.preparedTransactions());
        }
    }

    @Test
    @DisplayName("what nobody ever committed is still dropped by the replica that takes over")
    void neverCommitted() throws IOException {
        long open = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1}, PutOptions.defaults().inTransaction(open));
        long prepared = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(prepared));
        leader.prepare(prepared, BRANCH);
        replicate();
        restartFollower();

        try (QueueManager next = failOver()) {
            assertEquals(0, depth(next));
            assertEquals(List.of(BRANCH), next.preparedTransactions(), "and this is still in doubt");
            next.commitPrepared(BRANCH);
            assertEquals(1, depth(next));
        }
    }

    private void restartLeader() throws IOException {
        leader.stopAbruptly();
        leader = open(here, ReplicationRole.LEADER);
        leader.beginEpoch("first");
    }

    @Test
    @DisplayName("what a leader left open when it stopped is not committed under another's number")
    void abandonedByALeaderThatStopped() throws IOException {
        long abandoned = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1},
                PutOptions.defaults().inTransaction(abandoned).forDelivery(T1));
        replicate();
        // Nothing of it is left in the leader's own log after this, and so nothing to number from.
        restartLeader();
        replicate();
        leader.pruneLog();
        restartLeader();
        long txn = leader.beginTransaction();
        assertTrue(txn > abandoned, "the prune kept how far they had got: " + txn);
        leader.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(txn));
        leader.commit(txn);
        replicate();

        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
            assertEquals(2, next.get(ORDERS).orElseThrow().body()[0]);
            assertEquals(0, next.unsettledDeliveryCount());
        }
    }

    private static LogRecord.Put putIn(long txn, int message) {
        return new LogRecord.Put(txn, message, ORDERS, (byte) 4, 1_700_000_000_000L,
                Message.NEVER_EXPIRES, 0, Map.of(), new byte[] {(byte) message},
                message == 1 ? T1 : null);
    }

    private static final LogRecord FIRST = new LogRecord.EpochBegin(1, "itself");

    /** Has a leader of its own read this log, and a replica that is sent it. */
    private void assertLeft(String name, List<Integer> messages, int claims, LogRecord... records)
            throws IOException {
        List<LogRecord> all = new ArrayList<>(List.of(FIRST));
        all.addAll(List.of(records));
        assertLeft(name, messages, claims, all);
    }

    private void assertLeft(String name, List<Integer> messages, int claims, List<LogRecord> records)
            throws IOException {
        Path made = here.resolve(name);
        try (WriteAheadLog log = WriteAheadLog.open(made.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> {
            });
            log.append(new LogRecord.QueueDefine(ORDERS, 5, 100, "", 30_000));
            for (LogRecord record : records) {
                log.append(record);
            }
            log.sync();
        }
        try (QueueManager itself = open(made, ReplicationRole.LEADER);
             QueueManager replica = open(there.resolve(name), ReplicationRole.FOLLOWER)) {
            replica.applyReplicated(itself.epoch(), 0,
                    itself.readReplicationRecords(0, 64, 1 << 20));
            replica.promote("replica");
            for (QueueManager manager : List.of(itself, replica)) {
                List<Integer> found = new ArrayList<>();
                for (var next = manager.get(ORDERS); next.isPresent(); next = manager.get(ORDERS)) {
                    found.add((int) next.get().body()[0]);
                }
                assertEquals(messages, found);
                assertEquals(claims, manager.unsettledDeliveryCount());
            }
        }
    }

    @Test
    @DisplayName("an epoch that an earlier release restated as it pruned ends no transaction either")
    void anEpochNobodyBegan() throws IOException {
        // 0.3.2 said the epoch it had last voted in, which this log had never heard of.
        LogRecord said = new LogRecord.EpochBegin(4, "itself");
        assertLeft("committed", List.of(1), 1, putIn(9, 1), said, new LogRecord.TxnCommit(9));
        assertLeft("prepared", List.of(1), 1, putIn(9, 1), said,
                new LogRecord.TxnPrepare(9, BRANCH), new LogRecord.TxnCommit(9));
        assertLeft("rolled-back", List.of(), 0, putIn(9, 1), said, new LogRecord.TxnRollback(9),
                new LogRecord.TxnCommit(9));
        assertLeft("went-on", List.of(1, 2), 1, putIn(9, 1), said, putIn(9, 2),
                new LogRecord.TxnCommit(9));
        assertLeft("said-twice", List.of(1), 1, putIn(9, 1), said, said, new LogRecord.TxnCommit(9));
    }

    @Test
    @DisplayName("one that a second epoch began after is over, and its number may be used again")
    void anEpochThatDidBegin() throws IOException {
        LogRecord began = new LogRecord.EpochBegin(4, "itself");
        LogRecord next = new LogRecord.EpochBegin(6, "itself");
        assertLeft("used-again", List.of(2), 0, putIn(9, 1), began, next, putIn(9, 2),
                new LogRecord.TxnCommit(9));
        assertLeft("two-epochs", List.of(), 0, putIn(9, 1), began, next, new LogRecord.TxnCommit(9));
        assertLeft("never-ended", List.of(), 0, putIn(9, 1), began);
        assertLeft("of-the-second", List.of(2), 0, putIn(9, 1), began, putIn(10, 2), next,
                new LogRecord.TxnCommit(10));
    }

    @Test
    @DisplayName("and the one that used it again goes on across an epoch that was only restated")
    void usedAgainAndThenRestated() throws IOException {
        LogRecord began = new LogRecord.EpochBegin(4, "itself");
        LogRecord next = new LogRecord.EpochBegin(6, "itself");
        LogRecord said = new LogRecord.EpochBegin(8, "itself");
        assertLeft("used-again-and-restated", List.of(2), 0, putIn(9, 1), began, next, putIn(9, 2),
                said, new LogRecord.TxnCommit(9));
    }

    @Test
    @DisplayName("and is still over when the replica reads its log again")
    void anEpochReadAgain() throws IOException {
        List<byte[]> sent = new ArrayList<>();
        for (LogRecord record : List.<LogRecord>of(
                new LogRecord.QueueDefine(ORDERS, 5, 100, "", 30_000), FIRST, putIn(9, 1),
                new LogRecord.EpochBegin(4, "itself"), new LogRecord.EpochBegin(6, "itself"),
                putIn(9, 2), new LogRecord.TxnCommit(9))) {
            sent.add(RecordCodec.encode(record));
        }
        follower.applyReplicated(6, 0, sent);
        long last = follower.nextSequence() - 1;
        assertEquals(1, follower.repairDivergence(6, last));
        follower.applyReplicated(6, last, sent.subList(sent.size() - 1, sent.size()));

        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
            assertEquals(2, next.get(ORDERS).orElseThrow().body()[0]);
            assertEquals(0, next.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("and so is what a broker by itself left open, before there was any epoch")
    void beforeAnyEpoch() throws IOException {
        LogRecord next = new LogRecord.EpochBegin(2, "itself");
        assertLeft("alone-then-two", List.of(2), 0, List.of(putIn(9, 1), FIRST, next, putIn(9, 2),
                new LogRecord.TxnCommit(9)));
        // Or this log is from one that had voted, and said so in the middle of its transaction.
        assertLeft("alone-and-pruned", List.of(1), 1, List.of(putIn(9, 1), next,
                new LogRecord.TxnCommit(9)));
        assertLeft("alone-pruned-twice", List.of(1, 2), 1, List.of(putIn(9, 1), next, next,
                putIn(9, 2), new LogRecord.TxnCommit(9)));
    }

    @Test
    @DisplayName("a replica that reads its log a second time finds the same transactions in it")
    void readASecondTime() throws IOException {
        Path made = here.resolve("read-again");
        try (WriteAheadLog log = WriteAheadLog.open(made.resolve("wal"),
                WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> {
            });
            log.append(new LogRecord.QueueDefine(ORDERS, 5, 100, "", 30_000));
            // The epoch was said in the middle of the transaction, and is the first this log has.
            log.append(putIn(9, 1));
            log.append(new LogRecord.EpochBegin(2, "itself"));
            log.append(new LogRecord.TxnCommit(9));
            log.append(putIn(LogRecord.AUTOCOMMIT, 2));
            log.sync();
        }
        try (QueueManager itself = open(made, ReplicationRole.LEADER);
             QueueManager replica = open(there.resolve("read-again"), ReplicationRole.FOLLOWER)) {
            replica.applyReplicated(itself.epoch(), 0,
                    itself.readReplicationRecords(0, 64, 1 << 20));
            assertEquals(2, depth(replica));

            assertEquals(1, replica.repairDivergence(itself.epoch(), replica.nextSequence() - 1));
            assertEquals(1, depth(replica), "what was committed is in what is left of its log");
        }
    }

    @Test
    @DisplayName("nor when the broker that left it has been by itself since")
    void abandonedAndThenAlone() throws IOException {
        long abandoned = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1},
                PutOptions.defaults().inTransaction(abandoned).forDelivery(T1));
        replicate();
        restartLeader();
        replicate();
        leader.pruneLog();
        replicate();
        // Started without a word about a cluster, and so without an epoch of its own.
        leader.stopAbruptly();
        leader = open(here, ReplicationRole.LEADER);
        long txn = leader.beginTransaction();
        assertTrue(txn > abandoned, txn + " after " + abandoned);
        leader.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(txn));
        leader.commit(txn);
        restartLeader();
        replicate();

        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
            assertEquals(2, next.get(ORDERS).orElseThrow().body()[0]);
            assertEquals(0, next.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("what it had prepared is, when it says so")
    void preparedByALeaderThatStopped() throws IOException {
        long txn = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1}, PutOptions.defaults().inTransaction(txn));
        leader.prepare(txn, BRANCH);
        replicate();
        restartLeader();
        replicate();
        leader.commitPrepared(BRANCH);
        replicate();
        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
        }
    }

    @Test
    @DisplayName("a prune says again which epoch it is, and ends no transaction by that")
    void openThroughAPrune() throws IOException {
        long txn = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1}, PutOptions.defaults().inTransaction(txn));
        leader.pruneLog();
        replicate();
        leader.commit(txn);
        replicate();
        restartFollower();
        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
        }
    }

    @Test
    @DisplayName("a replica that had to repair its log has what was begun before the damage")
    void committedAfterARepair() throws IOException {
        long txn = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1}, PutOptions.defaults().inTransaction(txn));
        leader.prepare(txn, BRANCH);
        replicate();
        // The follower leads for a moment and writes something nobody else has. Then the first
        // broker does, in a later epoch, from the records they have in common.
        follower.promote("second");
        follower.put(ORDERS, new byte[] {9});
        follower.demote("first");
        leader.demote("second");
        leader.promote("first", follower.epoch());
        long agreed = leader.nextSequence() - 1;
        assertTrue(follower.repairDivergence(leader.epoch(), agreed) > 0);
        leader.commitPrepared(BRANCH);
        replicate();

        try (QueueManager next = failOver()) {
            assertEquals(1, depth(next));
            assertEquals(1, next.get(ORDERS).orElseThrow().body()[0]);
        }
    }

    @Test
    @DisplayName("a branch prepared by a broker that has led since ends as the new leader says")
    void preparedWhileLeading() throws IOException {
        long taken = leader.put(ORDERS, new byte[] {1});
        long txn = leader.beginTransaction();
        leader.acknowledge(ORDERS, leader.get(ORDERS).orElseThrow().id(), txn);
        long put = leader.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(txn));
        leader.prepare(txn, BRANCH);
        replicate();
        swap();

        leader.commitPrepared(BRANCH);
        replicate();
        assertEquals(List.of(), follower.preparedTransactions());
        try (QueueManager next = failOver()) {
            assertEquals(put, next.get(ORDERS).orElseThrow().id());
            assertTrue(next.get(ORDERS).isEmpty(), taken + " was acknowledged");
        }
    }

    @Test
    @DisplayName("and so if that is to roll it back")
    void rolledBackByTheNext() throws IOException {
        long taken = leader.put(ORDERS, new byte[] {1});
        long txn = leader.beginTransaction();
        leader.acknowledge(ORDERS, leader.get(ORDERS).orElseThrow().id(), txn);
        leader.put(ORDERS, new byte[] {2}, PutOptions.defaults().inTransaction(txn).forDelivery(T1));
        leader.prepare(txn, BRANCH);
        replicate();
        swap();

        leader.rollbackPrepared(BRANCH);
        replicate();
        assertEquals(List.of(), follower.preparedTransactions());
        try (QueueManager next = failOver()) {
            Message back = next.get(ORDERS).orElseThrow();
            assertEquals(taken, back.id());
            assertEquals(1, back.redeliveryCount(), "the rollback counted against it here as well");
            assertTrue(next.get(ORDERS).isEmpty());
            assertEquals(0, next.unsettledDeliveryCount());
        }
    }

    @Test
    @DisplayName("a commit that was cut away does not vouch for a branch that has its number")
    void committedUnderTheSameNumber() throws IOException {
        replicate();
        long agreed = follower.nextSequence();
        long mine = leader.beginTransaction();
        leader.put(ORDERS, new byte[] {1}, PutOptions.defaults().inTransaction(mine));
        leader.commit(mine);
        swap();
        assertTrue(follower.repairDivergence(leader.epoch(), agreed) > 0);
        long theirs = leader.beginTransaction();
        assertEquals(mine, theirs, "or this shows nothing");
        leader.put(ORDERS, new byte[] {2},
                PutOptions.defaults().inTransaction(theirs).forDelivery(T1));
        leader.prepare(theirs, BRANCH);
        replicate();

        try (QueueManager next = failOver()) {
            next.put(ORDERS, new byte[] {2}, PutOptions.defaults().forDelivery(T1));
            assertEquals(1, depth(next), "the one in doubt may yet be rolled back, so this is stored");
        }
    }

    /** The leader steps down and the follower takes over from it, both of them still running. */
    private void swap() throws IOException {
        QueueManager was = leader;
        leader.demote("second");
        follower.promote("second");
        leader = follower;
        follower = was;
    }
}
