package com.relaymq.core;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager.PutOptions;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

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

    /** The leader steps down and the follower takes over from it, both of them still running. */
    private void swap() throws IOException {
        QueueManager was = leader;
        leader.demote("second");
        follower.promote("second");
        leader = follower;
        follower = was;
    }
}
