package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.DivergedBeyondRepairException;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.UnsupportedLogFormatException;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Replication at the level that matters: two logs, and whether they say the same thing.
 *
 * <p>No sockets here. A follower is a queue manager that applies another's records, so the
 * properties worth proving — that a replica's log is byte-identical, that a superseded leader is
 * refused, that divergence is repaired by discarding only what one machine has — are properties of
 * the core and are tested as such.
 */
class ReplicationTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path leaderDirectory;

    @TempDir
    Path followerDirectory;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager openLeader() throws IOException {
        return QueueManager.open(leaderDirectory, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.LEADER);
    }

    private QueueManager openFollower() throws IOException {
        return openFollower(followerDirectory);
    }

    private QueueManager openFollower(Path directory) throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), clock,
                ReplicationRole.FOLLOWER);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Ships everything the leader has that the follower does not, as the replication link does.
     *
     * @return how many records moved
     */
    private static int replicate(QueueManager leader, QueueManager follower) throws IOException {
        int moved = 0;
        long from;
        while ((from = follower.nextSequence()) < leader.nextSequence()) {
            List<byte[]> batch = leader.readReplicationRecords(from, 64, 1 << 20);
            if (batch.isEmpty()) {
                break;
            }
            follower.applyReplicated(leader.epoch(), from, batch);
            moved += batch.size();
        }
        return moved;
    }

    private static List<String> drain(QueueManager manager, String queue) throws IOException {
        List<String> bodies = new ArrayList<>();
        Optional<Message> next;
        while ((next = manager.get(queue)).isPresent()) {
            bodies.add(new String(next.get().body(), StandardCharsets.UTF_8));
        }
        return bodies;
    }

    @Test
    @DisplayName("a follower ends up holding the same messages, in the same order")
    void aFollowerCopiesTheLeader() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("one"));
            leader.put(ORDERS, bytes("two"));
            leader.put(ORDERS, bytes("three"));

            replicate(leader, follower);

            assertEquals(leader.nextSequence(), follower.nextSequence());
            assertEquals(3, follower.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(leader.epoch(), follower.epoch());
        }
    }

    @Test
    @DisplayName("a vote that has been given cannot be given to somebody else, whoever asks")
    void aVoteIsNotReplaced() throws IOException {
        try (QueueManager voter = openFollower()) {
            voter.recordVote(4, "one");
            voter.recordVote(4, "one");
            assertThrows(IllegalStateException.class, () -> voter.recordVote(4, "another"));
            assertThrows(IllegalStateException.class, () -> voter.recordVote(4, ""));
            assertEquals("one", voter.votedFor());

            voter.recordVote(5, "another");
            assertEquals("another", voter.votedFor(), "a vote binds its own epoch and only that");
        }
    }

    @Test
    @DisplayName("a replica's log is byte-identical to its leader's")
    void theLogsAreByteIdentical() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 20; i++) {
                leader.put(ORDERS, bytes("message-" + i));
            }
            Message delivered = leader.get(ORDERS).orElseThrow();
            leader.acknowledge(ORDERS, delivered.id());

            replicate(leader, follower);

            // Compared as bytes rather than by behaviour, because "the same messages" is a weaker
            // claim than "the same log", and only the stronger one makes a replica substitutable.
            List<byte[]> fromLeader = leader.readReplicationRecords(0, 1000, 1 << 24);
            List<byte[]> fromFollower = follower.readReplicationRecords(0, 1000, 1 << 24);
            assertEquals(fromLeader.size(), fromFollower.size());
            for (int i = 0; i < fromLeader.size(); i++) {
                org.junit.jupiter.api.Assertions.assertArrayEquals(
                        fromLeader.get(i), fromFollower.get(i), "record " + i + " differs");
            }
        }
    }

    @Test
    @DisplayName("a follower refuses every client operation, and says who to ask instead")
    void aFollowerRefusesClients() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("only on the leader"));
            replicate(leader, follower);

            NotLeaderException refused = assertThrows(NotLeaderException.class,
                    () -> follower.put(ORDERS, bytes("no")));
            assertEquals("leader-1", refused.leaderId(),
                    "a client that is refused has to be told where to go instead");

            assertThrows(NotLeaderException.class, () -> follower.get(ORDERS));
            assertThrows(NotLeaderException.class, () -> follower.acknowledge(ORDERS, 1));
            assertThrows(NotLeaderException.class, follower::beginTransaction);
            assertThrows(NotLeaderException.class,
                    () -> follower.defineQueue(QueueConfig.persistent("OTHER")));
            assertThrows(NotLeaderException.class, () -> follower.purgeQueue(ORDERS));
            assertThrows(NotLeaderException.class, follower::pruneLog);
            assertThrows(NotLeaderException.class,
                    () -> follower.abandonAll(List.of(new QueueManager.Abandonment(ORDERS, 1))));

            // The one exception, and it is deliberate: handing back nothing is not a write. A
            // client disconnecting from a replica holds no leases -- it was never given any -- and
            // the broker's teardown path must not raise on its way out for a batch that is empty.
            assertEquals(0, follower.abandonAll(List.of()),
                    "a teardown with nothing to hand back is not an operation at all");

            // Statistics are served: an operator has to be able to ask a replica how it is doing.
            assertEquals(1, follower.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a superseded leader's records are refused")
    void aStaleEpochIsFenced() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("before the failover"));
            replicate(leader, follower);

            // Somebody else was promoted: the follower learns of epoch 9 and will not go back.
            long at = follower.nextSequence();
            follower.applyReplicated(9, at, List.of());
            assertEquals(9, follower.epoch());

            leader.put(ORDERS, bytes("written by a leader that no longer is one"));
            List<byte[]> stale = leader.readReplicationRecords(at, 64, 1 << 20);
            assertFalse(stale.isEmpty());

            StaleEpochException fenced = assertThrows(StaleEpochException.class,
                    () -> follower.applyReplicated(leader.epoch(), at, stale));
            assertEquals(9, fenced.currentEpoch());
            assertEquals(at, follower.nextSequence(), "nothing from the old leader was applied");
        }
    }

    @Test
    @DisplayName("a batch that does not begin where the log ends is refused")
    void aGapIsRefused() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("one"));
            leader.put(ORDERS, bytes("two"));

            List<byte[]> all = leader.readReplicationRecords(0, 64, 1 << 20);
            // Offered from sequence 1 to a follower whose log is empty: applying it would leave a
            // hole, and a log with a hole in it recovers into the wrong queues without complaint.
            IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                    () -> follower.applyReplicated(leader.epoch(), 1, all));
            assertTrue(refused.getMessage().contains("ends at 0"), refused.getMessage());
            assertEquals(0, follower.nextSequence());
        }
    }

    @Test
    @DisplayName("a record from a newer leader is refused whole, and as a matter of release, not damage")
    void aRecordFromANewerLeaderIsRefused() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            replicate(leader, follower);
            long at = follower.nextSequence();

            leader.put(ORDERS, bytes("one this follower can read"));
            leader.put(ORDERS, bytes("one written by a later release"));
            List<byte[]> batch = new ArrayList<>(leader.readReplicationRecords(at, 64, 1 << 20));
            assertEquals(2, batch.size());
            // What a field added by a later release looks like to this one: the record it knows,
            // and then more. Every change to a record is made this way, so that a newer build
            // reads an older record; this is the other direction.
            byte[] newer = java.util.Arrays.copyOf(batch.get(1), batch.get(1).length + 4);
            batch.set(1, newer);

            UnsupportedLogFormatException refused = assertThrows(
                    UnsupportedLogFormatException.class,
                    () -> follower.applyReplicated(leader.epoch(), at, batch));

            assertTrue(refused.getMessage().contains("upgrade this broker"), refused.getMessage());
            assertEquals(at, follower.nextSequence(),
                    "not even the record it could read: a batch is written whole or not at all");
            assertEquals(0, follower.queueStats(ORDERS).orElseThrow().depth());

            // And it is not stuck. The same position, offered records it can read, carries on.
            follower.applyReplicated(leader.epoch(), at,
                    leader.readReplicationRecords(at, 64, 1 << 20));
            assertEquals(leader.nextSequence(), follower.nextSequence());
        }
    }

    @Test
    @DisplayName("a promoted follower serves the messages its leader never acknowledged")
    void promotionPreservesUnacknowledgedWork() throws IOException {
        QueueManager leader = openLeader();
        leader.beginEpoch("leader-1");
        leader.defineQueue(QueueConfig.persistent(ORDERS));
        leader.put(ORDERS, bytes("one"));
        leader.put(ORDERS, bytes("two"));
        // Delivered but never acknowledged: in flight on the leader when it dies.
        Message inFlight = leader.get(ORDERS).orElseThrow();
        assertEquals("one", new String(inFlight.body(), StandardCharsets.UTF_8));

        QueueManager follower = openFollower();
        replicate(leader, follower);
        leader.stopAbruptly();

        long newEpoch = follower.promote("follower-1");
        assertEquals(2, newEpoch, "promotion begins a new epoch");
        assertEquals(ReplicationRole.LEADER, follower.role());

        // Both messages are available: the leased one was never acknowledged, and a lease is consumer
        // state that was deliberately never logged, so it does not survive its consumer.
        assertEquals(List.of("one", "two"), drain(follower, ORDERS));
        follower.close();
    }

    @Test
    @DisplayName("a transaction the old leader never committed is dropped on promotion")
    void promotionDropsOpenTransactions() throws IOException {
        QueueManager leader = openLeader();
        leader.beginEpoch("leader-1");
        leader.defineQueue(QueueConfig.persistent(ORDERS));
        leader.put(ORDERS, bytes("committed"));
        long txn = leader.beginTransaction();
        leader.put(ORDERS, bytes("staged"), QueueManager.PutOptions.defaults().inTransaction(txn));

        QueueManager follower = openFollower();
        replicate(leader, follower);
        leader.stopAbruptly();

        follower.promote("follower-1");

        assertEquals(List.of("committed"), drain(follower, ORDERS),
                "a staged put with no commit record was never promised to anybody");
        follower.close();
    }

    @Test
    @DisplayName("a promoted follower keeps writing where the log left off")
    void aPromotedFollowerContinuesTheLog() throws IOException {
        QueueManager leader = openLeader();
        leader.beginEpoch("leader-1");
        leader.defineQueue(QueueConfig.persistent(ORDERS));
        leader.put(ORDERS, bytes("before"));

        QueueManager follower = openFollower();
        replicate(leader, follower);
        long sequenceAtFailover = follower.nextSequence();
        leader.stopAbruptly();

        follower.promote("follower-1");
        follower.put(ORDERS, bytes("after"));
        assertTrue(follower.nextSequence() > sequenceAtFailover);
        follower.stopAbruptly();

        // And it all survives a restart of the new leader, which is the point of having written it.
        try (QueueManager restarted = QueueManager.open(followerDirectory,
                WriteAheadLog.Config.durable(), clock, ReplicationRole.LEADER)) {
            assertEquals(List.of("before", "after"), drain(restarted, ORDERS));
            assertEquals(2, restarted.epoch(), "the epoch is recovered from the log");
        }
    }

    @Test
    @DisplayName("divergence is repaired by discarding only what this replica has")
    void divergenceIsRepaired() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("agreed"));
            replicate(leader, follower);
            long agreedThrough = follower.nextSequence();

            // Records this replica took from a leader that was superseded before they reached
            // anybody else. They exist nowhere but here.
            leader.put(ORDERS, bytes("orphan-1"));
            leader.put(ORDERS, bytes("orphan-2"));
            replicate(leader, follower);
            assertEquals(3, follower.queueStats(ORDERS).orElseThrow().depth());

            long held = follower.nextSequence();
            assertThrows(StaleEpochException.class,
                    () -> follower.repairDivergence(follower.epoch() - 1, agreedThrough),
                    "a leader this broker has moved past has no say in what it keeps");
            assertEquals(held, follower.nextSequence());

            long discarded = follower.repairDivergence(follower.epoch(), agreedThrough);

            assertEquals(2, discarded);
            assertEquals(agreedThrough, follower.nextSequence());
            assertEquals(1, follower.queueStats(ORDERS).orElseThrow().depth(),
                    "the orphaned messages went with the records that described them");
        }
    }

    @Test
    @DisplayName("a repaired replica can be caught up again afterwards")
    void aRepairedReplicaResumes() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("agreed"));
            replicate(leader, follower);
            long agreedThrough = follower.nextSequence();

            leader.put(ORDERS, bytes("orphan"));
            replicate(leader, follower);
            follower.repairDivergence(follower.epoch(), agreedThrough);

            // The real leader's own continuation, from the agreed point onwards.
            leader.put(ORDERS, bytes("the real next message"));
            replicate(leader, follower);

            assertEquals(leader.nextSequence(), follower.nextSequence());
            assertEquals(leader.queueStats(ORDERS).orElseThrow().depth(),
                    follower.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a replica whose agreed records were pruned away says it must be rebuilt")
    void divergenceBelowTheLogIsUnrepairable() throws IOException {
        // The state a replica reaches by being promoted, running long enough to prune, and then
        // being demoted: the records it would have to truncate back to are no longer on disk.
        WriteAheadLog.Config small = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0);
        try (QueueManager broker = QueueManager.open(followerDirectory, small, clock,
                ReplicationRole.FOLLOWER)) {

            broker.promote("was-a-follower");
            broker.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 200; i++) {
                broker.put(ORDERS, bytes("message-" + i));
                Message delivered = broker.get(ORDERS).orElseThrow();
                broker.acknowledge(ORDERS, delivered.id());
            }
            assertTrue(broker.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");

            broker.demote("the-other-leader");

            DivergedBeyondRepairException unrepairable = assertThrows(
                    DivergedBeyondRepairException.class, () -> broker.repairDivergence(broker.epoch(), 0));
            assertTrue(unrepairable.getMessage().contains("rebuilt"),
                    "the message has to say what the operator must actually do: "
                            + unrepairable.getMessage());
            assertTrue(unrepairable.getMessage().contains("pruned"),
                    "and why it cannot be repaired: " + unrepairable.getMessage());
        }
    }

    @Test
    @DisplayName("replication is a no-op when the follower is already caught up")
    void catchingUpWhenCaughtUpDoesNothing() throws IOException {
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            leader.put(ORDERS, bytes("one"));
            replicate(leader, follower);

            assertEquals(0, replicate(leader, follower));
            assertEquals(leader.nextSequence(), follower.nextSequence());
        }
    }

    @Test
    @DisplayName("a follower catches up across several segments at once")
    void aFollowerCatchesUpAcrossSegments() throws IOException {
        WriteAheadLog.Config small = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0);
        try (QueueManager leader = QueueManager.open(leaderDirectory, small, clock,
                     ReplicationRole.LEADER);
             QueueManager follower = QueueManager.open(followerDirectory, small, clock,
                     ReplicationRole.FOLLOWER)) {

            leader.beginEpoch("leader-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 200; i++) {
                leader.put(ORDERS, bytes("message-" + i));
            }
            assertTrue(leader.logStats().segments() > 3,
                    "the test needs several segments, got " + leader.logStats().segments());

            // A replica starting from nothing, as a newly added one does.
            replicate(leader, follower);

            assertEquals(leader.nextSequence(), follower.nextSequence());
            assertEquals(200, follower.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    // ----------------------------------------------------------------------------------------
    // The membership, which travels as a record like everything else
    // ----------------------------------------------------------------------------------------

    private static Membership cluster(String... ids) {
        List<Membership.Member> members = new ArrayList<>();
        int port = 7001;
        for (String id : ids) {
            members.add(new Membership.Member(id, "127.0.0.1", port++));
        }
        return Membership.of(members);
    }

    @Test
    @DisplayName("a follower learns the membership from the log, not from its configuration")
    void aFollowerLearnsTheMembershipFromTheLog() throws IOException {
        Membership three = cluster("broker-1", "broker-2", "broker-3");
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("broker-1");
            leader.changeMembership(three);
            assertEquals(Membership.NONE, follower.membership(),
                    "it has been told nothing yet, which is the state a joining broker starts in");

            replicate(leader, follower);
            assertEquals(three, follower.membership(),
                    "which is the whole milestone: a broker that was never configured with the "
                            + "cluster list ends up holding it, so adding a broker is one command "
                            + "rather than an edit on every machine");
        }
    }

    @Test
    @DisplayName("a joint configuration arrives as a joint configuration")
    void aJointConfigurationArrivesAsOne() throws IOException {
        Membership three = cluster("broker-1", "broker-2", "broker-3");
        try (QueueManager leader = openLeader(); QueueManager follower = openFollower()) {
            leader.beginEpoch("broker-1");
            leader.changeMembership(three);
            leader.changeMembership(three.jointWith(three.with(
                    new Membership.Member("broker-4", "127.0.0.1", 7004))));

            replicate(leader, follower);
            assertTrue(follower.membership().isJoint(),
                    "a follower that read a joint configuration as a settled one would stop "
                            + "requiring the old majority, which is the one thing the joint step "
                            + "exists to keep requiring");
            assertEquals(3, follower.membership().previous().size());
            assertEquals(4, follower.membership().current().size());
        }
    }

    @Test
    @DisplayName("the membership survives a restart that replays the record")
    void theMembershipSurvivesARestart() throws IOException {
        Membership three = cluster("broker-1", "broker-2", "broker-3");
        try (QueueManager leader = openLeader()) {
            leader.beginEpoch("broker-1");
            leader.changeMembership(three);
        }
        try (QueueManager reopened = openLeader()) {
            assertEquals(three, reopened.membership());
        }
    }

    @Test
    @DisplayName("the membership survives a prune that deletes the record that carried it")
    void theMembershipSurvivesAPruneThatDeletesItsRecord() throws IOException {
        // The reason the consensus file mirrors it. Pruning deletes whole segments, and the record
        // saying who is in the cluster is as deletable as any other; a broker that pruned past it
        // and restarted would come back not knowing whom to count, which is a cluster that cannot
        // elect anybody. Raft puts the configuration in its snapshots for exactly this reason.
        Membership three = cluster("broker-1", "broker-2", "broker-3");
        try (QueueManager leader = openLeader()) {
            leader.beginEpoch("broker-1");
            leader.changeMembership(three);
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 200; i++) {
                leader.put(ORDERS, bytes("message " + i));
            }
            // Taken and acknowledged, so nothing pins the early records and the prune has work
            // to do: an unacknowledged message holds every segment from its own onwards.
            Optional<Message> next;
            int acknowledged = 0;
            while ((next = leader.get(ORDERS)).isPresent()) {
                leader.acknowledge(ORDERS, next.get().id());
                acknowledged++;
            }
            assertEquals(200, acknowledged);
        }
        try (QueueManager reopened = openLeader()) {
            assertEquals(three, reopened.membership(), "before the prune");
            reopened.pruneLog();
            assertEquals(three, reopened.membership(), "after the prune");
        }
        try (QueueManager afterRestart = openLeader()) {
            assertEquals(three, afterRestart.membership(),
                    "and after a restart that can no longer read the record");
        }
    }

    @Test
    @DisplayName("a follower refuses to change the membership")
    void aFollowerRefusesToChangeTheMembership() throws IOException {
        try (QueueManager follower = openFollower()) {
            assertThrows(NotLeaderException.class,
                    () -> follower.changeMembership(cluster("broker-1", "broker-2")));
        }
    }

    @Test
    @DisplayName("a configured membership is adopted once and then never again")
    void aConfiguredMembershipIsAdoptedOnce() throws IOException {
        Membership configured = cluster("broker-1", "broker-2", "broker-3");
        Membership changed = configured.with(new Membership.Member("broker-4", "127.0.0.1", 7004));
        try (QueueManager leader = openLeader()) {
            assertTrue(leader.bootstrapMembership(configured), "nothing in the log yet");
            assertFalse(leader.bootstrapMembership(changed),
                    "a second bootstrap is refused, because the log now says who is in the cluster "
                            + "and a configuration file must not be able to overrule it");
            assertEquals(configured, leader.membership());

            leader.beginEpoch("broker-1");
            leader.changeMembership(changed);
            assertFalse(leader.bootstrapMembership(configured),
                    "and editing the file after a real change still changes nothing");
            assertEquals(changed, leader.membership());
        }
    }

}
