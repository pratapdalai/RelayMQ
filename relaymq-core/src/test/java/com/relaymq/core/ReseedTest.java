package com.relaymq.core;

import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reseeding: what a replica does when no records the leader still holds would catch it up.
 *
 * <p>The situation is ordinary. A replica goes down, the leader prunes past it, and the records that
 * would bridge the gap no longer exist. Until this worked, that replica was finished — an operator
 * had to stop it, empty its data directory and copy the leader's by hand, and the README said so in
 * three places. The claim these tests make is that the broker does it itself, without stopping, and
 * ends up holding exactly what the leader holds.
 *
 * <p>The argument underneath is that a pruned log is already a snapshot: pruning re-states the
 * epoch, the membership and the queue definitions into a fresh segment before it deletes anything,
 * so what survives describes the whole world and can simply be replayed. No snapshot format, no
 * installer, no second way of rebuilding state.
 */
class ReseedTest {

    private static final String ORDERS = "ORDERS";

    /** Small enough that a few hundred messages make several segments, so a prune has work to do. */
    private static final WriteAheadLog.Config SMALL =
            new WriteAheadLog.Config(SyncPolicy.ALWAYS, 512, 0);

    @TempDir
    Path leaderDirectory;

    @TempDir
    Path followerDirectory;

    private final MutableClock clock = MutableClock.startingAt(1_700_000_000_000L);

    private QueueManager open(Path directory, ReplicationRole role) throws IOException {
        return QueueManager.open(directory, SMALL, clock, role);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Ships whatever the leader can, and reseeds the follower when it cannot ship anything. */
    private static int catchUp(QueueManager leader, QueueManager follower) throws IOException {
        int moved = 0;
        while (follower.nextSequence() < leader.nextSequence()) {
            long from = follower.nextSequence();
            long oldest = leader.oldestSequence();
            if (from < oldest) {
                // Exactly what the leader answers a fetch with, and what the follower does about it.
                follower.reseedFrom(leader.epoch(), oldest, leader.epochAt(oldest));
                continue;
            }
            List<byte[]> batch = leader.readReplicationRecords(from, 64, 1 << 20);
            if (batch.isEmpty()) {
                break;
            }
            follower.applyReplicated(leader.epoch(), from, batch);
            moved += batch.size();
        }
        return moved;
    }

    /** A leader with several segments' worth of dead records pruned away. */
    private QueueManager prunedLeader(int messages) throws IOException {
        QueueManager leader = open(leaderDirectory, ReplicationRole.LEADER);
        leader.beginEpoch("leader-1");
        leader.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < messages; i++) {
            leader.put(ORDERS, bytes("dead-" + i));
            Message delivered = leader.get(ORDERS).orElseThrow();
            leader.acknowledge(ORDERS, delivered.id());
        }
        assertTrue(leader.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");
        assertTrue(leader.oldestSequence() > 0, "and a log that no longer starts at zero");
        return leader;
    }

    @Test
    @DisplayName("a replica pruned past catches itself up instead of needing an operator")
    void aReplicaPrunedPastCatchesItselfUp() throws IOException {
        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            // Live messages, written after the prune, which is what the follower must end up with.
            leader.put(ORDERS, bytes("live-one"));
            leader.put(ORDERS, bytes("live-two"));

            assertEquals(0, follower.nextSequence(), "the follower starts with nothing");
            catchUp(leader, follower);

            assertEquals(leader.nextSequence(), follower.nextSequence(),
                    "the follower ends where the leader ends, under the leader's own numbering");
            assertEquals(leader.oldestSequence(), follower.oldestSequence(),
                    "and begins where the leader begins");
            assertEquals(2, follower.queueStats(ORDERS).orElseThrow().depth(),
                    "with the live messages and none of the acknowledged ones");
        }
    }

    @Test
    @DisplayName("a reseeded replica holds the message bodies, not just the bookkeeping")
    void aReseededReplicaHoldsTheBodies() throws IOException {
        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            leader.put(ORDERS, bytes("the-body-that-matters"));
            catchUp(leader, follower);

            // Promoted so it can serve, which is the only reason a replica is kept at all.
            follower.promote("was-a-follower");
            Message delivered = follower.get(ORDERS).orElseThrow();
            assertEquals("the-body-that-matters",
                    new String(delivered.body(), StandardCharsets.UTF_8),
                    "a replica that cannot hand over the body is not a replica");
        }
    }

    @Test
    @DisplayName("reseeding discards what the replica had and renumbers its log to the leader's base")
    void reseedingDiscardsAndRenumbers() throws IOException {
        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            // A follower with a history of its own: records under sequences the leader has deleted.
            follower.promote("briefly-the-leader");
            follower.defineQueue(QueueConfig.persistent("STALE"));
            follower.put("STALE", bytes("written-by-nobody"));
            follower.demote("leader-1");
            long had = follower.nextSequence();
            assertTrue(had > 0, "the follower has to have something to lose");

            long base = leader.oldestSequence();
            long discarded = follower.reseedFrom(leader.epoch(), base, leader.epochAt(base));

            assertEquals(had, discarded, "every record it held was discarded");
            assertEquals(base, follower.nextSequence(), "and the log begins again at the base");
            assertEquals(base, follower.oldestSequence());
            assertTrue(follower.queueStats("STALE").isEmpty(),
                    "the queue it invented is gone with the records that defined it");
        }
    }

    @Test
    @DisplayName("a superseded leadership cannot talk a replica into wiping itself")
    void aSupersededLeadershipCannotReseedAnybody() throws IOException {
        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            catchUp(leader, follower);
            long was = follower.nextSequence();

            // The follower has moved on to a later leadership; the old one is still talking.
            follower.recordVote(leader.epoch() + 4, "somebody-else");

            StaleEpochException stale = assertThrows(StaleEpochException.class,
                    () -> follower.reseedFrom(leader.epoch(), leader.oldestSequence(), 1));
            assertEquals(leader.epoch(), stale.offeredEpoch());
            assertEquals(was, follower.nextSequence(),
                    "nothing was discarded: this is the one instruction a stale leader must not win");
        }
    }

    @Test
    @DisplayName("a leader does not discard its own log on anybody's say-so")
    void aLeaderDoesNotReseedItself() throws IOException {
        try (QueueManager leader = prunedLeader(50)) {
            IllegalStateException refused = assertThrows(IllegalStateException.class,
                    () -> leader.reseedFrom(leader.epoch() + 1, 0, 1));
            assertTrue(refused.getMessage().contains("demote"),
                    "and says what would have to happen first: " + refused.getMessage());
        }
    }

    @Test
    @DisplayName("an epoch floor of zero is refused, because zero means nobody knows")
    void anUnknownBaseEpochIsRefused() throws IOException {
        try (QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {
            IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                    () -> follower.reseedFrom(3, 100, 0));
            assertTrue(refused.getMessage().contains("real epoch"), refused.getMessage());
            assertEquals(0, follower.nextSequence(), "and nothing happened");
        }
    }

    @Test
    @DisplayName("a base epoch later than the leadership asking is refused")
    void aBaseEpochFromTheFutureIsRefused() throws IOException {
        try (QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {
            // A leader of epoch 3 cannot have records from epoch 4; something is badly wrong, and a
            // floor written from it would be the answer to every agreement check for ever.
            assertThrows(IllegalArgumentException.class, () -> follower.reseedFrom(3, 100, 4));
        }
    }

    @Test
    @DisplayName("the epoch floor a reseed wrote survives a restart")
    void theFloorSurvivesARestart() throws IOException {
        long base;
        long baseEpoch;
        try (QueueManager leader = prunedLeader(200)) {
            base = leader.oldestSequence();
            baseEpoch = leader.epochAt(base);
            try (QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {
                follower.reseedFrom(leader.epoch(), base, baseEpoch);
            }
        }
        try (QueueManager restarted = open(followerDirectory, ReplicationRole.FOLLOWER)) {
            assertEquals(base, restarted.nextSequence(), "it comes back renumbered");
            assertEquals(baseEpoch, restarted.epochAt(base),
                    "and still able to date the position its log begins at, which is the whole "
                            + "reason the floor is written before the deletion rather than after");
        }
    }

    @Test
    @DisplayName("a broker pruned with nothing in its log since a reseed says the epoch it is in itself")
    void prunedWithNothingInItsLog() throws IOException {
        try (QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {
            follower.reseedFrom(5, 100, 3);
        }
        // Started by itself before it had been sent anything.
        try (QueueManager alone = open(followerDirectory, ReplicationRole.LEADER)) {
            assertEquals(100, alone.nextSequence());
            alone.pruneLog();
        }
        try (QueueManager again = open(followerDirectory, ReplicationRole.FOLLOWER)) {
            assertEquals(5, again.lastEpoch(),
                    "the floor is about records it does not have, and this one is its own");
        }
    }

    @Test
    @DisplayName("a reseed leaves the broker able to be checked against the leader again")
    void aReseededBrokerAgreesWithTheLeader() throws IOException {
        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            leader.put(ORDERS, bytes("live"));
            catchUp(leader, follower);

            // The agreement check the leader makes before shipping anything: the follower states the
            // epoch of its last record and the leader either recognises the position or does not.
            long at = follower.nextSequence();
            assertEquals(at, leader.reconcile(at, follower.lastEpoch(), "", true).resumeFrom(),
                    "a reseeded follower is a follower the leader can go on serving");
        }
    }

    @Test
    @DisplayName("pruning re-states the membership, so a reseeded broker learns who the cluster is")
    void pruningRestatesTheMembership() throws IOException {
        Membership cluster = Membership.of(List.of(
                new Membership.Member("broker-1", "127.0.0.1", 5672),
                new Membership.Member("broker-2", "127.0.0.1", 5673),
                new Membership.Member("broker-3", "127.0.0.1", 5674)));

        try (QueueManager leader = open(leaderDirectory, ReplicationRole.LEADER);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            leader.beginEpoch("broker-1");
            assertTrue(leader.bootstrapMembership(cluster));
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 200; i++) {
                leader.put(ORDERS, bytes("dead-" + i));
                Message delivered = leader.get(ORDERS).orElseThrow();
                leader.acknowledge(ORDERS, delivered.id());
            }
            assertTrue(leader.pruneLog().segmentsRemoved() > 0, "the test needs a real prune");

            catchUp(leader, follower);

            assertEquals(cluster, follower.membership(),
                    "a broker rebuilt from a pruned log that does not say who the cluster is cannot "
                            + "vote, and a cluster one vote short of its majority is a cluster that "
                            + "cannot elect anybody");
        }
    }

    @Test
    @DisplayName("a reseed keeps the membership it already believed in")
    void aReseedKeepsTheMembershipItHad() throws IOException {
        Membership cluster = Membership.of(List.of(
                new Membership.Member("broker-1", "127.0.0.1", 5672),
                new Membership.Member("broker-2", "127.0.0.1", 5673)));

        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            assertTrue(follower.bootstrapMembership(cluster));
            long base = leader.oldestSequence();
            follower.reseedFrom(leader.epoch(), base, leader.epochAt(base));

            assertEquals(cluster, follower.membership(),
                    "dropping it would stop this broker voting in the election the cluster may need "
                            + "while it is catching up; the leader re-states it shortly anyway");
        }
    }

    @Test
    @DisplayName("reseeding an already-empty broker is harmless")
    void reseedingAnEmptyBrokerDiscardsNothing() throws IOException {
        try (QueueManager leader = prunedLeader(200);
             QueueManager follower = open(followerDirectory, ReplicationRole.FOLLOWER)) {

            long base = leader.oldestSequence();
            assertEquals(0, follower.reseedFrom(leader.epoch(), base, leader.epochAt(base)),
                    "a broker that held nothing lost nothing");
            assertEquals(base, follower.nextSequence(), "but it is renumbered all the same, which is "
                    + "the point for a broker joining a cluster that has already pruned");
            assertFalse(follower.queueStats(ORDERS).isPresent());
        }
    }

    // ----------------------------------------------------------------------------------------
    // The log operation underneath, tested directly
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("resetting the log empties it and numbers the next record from the base")
    void resetToEmptiesAndRenumbers() throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(leaderDirectory.resolve("wal"), SMALL)) {
            log.recover((location, record) -> { });
            for (int i = 0; i < 50; i++) {
                log.append(new LogRecord.EpochBegin(1, "Q" + i));
            }
            assertTrue(log.segmentCount() > 1, "the test needs more than one segment to delete");

            assertEquals(50, log.resetTo(900));

            assertEquals(900, log.nextSequence());
            assertEquals(900, log.oldestSequence());
            assertEquals(1, log.segmentCount(), "every old segment is gone and one fresh one is open");
            assertEquals(900, log.append(new LogRecord.EpochBegin(1, "AFTER")),
                    "and the first record written afterwards takes the base itself");
        }
    }

    @Test
    @DisplayName("a reset log recovers as an empty log that begins above zero")
    void aResetLogRecoversAtItsBase() throws IOException {
        Path directory = leaderDirectory.resolve("wal");
        try (WriteAheadLog log = WriteAheadLog.open(directory, SMALL)) {
            log.recover((location, record) -> { });
            log.append(new LogRecord.EpochBegin(1, "GONE"));
            log.resetTo(900);
            // Stopped as a crash would, because what is being tested is the state on the disk.
            log.closeAbruptly();
        }
        try (WriteAheadLog reopened = WriteAheadLog.open(directory, SMALL)) {
            List<Long> replayed = new ArrayList<>();
            assertEquals(0, reopened.recover((location, record) -> replayed.add(location.sequence())));
            assertTrue(replayed.isEmpty(), "nothing survived the reset");
            assertEquals(900, reopened.nextSequence(),
                    "and the log still knows where it begins, from the one file it left behind");
        }
    }

    @Test
    @DisplayName("a reset log does not claim the records it just deleted were forced")
    void resetToLowersTheForcedMark() throws IOException {
        // A mutation survived the first campaign by leaving the forced mark where it was, which is
        // above the new base. The log would then answer "already durable" for a position nothing has
        // been written to yet -- and on a follower that is how a write concern gets satisfied by
        // records no disk has promised to keep. The mark moves down as well as up, for the reason
        // truncation moves it down: a log that has just become shorter must not vouch for what is
        // past its end.
        try (WriteAheadLog log = WriteAheadLog.open(leaderDirectory.resolve("wal"), SMALL)) {
            log.recover((location, record) -> { });
            for (int i = 0; i < 20; i++) {
                log.append(new LogRecord.EpochBegin(1, "forced-" + i));
            }
            log.sync();
            assertTrue(log.isDurable(0), "the records written so far are on the disk");

            log.resetTo(900);

            assertFalse(log.isDurable(900),
                    "nothing has been written at the new base, so nothing there is durable");
            assertTrue(log.isFullyForced(),
                    "an empty log is fully forced all the same: there is nothing in it to force");
        }
    }

    @Test
    @DisplayName("a negative base is refused rather than written")
    void resetToRefusesANegativeBase() throws IOException {
        try (WriteAheadLog log = WriteAheadLog.open(leaderDirectory.resolve("wal"), SMALL)) {
            log.recover((location, record) -> { });
            log.append(new LogRecord.EpochBegin(1, "KEEP"));

            assertThrows(IllegalArgumentException.class, () -> log.resetTo(-1));
            assertEquals(1, log.nextSequence(), "and the log was not touched");
        }
    }

    // ----------------------------------------------------------------------------------------
    // The agreement check at a log's own base
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a replica that reseeded is not reseeded again, over and over")
    void aReseededReplicaIsNotSentBackAgain() throws IOException {
        // Found by the cluster test rather than by this one: reseeding worked, the replica renumbered
        // itself to the leader's base, and then both of them sat there. The leader could not date the
        // record below its own base -- the records that said are precisely the ones it pruned -- so it
        // treated the replica's first fetch as a disagreement and sent it back to the base it had just
        // arrived at. A loop with no exit, and nothing in this file caught it.
        try (QueueManager leader = prunedLeader(200)) {
            long base = leader.oldestSequence();

            assertEquals(base, leader.reconcile(base, 0, "", true).resumeFrom(),
                    "a replica holding nothing below the base agrees with a leader holding nothing "
                            + "below the base: there is nothing there for them to disagree about");
        }
    }

    @Test
    @DisplayName("a replica that does hold records below the base is still sent back")
    void aReplicaWithAHistoryBelowTheBaseIsReseeded() throws IOException {
        try (QueueManager leader = prunedLeader(200)) {
            long base = leader.oldestSequence();

            // A real epoch in the claim means the replica can date what it holds below the base, so
            // it holds something there -- a prefix this leader cannot check and therefore must not
            // accept. The vacuous-agreement rule applies only to a replica claiming nothing.
            assertEquals(-1, leader.reconcile(base, 1, "", true).resumeFrom(),
                    "a prefix neither side can check has to be discarded, not assumed");
        }
    }

    @Test
    @DisplayName("agreement is still refused below the base, where neither log can speak")
    void aPositionBelowTheBaseIsStillRefused() throws IOException {
        try (QueueManager leader = prunedLeader(200)) {
            long base = leader.oldestSequence();
            assertEquals(-1, leader.reconcile(base - 1, 0, "", true).resumeFrom(),
                    "the vacuous rule covers the base itself and nothing below it");
        }
    }
}
