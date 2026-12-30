package com.relaymq.server.replication;

import com.relaymq.core.BrokenLog;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.LaterLogFormat;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;
import com.relaymq.server.LogLines;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.TestPorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A follower whose peer answers in ways a peer built from this tree does not.
 *
 * <p>Older than this broker, newer than it, or leading an epoch that is over. The follower is real,
 * its log is real, and it is one of a cluster of two; only the other member is a script.
 */
class FollowerTest {

    private static final String ORDERS = "ORDERS";
    private static final Response CONNECTED = new Response.Connected(Protocol.VERSION, "scripted");

    @TempDir
    Path tempDir;

    private final int leaderPort = TestPorts.next();
    private ScriptedBroker leader;
    private QueueManager manager;
    private ReplicationService replication;

    @AfterEach
    void stop() throws IOException {
        if (replication != null) {
            replication.close();
        }
        if (leader != null) {
            leader.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    // ----------------------------------------------------------------------------------------

    private void follow(QueueManager follower, Function<Command, Object> script) throws IOException {
        follow(follower, Duration.ofMillis(400), script);
    }

    /** A broker nobody fetches from leads for twice this long, once it is elected. */
    private void follow(QueueManager follower, Duration electionTimeout,
                        Function<Command, Object> script) throws IOException {
        manager = follower;
        leader = new ScriptedBroker(leaderPort, script);
        ReplicationConfig config = ReplicationConfig.cluster("follower", List.of(
                        new ReplicationConfig.Peer("leader", "127.0.0.1", leaderPort),
                        new ReplicationConfig.Peer("follower", "127.0.0.1", TestPorts.next())))
                .withElectionTimeout(electionTimeout)
                .withFetchWait(Duration.ofMillis(20))
                .withRetryDelay(Duration.ofMillis(20));
        replication = new ReplicationService(config, manager, VersionRange.SPOKEN);
        replication.start();
    }

    private QueueManager emptyFollower() throws IOException {
        return QueueManager.open(tempDir.resolve("follower"), WriteAheadLog.Config.durable(),
                Clock.systemUTC(), ReplicationRole.FOLLOWER);
    }

    private static Response nothingNew(Command.FetchRecords fetch, long epoch) {
        return new Response.Records(epoch, fetch.fromSequence(), fetch.fromSequence(), List.of());
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("waited 20 seconds for " + what);
            }
            Thread.sleep(5);
        }
    }

    private static List<Integer> batches(List<Command.FetchRecords> fetches) {
        return fetches.stream().map(Command.FetchRecords::maxRecords).toList();
    }

    /** The epoch a voter is in as it answers: the one it votes in, or for a pre-vote its own. */
    private static long epochWhenAsked(Command.RequestVote request) {
        return request.preVote() ? request.epoch() - 1 : request.epoch();
    }

    private static LogLines log() {
        return new LogLines(ConsensusNode.class.getName());
    }

    // ----------------------------------------------------------------------------------------
    // A leader whose epoch is over
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a superseded leader cannot make a follower discard what its successor wrote")
    void aSupersededLeaderDiscardsNothing() throws Exception {
        Path directory = tempDir.resolve("follower");
        try (QueueManager before = QueueManager.open(directory, WriteAheadLog.Config.durable(),
                Clock.systemUTC(), ReplicationRole.FOLLOWER)) {
            before.promote("leader");
            before.defineQueue(QueueConfig.persistent(ORDERS));
            before.put(ORDERS, "in the first epoch".getBytes(StandardCharsets.UTF_8));
            before.demote("");
            before.promote("successor");
            before.put(ORDERS, "acknowledged in the second".getBytes(StandardCharsets.UTF_8));
        }
        QueueManager follower = emptyFollower();
        long held = follower.epoch();
        long end = follower.nextSequence();

        // Every answer a leader gives, in turn, and the heartbeat most of all: a follower that took
        // no records and went on counting this as hearing from its leader would follow nobody.
        List<Response> answers = List.of(
                new Response.LogMismatch(held - 1, 0, end + 5, false),
                new Response.Reseed(held - 1, end + 10, 1, end + 20),
                new Response.Records(held - 1, end, end, List.of()),
                new Response.Records(held - 1, end, end + 1, List.of(new byte[] {1})));
        AtomicInteger turn = new AtomicInteger();
        try (LogLines log = log()) {
            follow(follower, command -> switch (command) {
                case Command.Connect c -> CONNECTED;
                case Command.FetchRecords f -> answers.get(turn.get());
                case Command.RequestVote v ->
                        new Response.Vote(held - 1, false, "leader", "not up to date", 1);
                default -> ScriptedBroker.SILENCE;
            });

            for (Response answer : answers) {
                // Standing is what a follower does that has heard from no leader, which is what an
                // answer from the wrong epoch has to count as.
                int stood = leader.received(Command.RequestVote.class).size();
                await("the follower to stand after " + answer.getClass().getSimpleName(),
                        () -> leader.received(Command.RequestVote.class).size() > stood + 1);
                assertEquals(end, follower.nextSequence(), "nothing may be discarded");
                assertEquals(2, follower.queueStats(ORDERS).orElseThrow().depth());
                turn.incrementAndGet();
                if (turn.get() == answers.size()) {
                    turn.set(0);
                }
            }
            assertEquals(1, log.with("WARNING", "leads epoch " + (held - 1)).size(), log.toString());
        }
        assertTrue(leader.received(Command.FetchRecords.class).stream()
                .allMatch(fetch -> fetch.epoch() == held), "each fetch says what would change its mind");
    }

    @Test
    @DisplayName("a follower whose disk refused a batch does not say that it holds it, nor stand")
    void aFollowerThatCannotWriteFallsSilent() throws Exception {
        List<byte[]> records;
        long epoch;
        try (QueueManager other = QueueManager.open(tempDir.resolve("leader"))) {
            epoch = other.beginEpoch("leader");
            other.defineQueue(QueueConfig.persistent(ORDERS));
            records = other.readReplicationRecords(0, 10, 1 << 20);
        }
        AtomicBoolean send = new AtomicBoolean();
        QueueManager follower = emptyFollower();
        long start = follower.nextSequence();
        follow(follower, command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f when send.get() && f.fromSequence() == start ->
                    new Response.Records(epoch, start, start + records.size(), records);
            case Command.FetchRecords f -> nothingNew(f, epoch);
            default -> new Response.Vote(epoch, true, "leader", "", 1);
        });
        await("the follower", () -> !leader.received(Command.FetchRecords.class).isEmpty());
        BrokenLog.under(follower);
        send.set(true);
        await("the batch to be refused", follower::logHasFailed);
        assertEquals(start + records.size(), follower.nextSequence(),
                "it was logged before it was refused, which is why this can go wrong");

        // Many retries, and more than long enough to stand for election.
        Thread.sleep(1_500);
        assertTrue(leader.received(Command.FetchRecords.class).stream()
                        .allMatch(fetch -> fetch.fromSequence() == start),
                "asking for the next record is saying that it has this one");
        assertEquals(List.of(), leader.received(Command.RequestVote.class));
    }

    @Test
    @DisplayName("told to discard an epoch, a follower discards the whole of it and nothing before")
    void discardsTheEpochItIsToldTo() throws Exception {
        Path directory = tempDir.resolve("follower");
        long shared;
        try (QueueManager before = QueueManager.open(directory, WriteAheadLog.Config.durable(),
                Clock.systemUTC(), ReplicationRole.FOLLOWER)) {
            before.promote("leader");
            before.defineQueue(QueueConfig.persistent(ORDERS));
            before.put(ORDERS, "on both".getBytes(StandardCharsets.UTF_8));
            shared = before.nextSequence();
            before.demote("");
            before.promote("follower");
            for (int i = 0; i < 5; i++) {
                before.put(ORDERS, "seen by nobody".getBytes(StandardCharsets.UTF_8));
            }
        }
        QueueManager follower = emptyFollower();
        long epoch = follower.epoch() + 1;
        long end = follower.nextSequence();
        follow(follower, command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f when f.fromSequence() > shared ->
                    new Response.LogMismatch(epoch, f.fromSequence() - 1, shared + 50, true);
            case Command.FetchRecords f -> nothingNew(f, epoch);
            default -> new Response.Vote(epoch, false, "leader", "leading", 1);
        });

        await("a second fetch", () -> leader.received(Command.FetchRecords.class).size() >= 2);
        List<Command.FetchRecords> fetches = leader.received(Command.FetchRecords.class);
        assertEquals(end, fetches.get(0).fromSequence());
        assertEquals("follower", fetches.get(0).lastLeader(), "who led it, in case two brokers did");
        assertEquals(shared, fetches.get(1).fromSequence(), "in one step and not a record at a time");
        assertEquals("leader", fetches.get(1).lastLeader());
        assertEquals(1, follower.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("hearing of a later epoch does not move a follower into it")
    void anEpochHeardOfIsNotAdopted() throws Exception {
        QueueManager follower = emptyFollower();
        AtomicInteger asked = new AtomicInteger();

        // The peer that was in a later epoch all by itself, answering a pre-vote; and then a leader
        // of an earlier one, which is alive after all.
        follow(follower, command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> asked.get() < 2
                    ? new Response.Error(ErrorCode.NOT_LEADER, "no leader") : nothingNew(f, 1);
            case Command.RequestVote v -> {
                asked.incrementAndGet();
                yield new Response.Vote(v.epoch() + 4, false, "leader", "already past it", 1);
            }
            default -> ScriptedBroker.SILENCE;
        });

        await("two attempts", () -> asked.get() >= 2);
        int before = leader.received(Command.FetchRecords.class).size();
        await("the leader to be followed",
                () -> leader.received(Command.FetchRecords.class).size() >= before + 10);
        List<Long> contested = leader.received(Command.RequestVote.class).stream()
                .map(Command.RequestVote::epoch).toList();
        assertEquals(contested.get(0) + 5, contested.get(1), "the epoch after the one it was told of");
        assertTrue(leader.received(Command.RequestVote.class).stream()
                .allMatch(Command.RequestVote::preVote), "and nobody was asked to vote for it");
        assertTrue(follower.epoch() <= 1, "in epoch " + follower.epoch()
                + ", and so deaf to a leader of epoch 1");
    }

    // ----------------------------------------------------------------------------------------
    // One vote
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a vote given while asking for a pre-vote is not taken back")
    void aVoteGivenMeanwhileStands() throws Exception {
        QueueManager follower = emptyFollower();
        AtomicInteger given = new AtomicInteger();
        List<Response.Vote> answers = new java.util.concurrent.CopyOnWriteArrayList<>();
        LogLines log = log();

        follow(follower, command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
            case Command.RequestVote v when v.preVote() && given.getAndIncrement() == 0 -> {
                // The other broker is standing too, was quicker, and asks for this one's vote while
                // this one is still waiting to hear whether it might stand.
                answers.add(voteFor(v.epoch()));
                yield new Response.Vote(0, true, "leader", "", 1);
            }
            case Command.RequestVote v -> new Response.Vote(0, false, "leader", "no", 1);
            default -> ScriptedBroker.SILENCE;
        });

        await("a second pre-vote", () -> given.get() >= 2);
        assertTrue(answers.get(0).granted(), answers.toString());
        long epoch = leader.received(Command.RequestVote.class).get(0).epoch();
        assertTrue(leader.received(Command.RequestVote.class).stream().allMatch(
                Command.RequestVote::preVote), "it had no vote left to ask for others with");
        assertEquals(epoch, manager.epoch());
        assertEquals("leader", manager.votedFor(), "in epoch " + epoch);
        log.close();
        assertEquals(List.of(), log.with("SEVERE"), "and this is no failure");
    }

    @Test
    @DisplayName("an election won after the broker moved on elects nobody")
    void anElectionOvertakenIsNotWon() throws Exception {
        QueueManager follower = emptyFollower();
        AtomicInteger real = new AtomicInteger();
        try (LogLines log = log()) {
            follow(follower, command -> switch (command) {
                case Command.Connect c -> CONNECTED;
                case Command.FetchRecords f -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
                case Command.RequestVote v when !v.preVote() && real.getAndIncrement() == 0 -> {
                    assertTrue(voteFor(v.epoch() + 1).granted());
                    yield new Response.Vote(v.epoch(), true, "leader", "", 1);
                }
                case Command.RequestVote v -> new Response.Vote(0, v.preVote(), "leader", "no", 1);
                default -> ScriptedBroker.SILENCE;
            });

            await("a second election", () -> real.get() >= 2);
            assertEquals(ReplicationRole.FOLLOWER, manager.role());
            assertEquals(List.of(), log.with("elected leader"), log.toString());
            assertEquals(List.of(), log.with("SEVERE"), log.toString());
        }
    }

    @Test
    @DisplayName("a vote for a broker that is then gone does not stop a follower asking the others")
    void aVoteForABrokerThatIsGoneIsNotWaitedOn() throws Exception {
        manager = emptyFollower();
        leader = new ScriptedBroker(leaderPort, command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> nothingNew(f, manager.epoch());
            case Command.RequestVote v -> new Response.Vote(0, false, "leader", "no", 1);
            default -> ScriptedBroker.SILENCE;
        });
        // An election timeout long enough for a refused connection to be noticed several times over,
        // which on Windows takes two seconds.
        replication = new ReplicationService(ReplicationConfig.cluster("follower", List.of(
                        new ReplicationConfig.Peer("leader", "127.0.0.1", leaderPort),
                        new ReplicationConfig.Peer("gone", "127.0.0.1", TestPorts.next()),
                        new ReplicationConfig.Peer("follower", "127.0.0.1", TestPorts.next())))
                .withElectionTimeout(Duration.ofSeconds(10))
                .withFetchWait(Duration.ofMillis(20))
                .withRetryDelay(Duration.ofMillis(20)), manager, VersionRange.SPOKEN);
        replication.start();
        await("the follower to follow", () -> leader.received(Command.FetchRecords.class).size() > 2);

        // A vote is contact with the candidate, so this is who the follower now believes in.
        long epoch = manager.epoch() + 1;
        assertTrue(replication.vote(new Command.RequestVote("gone", epoch, 1_000, 1_000, false))
                .granted());
        await("the follower to ask the broker that is there", () -> leader.received.stream()
                .anyMatch(command -> command instanceof Command.RequestVote
                        || command instanceof Command.FetchRecords fetch && fetch.epoch() == epoch));
        assertEquals(List.of(), leader.received(Command.RequestVote.class),
                "and not to stand against it, having asked nobody but the one that is gone");
    }

    @Test
    @DisplayName("a vote is decided on what a broker holds once its leader can send it no more")
    void aVoteIsDecidedOnTheLogAsItIsThen() throws Exception {
        Path directory = tempDir.resolve("follower");
        try (QueueManager before = QueueManager.open(directory, WriteAheadLog.Config.durable(),
                Clock.systemUTC(), ReplicationRole.FOLLOWER)) {
            before.promote("leader");
            before.defineQueue(QueueConfig.persistent(ORDERS));
        }
        follow(emptyFollower(), Duration.ofSeconds(3), command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
            case Command.RequestVote v -> new Response.Vote(0, true, "leader", "", 1);
            default -> ScriptedBroker.SILENCE;
        });
        await("the broker to lead", () -> manager.role() == ReplicationRole.LEADER);
        long held = manager.epoch();
        long end = manager.nextSequence();

        assertTrue(!replication.vote(new Command.RequestVote("leader", held + 4, end - 1, held, false))
                .granted());
        assertEquals(held, manager.epoch(), "a candidate that could not win unseats nobody");

        // The candidate has all there is. By the time the epoch has moved there is one more record,
        // put here by hand where a follower's own thread would have been finishing a batch.
        List<byte[]> last = manager.readReplicationRecords(end - 1, 1, 1 << 20);
        replication.awaitReplication(end + 1_000, () -> { }, () -> {
            try {
                manager.applyReplicated(manager.epoch(), end, last);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        Response.Vote refused = replication.vote(
                new Command.RequestVote("leader", held + 4, end, held, false));
        assertEquals(end + 1, manager.nextSequence(), "the premise");
        assertTrue(!refused.granted(), "it would discard the record it does not have");
        assertEquals("", manager.votedFor(), "and the vote is still there to give");
    }

    @Test
    @DisplayName("a promotion by hand takes an epoch after the latest this broker has heard of")
    void aPromotionDoesNotTakeAnEpochThatIsTaken() throws Exception {
        long taken = 40;
        follow(emptyFollower(), command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
            case Command.RequestVote v -> new Response.Vote(taken, false, "leader", "past it", 1);
            default -> ScriptedBroker.SILENCE;
        });
        await("a second attempt", () -> leader.received(Command.RequestVote.class).size() >= 2);

        assertTrue(replication.promote(true).epoch() > taken);
    }

    /** Asks the follower, as the other broker would, to vote for that broker in {@code epoch}. */
    private Response.Vote voteFor(long epoch) {
        try {
            return replication.vote(new Command.RequestVote("leader", epoch, 1_000, 1_000, false));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ----------------------------------------------------------------------------------------
    // An epoch that is taken
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("an epoch somebody already holds is not contested, and the next one is")
    void doesNotContestAnEpochAlreadyTaken() throws Exception {
        contestsTheEpochAfter(false);
    }

    @Test
    @DisplayName("nor is it contested when the broker in it would give its vote")
    void doesNotContestAnEpochAlreadyTakenEvenIfInvited() throws Exception {
        contestsTheEpochAfter(true);
    }

    private void contestsTheEpochAfter(boolean invited) throws Exception {
        QueueManager follower = emptyFollower();
        long taken = follower.epoch() + 1;

        // A broker promoted by hand is in an epoch nobody voted for, and so is whoever followed it
        // there. Whether it turns the pre-vote down or not, it says where it is.
        //
        // An answer that takes longer than an election timeout is asked for again, and rightly. So
        // the timeout is one that a machine busy with something else will not run out.
        follow(follower, Duration.ofSeconds(1), command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> new Response.Error(
                    ErrorCode.LOG_FORMAT_UNSUPPORTED, "a format this replica cannot read");
            case Command.RequestVote v when v.epoch() == taken ->
                    new Response.Vote(taken, invited, "leader", "already there", 1);
            case Command.RequestVote v -> new Response.Vote(epochWhenAsked(v), true, "leader", "", 1);
            default -> ScriptedBroker.SILENCE;
        });

        await("the follower to win an election", () -> manager.role() == ReplicationRole.LEADER);
        assertTrue(manager.epoch() > taken, "two leaders in epoch " + taken);
        assertTrue(leader.received(Command.RequestVote.class).stream()
                        .noneMatch(v -> v.epoch() == taken && !v.preVote()),
                "the round that counts must not be held for an epoch somebody is in");
        assertEquals(1, leader.received(Command.RequestVote.class).stream()
                .filter(v -> v.epoch() == taken).count(), "asked about once, and then the next");
    }

    @Test
    @DisplayName("a leader told of a later epoch by a voter stands down, and by a stranger does not")
    void aLeaderStandsDownForAReplicaThatIsPastIt() throws Exception {
        follow(emptyFollower(), command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
            case Command.RequestVote v -> new Response.Vote(0, true, "leader", "", 1);
            default -> ScriptedBroker.SILENCE;
        });
        // A follower does nothing with it: its leader would then be the one it could not follow.
        replication.standDownIfSuperseded("leader", manager.epoch() + 50);
        assertTrue(manager.epoch() < 50);
        await("the broker to lead", () -> manager.role() == ReplicationRole.LEADER);

        long led = manager.epoch();
        replication.standDownIfSuperseded("stranger", led + 7);
        replication.standDownIfSuperseded("leader", led);
        replication.standDownIfSuperseded("leader", 0);
        assertEquals(led, manager.epoch());

        replication.standDownIfSuperseded("leader", led + 7);
        assertEquals(ReplicationRole.FOLLOWER, manager.role());
        assertEquals(led + 7, manager.epoch());
        await("it to be elected again", () -> manager.role() == ReplicationRole.LEADER);
        assertEquals(led + 8, manager.epoch(), "in an epoch the replica can follow");
    }

    // ----------------------------------------------------------------------------------------
    // A leader that cannot send what it was asked for
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a follower asks for fewer records after a failed answer, and for more once it is served")
    void asksForLessAndThenForMore() throws Exception {
        follow(emptyFollower(), command -> switch (command) {
            case Command.Connect c -> CONNECTED;
            case Command.FetchRecords f when f.maxRecords() > 16
                    && leader.received(Command.FetchRecords.class).size() < 4 ->
                    new Response.Error(ErrorCode.INTERNAL_ERROR, "could not send its answer");
            case Command.FetchRecords f -> nothingNew(f, 1);
            default -> ScriptedBroker.SILENCE;
        });

        await("eight fetches", () -> leader.received(Command.FetchRecords.class).size() >= 8);
        assertEquals(List.of(256, 64, 16, 32, 64, 128, 256, 256),
                batches(leader.received(Command.FetchRecords.class)).subList(0, 8));
    }

    @Test
    @DisplayName("a follower of a 0.1.x leader gets past a run of large messages")
    void getsPastARunOfLargeMessages() throws Exception {
        try (QueueManager source = QueueManager.open(tempDir.resolve("leader"),
                WriteAheadLog.Config.durable(), Clock.systemUTC(), ReplicationRole.FOLLOWER)) {
            source.promote("leader");
            source.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 20; i++) {
                source.put(ORDERS, new byte[1024 * 1024]);
            }
            AtomicInteger unanswered = new AtomicInteger();
            // As 0.1.0 and 0.1.1 read: every record asked for, up to and including the one that
            // passes the limit, and then no answer at all if they do not fit in a frame.
            follow(emptyFollower(), command -> switch (command) {
                case Command.Connect c -> CONNECTED;
                case Command.FetchRecords f -> {
                    try {
                        List<byte[]> records = source.readReplicationRecords(f.fromSequence(),
                                Math.min(f.maxRecords(), 20), Integer.MAX_VALUE);
                        long bytes = records.stream().mapToLong(r -> r.length + 4L).sum();
                        if (bytes > Protocol.MAX_FRAME_BYTES - 64) {
                            // The first time in silence, which is what those releases do and takes
                            // a read timeout to notice; then told, to save the test the others.
                            yield unanswered.getAndIncrement() == 0 ? ScriptedBroker.SILENCE
                                    : new Response.Error(ErrorCode.INTERNAL_ERROR, "too much");
                        }
                        yield new Response.Records(source.epoch(), f.fromSequence(),
                                source.nextSequence(), records);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                case Command.RequestVote v ->
                        new Response.Vote(source.epoch(), false, "leader", "leading", 1);
                default -> ScriptedBroker.SILENCE;
            });

            await("the follower to catch up", () -> manager.nextSequence() == source.nextSequence());
            assertEquals(20, manager.queueStats(ORDERS).orElseThrow().depth());
            assertTrue(unanswered.get() <= 3, "256, 64, and at most one more: once an answer fits, "
                    + "asking for twice as much must not start failing again; it failed "
                    + unanswered.get() + " times");
        }
    }

    // ----------------------------------------------------------------------------------------
    // A peer of another release
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a peer that speaks no common version is asked again, and followed once it does")
    void aVersionRefusalIsNotForEver() throws Exception {
        AtomicInteger refused = new AtomicInteger();
        try (LogLines log = log()) {
            follow(emptyFollower(), command -> switch (command) {
                case Command.Connect c when refused.incrementAndGet() <= 5 ->
                        new ScriptedBroker.AndHangUp(new Response.Error(
                                ErrorCode.UNSUPPORTED_VERSION, "this broker speaks version 14"));
                case Command.Connect c -> CONNECTED;
                case Command.FetchRecords f -> nothingNew(f, 1);
                default -> new Response.Vote(1, false, "leader", "no", 1);
            });
            await("a fetch that was answered",
                    () -> leader.received(Command.FetchRecords.class).size() >= 2);

            assertEquals(1, log.with("WARNING", "this broker speaks version 14").size(),
                    "refused five times and said once: " + log);
            assertEquals(1, log.with("INFO fetching from").size(),
                    "said when it is served and not each time it connects: " + log);
        }
    }

    @Test
    @DisplayName("a follower with the wrong password goes on asking, and does not say so every second")
    void aWrongPasswordIsOneThingGoingWrong() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        try (LogLines log = log()) {
            follow(emptyFollower(), command -> new ScriptedBroker.AndHangUp(
                    command instanceof Command.Connect && asked.incrementAndGet() % 5 == 3
                            ? new Response.Error(ErrorCode.AUTHENTICATION_FAILED, "not accepted")
                            : new Response.Error(ErrorCode.TOO_MANY_ATTEMPTS,
                                    "too many; try again in " + (1000 - asked.get()) + " seconds")));
            await("a dozen refusals", () -> asked.get() >= 12);

            // Told twice to wait without having been told why, then why. After that, nothing new.
            assertEquals(2, log.with("WARNING", "refused the handshake").size(), log.toString());
            assertEquals(1, log.with("WARNING", "AUTHENTICATION_FAILED").size(), log.toString());
        }
    }

    @Test
    @DisplayName("a follower that cannot read its leader's format keeps asking and keeps its log")
    void aFormatRefusalIsNotForEver() throws Exception {
        QueueManager follower = emptyFollower();
        try (LogLines log = log()) {
            follow(follower, command -> switch (command) {
                case Command.Connect c -> CONNECTED;
                case Command.FetchRecords f -> leader.received(Command.FetchRecords.class).size() <= 5
                        ? new Response.Error(ErrorCode.LOG_FORMAT_UNSUPPORTED, "writes log format 2")
                        : nothingNew(f, 1);
                default -> new Response.Vote(1, false, "leader", "no", 1);
            });
            await("a fetch that was answered",
                    () -> leader.received(Command.FetchRecords.class).size() >= 7);

            assertEquals(1, log.with("WARNING", "writes log format 2").size(), log.toString());
        }
        for (Command.FetchRecords fetch : leader.received(Command.FetchRecords.class)) {
            assertEquals(LogSegment.FORMAT_VERSION, fetch.logFormat());
            assertEquals(256, fetch.maxRecords(), "nothing about this is too much at once");
        }
    }

    @Test
    @DisplayName("an answer that cannot be read is a failed link, not a failed broker")
    void anUnreadableAnswerIsAFailedLink() throws Exception {
        try (LogLines log = log()) {
            follow(emptyFollower(), command -> switch (command) {
                case Command.Connect c -> CONNECTED;
                case Command.FetchRecords f -> ScriptedBroker.UNREADABLE;
                default -> new Response.Vote(1, false, "leader", "no", 1);
            });
            // What the exception used to skip: noticing there is no leader, and standing.
            await("the follower to stand",
                    () -> !leader.received(Command.RequestVote.class).isEmpty());

            assertEquals(List.of(), log.with("the consensus loop failed"));
        }
    }

    @Test
    @DisplayName("a peer that answers in a version it was not offered is not used")
    void aVersionNotOfferedIsRefused() throws Exception {
        follow(emptyFollower(), command -> switch (command) {
            case Command.Connect c -> new Response.Connected(Protocol.VERSION + 1, "from the future");
            default -> ScriptedBroker.SILENCE;
        });

        await("three attempts", () -> leader.received(Command.Connect.class).size() >= 3);
        assertTrue(leader.received.stream().allMatch(Command.Connect.class::isInstance),
                "nothing but handshakes: " + leader.received);
    }

    @Test
    @DisplayName("a broker is elected by one that speaks only the version before")
    void anOlderVoterElects() throws Exception {
        // In version 12 a vote ends before the log format, so this is read in the version agreed
        // or it is not read.
        follow(emptyFollower(), command -> switch (command) {
            case Command.Connect c -> new Response.Connected(12, "scripted");
            case Command.RequestVote v -> new Response.Vote(epochWhenAsked(v), true, "leader", "", 1);
            default -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
        });

        await("the follower to be elected", () -> manager.role() == ReplicationRole.LEADER);
    }

    @Test
    @DisplayName("a vote from a broker that could not follow is not counted, and one that could is")
    void onlyCountsVotesOfBrokersThatCouldFollow() throws Exception {
        List<Integer> formats = new ArrayList<>(List.of(LaterLogFormat.FORMAT - 1));
        try (LogLines log = log()) {
            follow(LaterLogFormat.open(tempDir.resolve("follower"), ReplicationRole.FOLLOWER),
                    command -> switch (command) {
                        case Command.Connect c -> CONNECTED;
                        case Command.RequestVote v ->
                                new Response.Vote(epochWhenAsked(v), true, "leader", "", formats.get(0));
                        default -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
                    });
            long before = manager.epoch();
            await("three elections that find no majority",
                    () -> leader.received(Command.RequestVote.class).size() >= 3);
            assertEquals(ReplicationRole.FOLLOWER, manager.role());
            assertEquals(before, manager.epoch(), "and it has raised nobody's epoch, its own included");

            formats.set(0, LaterLogFormat.FORMAT);
            await("the follower to be elected", () -> manager.role() == ReplicationRole.LEADER);

            assertEquals(1, log.with("its vote is not counted").size(), log.toString());
            assertEquals(List.of(), log.with("SEVERE"));
        }
    }
}
