package com.relaymq.server.replication;

import com.relaymq.core.Membership;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.StaleEpochException;
import com.relaymq.core.wal.DivergedBeyondRepairException;
import com.relaymq.core.wal.UnsupportedLogFormatException;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One thread that decides what this broker is: a follower, a candidate, or the leader.
 *
 * <h2>Raft, asked rather than told</h2>
 *
 * <p>This is Raft's leader election over RelayMQ's pull-based replication. The three rules that make
 * it safe are Raft's, unchanged, because they are the parts that cannot be approximated:
 *
 * <ol>
 *   <li><b>One vote per epoch, written down before it is given.</b> A broker that forgot a vote in a
 *       crash could give a second one in the same epoch, and two candidates could each collect a
 *       majority. {@link com.relaymq.core.ConsensusState} is what remembers.</li>
 *   <li><b>A vote only for a log at least as up to date as the voter's.</b> A record is acknowledged
 *       only once a majority holds it; a candidate needs a majority to win; two majorities of the
 *       same cluster always share a member. So any candidate that can win has asked somebody holding
 *       every acknowledged record, and this rule stops that broker voting for a candidate missing
 *       one. That is the whole argument for why automatic failover does not lose data.</li>
 *   <li><b>Agreement on the log before anything is shipped.</b> A replica states the epoch it holds
 *       below the position it wants; the leader ships nothing until that matches. Comparing lengths
 *       was enough while only an operator could promote; it is not enough now, because two logs of
 *       the same length written under different leaderships are different logs.</li>
 * </ol>
 *
 * <p>What differs from Raft as usually written is the direction of the messages. There is no
 * {@code AppendEntries}: a follower fetches, exactly as it did before elections existed, and a
 * successful fetch — even one that returns nothing — <em>is</em> the heartbeat. A follower that has
 * not had an answer within the election timeout is a follower whose leader is gone, and the same
 * request serves both purposes, so there is no second liveness mechanism that could disagree with
 * the first.
 *
 * <h2>How a broker finds the leader</h2>
 *
 * <p>Nobody is told who won. A broker that granted its vote to a candidate starts fetching from that
 * candidate: if it won, that is the right place, and if it did not, the fetch comes back
 * {@code NOT_LEADER} naming whoever did. A broker that was down during the election asks peers in
 * turn and the first answer redirects it. One round trip, and no announcement to get lost.
 */
final class ConsensusNode implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(ConsensusNode.class.getName());

    private static final int CONNECT_TIMEOUT_MILLIS = 2_000;

    /** Enough to outlast a parked fetch and the round trip, so a healthy wait is not a timeout. */
    private static final long READ_TIMEOUT_MARGIN_MILLIS = 5_000;

    /** What this broker is doing, which is finer-grained than its {@link ReplicationRole}. */
    enum State {
        FOLLOWER, CANDIDATE, LEADER
    }

    private final ReplicationConfig config;
    private final QueueManager manager;
    private final ReplicaRegistry registry;
    private final Thread thread;
    private final Random random = new Random();

    /**
     * Held for every change to what this broker is, or to the epoch it is in; see {@link #vote}.
     *
     * <p>The loop decides something about an epoch and then acts on it, and a request for a vote, a
     * replica in a later epoch or an operator's promotion can arrive in between, on another thread.
     * So the loop looks again once it holds this, before it writes its vote down or takes a
     * leadership.
     */
    private final Object electionLock = new Object();

    /**
     * Woken when this node is stopping, so a wait ends promptly without an interrupt.
     *
     * <p>This thread must <b>never</b> be interrupted. It writes to the log, and a Java
     * {@link java.nio.channels.FileChannel} is interruptible: interrupting a thread inside a channel
     * operation closes the channel, for good, and the broker's log with it. A stress run of the
     * election tests found this within five attempts — a broker that failed to close cleanly because
     * its own shutdown had destroyed the log it was trying to force. So shutdown sets a flag, closes
     * the socket the thread is actually blocked on, and wakes this.
     */
    private final Object shutdown = new Object();

    private volatile boolean running = true;
    private volatile State state = State.FOLLOWER;
    private volatile String believedLeader = "";
    private volatile long lastLeaderContactMillis;
    private volatile long observedLeaderNextSequence = -1;

    /**
     * Run whenever this broker starts leading, on the loop's own thread.
     *
     * <p>There is one thing a new leader has to do that it cannot work out from the election: finish
     * a membership change its predecessor left half done. The loop is the only thing that knows the
     * moment leadership is taken, and the transition driver is the only thing that knows how to
     * finish one, so the moment is handed over rather than either of them learning the other's job.
     */
    private volatile Runnable onLeadership = () -> { };
    private volatile String lastError = "";
    private volatile ReplicationLink current;
    private volatile long elections;
    private volatile long recordsApplied;
    private volatile long reseeds;

    /**
     * What each peer last refused this broker with. By peer, because a broker looking for its leader
     * asks them in turn, and one remembered refusal would be a new one every time.
     */
    private final Refusals refusals = new Refusals();

    /** How many records to ask for next: the configured number, or fewer after an answer failed. */
    private int batchRecords;

    /** Voters whose votes this broker cannot use, and the log format each reads. Same thread. */
    private final Map<String, Integer> votersThatCannotFollow = new HashMap<>();

    private final VersionRange versions;

    /**
     * The latest epoch a peer has turned down a pre-vote from. Written only by this node's thread.
     *
     * <p>Remembered and not written down. A broker that moved itself to that epoch would refuse the
     * records of a leader in an earlier one, and there may well be such a leader: whoever answered
     * may have been in that epoch alone. Knowing of it is enough to contest the one after.
     */
    private volatile long latestEpochHeardOf;

    /** Round-robin starting point when no leader is believed in, so peers are not all tried first. */
    private int nextPeerToTry;

    ConsensusNode(ReplicationConfig config, QueueManager manager, ReplicaRegistry registry,
                  VersionRange versions) {
        this.config = config;
        this.versions = versions;
        this.batchRecords = config.fetchBatchRecords();
        this.manager = manager;
        this.registry = registry;
        this.thread = new Thread(this::run, "relaymq-consensus-" + config.brokerId());
        this.thread.setDaemon(true);
        // Not zero: a broker that has only just started has not heard from a leader, but giving it a
        // full timeout before it stands means a cluster starting together holds one election rather
        // than each member standing the instant it comes up.
        this.lastLeaderContactMillis = System.currentTimeMillis();
    }

    void start() {
        if (config.role() == ReplicationRole.LEADER && !config.electsItsLeader()) {
            state = State.LEADER;
        }
        thread.start();
    }

    // ----------------------------------------------------------------------------------------
    // What the rest of the broker asks
    // ----------------------------------------------------------------------------------------

    State state() {
        return state;
    }

    String believedLeader() {
        return believedLeader;
    }

    boolean isConnected() {
        return current != null;
    }

    String lastError() {
        return lastError;
    }

    long elections() {
        return elections;
    }

    long recordsApplied() {
        return recordsApplied;
    }

    /** How many times this broker has been told to discard its log and start again. */
    long reseeds() {
        return reseeds;
    }

    /** Where the leader's log ended when this broker last heard, or -1 if it never has. */
    long observedLeaderNextSequence() {
        return observedLeaderNextSequence;
    }

    void onLeadership(Runnable action) {
        this.onLeadership = action == null ? () -> { } : action;
    }

    /**
     * Takes leadership because an operator said so, without asking anybody.
     *
     * @return the epoch this broker now leads
     */
    long promote() throws IOException {
        long epoch;
        synchronized (electionLock) {
            // After whatever epoch it has heard of, as an election would be: two leaders of one epoch
            // write logs that its number cannot tell apart.
            epoch = manager.promote(config.brokerId(), latestEpochHeardOf, this::countAfresh);
            noteContact(config.brokerId());
            state = State.LEADER;
        }
        closeLink();
        announceLeadership();
        return epoch;
    }

    /**
     * Has the registry count for the leadership that is about to begin, and for no other.
     *
     * <p>Before it begins and not after. From the moment that this broker is a leader a client can
     * write to it, and what the registry was last told may be from long ago: a broker that was started
     * to join a cluster was told of none, and would answer that write from one disk. Done afterwards it
     * would also forget what belongs to the new leadership, a write already waiting for its replicas
     * and a position already reported to it.
     *
     * <p>Positions learned under a different leadership say nothing about what this one has sent, so
     * every replica proves itself again before it counts towards a write.
     */
    private void countAfresh(Membership cluster) {
        registry.forgetAll();
        if (config.electsItsLeader()) {
            registry.useMembership(cluster, config.brokerId());
        }
    }

    /** Told that somebody is in a later epoch than this broker, which therefore leads nobody. */
    void superseded(long epoch, String why) throws IOException {
        synchronized (electionLock) {
            if (epoch > manager.epoch()) {
                manager.observeEpoch(epoch, "");
                stepDown(why);
            }
        }
    }

    /**
     * Tells whoever is listening that this broker now leads, without letting them break the loop.
     *
     * <p>The callback writes records and waits for replicas, so it hands its own work to a thread of
     * its own; what it must not do is throw into the consensus loop, which has nothing useful to do
     * with an exception from somebody else's thread and would stop following or leading because of
     * it.
     */
    private void announceLeadership() {
        try {
            onLeadership.run();
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "a leadership listener failed", e);
        }
    }

    /**
     * Told that this broker has given up leadership for a reason outside the loop.
     *
     * <p>One reason: it removed itself from the cluster. The loop would find out for itself on its
     * next pass -- {@code lead()} checks the manager's role -- but it would spend that pass believing
     * it leads, and in the meantime it is a broker that is not a member answering as though it were.
     * It is also no longer entitled to stand, which {@link #standingIsPossible} now says for itself.
     */
    void steppedDown() {
        registry.leadershipLost();
        state = State.FOLLOWER;
        believedLeader = "";
        noteContact(config.brokerId());
        closeLink();
    }

    // ----------------------------------------------------------------------------------------
    // Voting
    // ----------------------------------------------------------------------------------------

    /**
     * Answers another broker's request for this one's vote.
     *
     * <p>Runs on a broker thread, not this node's own, so everything it touches is under
     * {@link #electionLock}. The vote is written to disk before the answer goes out; the ordering is
     * the point, and reversing it would make the promise forgettable.
     */
    Response.Vote vote(Command.RequestVote request) throws IOException {
        synchronized (electionLock) {
            long myEpoch = manager.epoch();

            if (request.epoch() < myEpoch) {
                return refuse(myEpoch, "epoch " + request.epoch() + " is behind this broker's "
                        + myEpoch);
            }

            // Before the epoch moves, so that a candidate which could not win does not unseat a
            // leader by asking.
            Response.Vote behind = refuseIfBehind(request, myEpoch);
            if (behind != null) {
                return behind;
            }

            if (request.preVote()) {
                // A pre-vote binds nobody: nothing is written and no epoch moves. It is refused by a
                // broker that still has a leader, which is what stops a broker cut off from the
                // cluster raising its epoch on every timeout and then unseating a healthy leader the
                // moment it reconnects.
                if (hasLeaderContact()) {
                    return refuse(myEpoch, "this broker heard from leader '" + believedLeader
                            + "' " + sinceContactMillis() + "ms ago");
                }
                // The answer carries this broker's own epoch, which is what tells a candidate it is
                // behind; the log line names the epoch being contested, which is what a person
                // reading it wants to know.
                LOG.info(() -> "pre-vote granted to '" + request.candidateId() + "' for epoch "
                        + request.epoch());
                // And it says why, which a refusal has always done and a grant had not. A granted
                // pre-vote is this broker reporting that it has no leader either, and how long it
                // has had none is the fact behind every election: an operator reading a storm of
                // these wants to know whether the cluster lost its leader or merely stalled, and a
                // test asking for a pre-vote cannot otherwise tell a broker that answered correctly
                // from one that answered while it happened to be out of touch.
                return new Response.Vote(myEpoch, true, config.brokerId(),
                        "this broker has heard from no leader for " + sinceContactMillis() + "ms",
                        manager.logFormat());
            }

            // Durable before anything is done about it, and it clears any earlier vote: a vote binds
            // its own epoch and only its own.
            superseded(request.epoch(), "epoch " + request.epoch() + " was offered by "
                    + request.candidateId());
            myEpoch = manager.epoch();

            // And after it has moved. This broker's own thread may have been in the middle of taking
            // a batch from the leader of the epoch before, and that batch may be acknowledged on the
            // strength of it: a candidate that had everything a moment ago may not have it now. From
            // here on nothing more is taken from that leader, so this is what it votes on.
            behind = refuseIfBehind(request, myEpoch);
            if (behind != null) {
                return behind;
            }

            String already = manager.votedFor();
            if (!already.isEmpty() && !already.equals(request.candidateId())) {
                return refuse(myEpoch, "already voted for '" + already + "' in epoch " + myEpoch);
            }

            manager.recordVote(request.epoch(), request.candidateId());
            // Granting a vote counts as contact. Without this a broker that has just helped elect
            // somebody would time out and stand against them before they had finished winning.
            noteContact(request.candidateId());
            return grant(manager.epoch(), request.candidateId());
        }
    }

    /**
     * The rule the whole guarantee rests on. A candidate behind this broker would, if it won, discard
     * records this broker holds — records a client may have been told were safe.
     */
    private Response.Vote refuseIfBehind(Command.RequestVote request, long myEpoch) {
        QueueManager.LogPosition mine = manager.logPosition();
        QueueManager.LogPosition theirs =
                new QueueManager.LogPosition(request.lastSequence(), request.lastEpoch());
        if (theirs.isAtLeastAsUpToDateAs(mine)) {
            return null;
        }
        return refuse(myEpoch, "its log ends at " + request.lastSequence() + " in epoch "
                + request.lastEpoch() + ", behind this broker's " + mine.nextSequence()
                + " in epoch " + mine.lastEpoch());
    }

    private Response.Vote grant(long epoch, String candidate) {
        LOG.info(() -> "vote granted to '" + candidate + "' in epoch " + epoch);
        return new Response.Vote(epoch, true, config.brokerId(), "", manager.logFormat());
    }

    private Response.Vote refuse(long epoch, String reason) {
        LOG.fine(() -> "vote refused: " + reason);
        return new Response.Vote(epoch, false, config.brokerId(), reason, manager.logFormat());
    }

    // ----------------------------------------------------------------------------------------
    // The loop
    // ----------------------------------------------------------------------------------------

    private void run() {
        while (running) {
            try {
                if (state != State.LEADER && manager.logHasFailed()) {
                    // Asking for the next record says this broker holds the one before it, and the
                    // leader acknowledges writes on the strength of that. The last batch may be the
                    // very one that did not reach this disk. Nor can it lead, with nothing to
                    // write to.
                    lastError = "a write to this broker's log failed; it takes no part in "
                            + "replication until it is restarted";
                    sleepQuietly(config.retryDelay().toMillis());
                    continue;
                }
                switch (state) {
                    case FOLLOWER -> follow();
                    case CANDIDATE -> standForElection();
                    case LEADER -> lead();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException | IOException e) {
                lastError = String.valueOf(e.getMessage());
                LOG.log(Level.WARNING, "the consensus loop failed and will retry", e);
                sleepQuietly(config.retryDelay().toMillis());
            }
        }
        LOG.info(() -> "broker " + config.brokerId() + " has stopped taking part in consensus");
    }

    /** Finds a leader, follows it, and stands for election if it goes quiet. */
    private void follow() throws IOException, InterruptedException {
        ReplicationConfig.Peer target = nextTarget();
        if (target == null) {
            // Nowhere to fetch from: a fixed-role follower with no leader configured, which is a
            // configuration error already refused at start-up, or a cluster of one.
            sleepQuietly(config.retryDelay().toMillis());
            return;
        }

        try (ReplicationLink link = ReplicationLink.connect(config, versions, target.host(),
                target.port(), CONNECT_TIMEOUT_MILLIS, readTimeoutMillis())) {
            current = link;
            fetchUntilLost(link, target);
        } catch (IOException e) {
            lastError = target + ": " + e.getMessage();
            if (e instanceof HandshakeRefusedException refused) {
                noteRefusal(target, refused.reason(refusals.of(target.id())), e.getMessage());
            } else {
                LOG.log(Level.FINE, () -> "could not fetch from " + target + ": " + e.getMessage());
            }
            // The guard survives dropping -- clearing unconditionally here passes every test, and
            // on inspection it would be no worse: nextTarget returns the believed leader whenever
            // that name resolves to a peer, so a failed fetch is a failed fetch against the believed
            // leader in every case where there is one to lose. The name could name a broker outside
            // the configuration, since a RequestVote carries whatever candidate id a caller puts in
            // it and granting one counts as contact -- and in that case the rotation is already
            // running and clearing the junk name is the better answer. The guard is kept because it
            // says what the clearing is for, not because it changes what happens.
            if (target.id().equals(believedLeader)) {
                // Stop believing in a broker that cannot be reached at all, because nextTarget
                // returns the believed leader ahead of everything else and the rotation through the
                // other peers never happens while a name is sitting there. A broker whose leader
                // died while it was not looking otherwise asks a dead port for ever: the connect
                // fails, the contact clock lapses, it stands for an election the live leader
                // refuses, it backs off, and it asks the same dead port again. It never asks anybody
                // who could tell it the truth, and the leader it abandoned loses its majority and
                // stands down -- so one follower looking the wrong way costs the cluster its
                // leadership. Being wrong here costs one round trip instead: the next peer it asks
                // refuses with NOT_LEADER and names whoever actually leads.
                believedLeader = "";
            }
        } finally {
            current = null;
        }

        if (!running || state != State.FOLLOWER) {
            return;
        }
        if (config.electsItsLeader() && !hasLeaderContact() && standingIsPossible()) {
            state = State.CANDIDATE;
            return;
        }
        sleepQuietly(config.retryDelay().toMillis());
    }

    /** Fetches on one connection until it stops being usable or this broker stops following. */
    private void fetchUntilLost(ReplicationLink link, ReplicationConfig.Peer target)
            throws IOException {
        boolean served = false;
        while (running && state == State.FOLLOWER) {
            QueueManager.LogPosition position = manager.logPosition();
            Response response;
            try {
                response = link.fetch(position.nextSequence(), position.lastEpoch(),
                        batchRecords, config.fetchWait().toMillis(), manager.logFormat(),
                        manager.epoch(), manager.lastLeader());
            } catch (SocketTimeoutException e) {
                IOException unanswered = new IOException(
                        "no answer to a fetch of up to " + batchRecords + " record(s)", e);
                askForLess();
                throw unanswered;
            }
            long offered = epochOf(response);
            long held = manager.epoch();
            if (offered < held) {
                // A leadership this broker has already left behind. Its records would be refused, and
                // what this broker holds and it lacks is what a successor has written since, so doing
                // as it says would discard records that were acknowledged. Not counted as having
                // heard from a leader either: a broker that did would neither follow this one nor
                // look for another.
                lastError = target.id() + " leads epoch " + offered + " and this broker is in epoch "
                        + held;
                noteRefusal(target, "leads epoch " + offered + " and this broker is in epoch " + held
                        + ", so nothing it says is acted on; looking for the current leader");
                believedLeader = "";
                return;
            }
            if (!(response instanceof Response.Error) && !served) {
                // Said when the leader has served this broker and not when it was connected to. One
                // that refuses is connected to over and over, and that is not following it.
                served = true;
                lastError = "";
                refusals.forget(target.id());
                LOG.info(() -> "fetching from " + target + " as replica " + config.brokerId()
                        + " in protocol version " + link.protocolVersion());
            }

            switch (response) {
                case Response.Records records -> {
                    noteContact(target.id());
                    noteLeaderServing(target);
                    observedLeaderNextSequence = records.leaderNextSequence();
                    if (!records.records().isEmpty() && !apply(records)) {
                        return;
                    }
                    askForMoreAfter(records);
                }
                case Response.LogMismatch mismatch -> {
                    noteContact(target.id());
                    noteLeaderServing(target);
                    observedLeaderNextSequence = mismatch.leaderNextSequence();
                    if (!repair(mismatch, position.nextSequence())) {
                        return;
                    }
                }
                case Response.Reseed reseed -> {
                    noteContact(target.id());
                    noteLeaderServing(target);
                    observedLeaderNextSequence = reseed.leaderNextSequence();
                    if (!reseed(reseed, position.nextSequence())) {
                        return;
                    }
                }
                case Response.Error error -> {
                    if (!handleFetchRefusal(error, target)) {
                        return;
                    }
                }
                default -> throw new IOException("the leader answered a fetch with "
                        + response.getClass().getSimpleName());
            }
        }
    }

    /** The epoch an answer to a fetch was given in; an answer that names none is never out of date. */
    private static long epochOf(Response response) {
        return switch (response) {
            case Response.Records records -> records.epoch();
            case Response.LogMismatch mismatch -> mismatch.epoch();
            case Response.Reseed reseed -> reseed.epoch();
            default -> Long.MAX_VALUE;
        };
    }

    /**
     * Asks for fewer records from now on, because the last answer did not come.
     *
     * <p>The leader may be gone, and then this costs nothing. Or it may have had more to say than one
     * answer holds: 0.1.0 and 0.1.1 collect records until they pass the limit and not until they
     * reach it, so a run of large messages makes an answer they cannot send, and asking the same
     * question again gets the same silence. A broker being upgraded is behind by just such a run.
     */
    private void askForLess() {
        batchRecords = Math.max(1, batchRecords / 4);
    }

    /** Goes back towards the configured number, for as long as twice as many would surely fit. */
    private void askForMoreAfter(Response.Records answer) {
        if (batchRecords == config.fetchBatchRecords()) {
            return;
        }
        long bytes = 0;
        for (byte[] record : answer.records()) {
            bytes += record.length;
        }
        if (bytes < Protocol.MAX_BODY_BYTES / 4) {
            batchRecords = Math.min(config.fetchBatchRecords(), batchRecords * 2);
        }
    }

    /** @return true to keep fetching on this connection */
    private boolean handleFetchRefusal(Response.Error error, ReplicationConfig.Peer target) {
        lastError = error.errorCode() + ": " + error.message();
        if (ReplicationLink.isPermanent(error.errorCode())) {
            running = false;
            LOG.log(Level.SEVERE, () -> "this broker is not permitted to replicate from " + target
                    + ": " + error.errorCode() + ": " + error.message()
                    + "; fix the configuration and restart it");
            return false;
        }
        if (error.errorCode() == ErrorCode.NOT_LEADER) {
            // The answer names the leader when the broker knows one, which is how a member that was
            // down during an election finds its way without anybody announcing anything.
            // Assigned, not conditionally assigned. An earlier shape of this wrote the name down
            // when there was one and cleared the belief when the refusal named nobody, which reads
            // like two cases and is one: the answer to "who should this broker believe in now" is
            // whatever leaderToBelieveAfter returned, including nothing. Written as a branch, the
            // half that clears is a mutation no test here caught -- a follower that kept believing
            // in a broker which had just refused to serve it and named no successor would go
            // straight back to that broker, which would refuse it again, for ever.
            String named = leaderToBelieveAfter(error.message(), target.id());
            believedLeader = named;
            if (!named.isEmpty()) {
                LOG.info(() -> target.id() + " is not the leader; '" + named + "' is");
            }
            return false;
        }
        if (error.errorCode() == ErrorCode.INTERNAL_ERROR) {
            askForLess();
        }
        noteRefusal(target, "refused a fetch: " + error.errorCode() + ": " + error.message());
        return false;
    }

    /** Logs that a peer will not have this broker: as a warning when it is news, or quietly. */
    private void noteRefusal(ReplicationConfig.Peer target, String why) {
        noteRefusal(target, why, why);
    }

    /** @param reason what makes it the same refusal as the last one, whatever {@code why} says */
    private void noteRefusal(ReplicationConfig.Peer target, String reason, String why) {
        LOG.log(refusals.isNews(target.id(), reason) ? Level.WARNING : Level.FINE,
                () -> target + " " + why);
    }

    /** @return true to keep fetching on this connection */
    private boolean apply(Response.Records records) {
        try {
            manager.applyReplicated(records.epoch(), records.fromSequence(), records.records());
            recordsApplied += records.records().size();
            return true;
        } catch (StaleEpochException e) {
            // This broker holds a later epoch than the broker it is fetching from, so it is talking
            // to a leadership that has been superseded. Stop and look for the current one.
            lastError = e.getMessage();
            LOG.warning(() -> "refusing records from epoch " + e.offeredEpoch()
                    + " while holding epoch " + e.currentEpoch() + "; looking for the current leader");
            believedLeader = "";
            return false;
        } catch (IllegalStateException e) {
            // Promoted underneath the loop. A leader does not follow.
            lastError = String.valueOf(e.getMessage());
            return false;
        } catch (UnsupportedLogFormatException e) {
            // Not a failure to write: nothing was written, and trying again will get the same
            // answer for as long as this broker is older than its leader. Said in those words,
            // because "could not make replicated records durable" sends an operator to look at a
            // disk. The loop goes on asking: a leader that wrote the record without a majority
            // can still be superseded by one that never had it.
            lastError = String.valueOf(e.getMessage());
            LOG.log(Level.SEVERE, () -> "cannot follow " + believedLeader + ": " + e.getMessage());
            return false;
        } catch (IOException e) {
            lastError = String.valueOf(e.getMessage());
            LOG.log(Level.SEVERE, "could not make replicated records durable", e);
            return false;
        }
    }

    /**
     * Discards the records the leader says this broker should not have.
     *
     * <p>Safe because of the vote restriction and nothing else: the leader holds every acknowledged
     * record, so anything this broker holds that the leader does not was never acknowledged to
     * anybody. Without the up-to-dateness rule on votes this truncation would be data loss; with it,
     * it is the repair.
     *
     * @return true to keep fetching on this connection
     */
    private boolean repair(Response.LogMismatch mismatch, long wasAt) {
        if (mismatch.resumeFromSequence() < 0) {
            lastError = "the leader cannot say what epoch its oldest records belong to";
            LOG.severe(() -> "the leader cannot verify agreement at sequence " + wasAt
                    + "; reseed this broker from a copy of the leader's data directory");
            return false;
        }
        LOG.warning(() -> "the leader disagrees with this log below " + wasAt
                + "; discarding back to " + mismatch.resumeFromSequence()
                + (mismatch.discardEpoch() ? ", and the whole of its last epoch" : ""));
        try {
            long removed = manager.repairDivergence(mismatch.epoch(),
                    mismatch.resumeFromSequence(), mismatch.discardEpoch());
            LOG.warning(() -> "discarded " + removed + " record(s) that no leader had");
            return true;
        } catch (DivergedBeyondRepairException e) {
            lastError = "diverged beyond repair: " + e.getMessage();
            LOG.log(Level.SEVERE, () -> "this broker has diverged below its own oldest record: "
                    + e.getMessage() + "; reseed it from a copy of the leader's data directory");
            running = false;
            return false;
        } catch (IOException | IllegalStateException e) {
            lastError = String.valueOf(e.getMessage());
            return false;
        }
    }

    /**
     * Empties this broker and renumbers its log to the leader's base, then keeps fetching.
     *
     * <p>The leader has said that nothing it still holds would bring this broker up to date. That is
     * not a failure of either of them -- it is what pruning does to a replica that was down for long
     * enough -- so it is handled rather than reported, and the loop carries straight on: the next
     * fetch asks from the new base and the state arrives as ordinary records.
     *
     * <p>Every acknowledged record survives in the leader's log, by the vote restriction, so what is
     * discarded here was acknowledged to nobody. The one thing that must not happen is a superseded
     * leadership talking a replica into wiping itself, and {@code reseedFrom} refuses an epoch below
     * the one this broker holds.
     *
     * @return true to keep fetching on this connection
     */
    private boolean reseed(Response.Reseed instruction, long wasAt) {
        LOG.warning(() -> "this broker is at " + wasAt + ", below the leader's oldest record "
                + instruction.baseSequence() + "; discarding everything and starting again from there");
        try {
            long discarded = manager.reseedFrom(instruction.epoch(), instruction.baseSequence(),
                    instruction.baseEpoch());
            reseeds++;
            LOG.warning(() -> "reseeded: discarded " + discarded + " record(s); this log now begins at "
                    + instruction.baseSequence());
            return true;
        } catch (StaleEpochException e) {
            // A leadership this broker has already left behind asked it to wipe itself. Refused, and
            // the one case here where refusing matters more than recovering.
            lastError = e.getMessage();
            LOG.warning(() -> "refusing to reseed for epoch " + e.offeredEpoch()
                    + " while holding epoch " + e.currentEpoch() + "; looking for the current leader");
            believedLeader = "";
            return false;
        } catch (IllegalStateException e) {
            // Promoted underneath the loop. A leader does not discard its own log.
            lastError = String.valueOf(e.getMessage());
            return false;
        } catch (IllegalArgumentException | IOException e) {
            lastError = String.valueOf(e.getMessage());
            LOG.log(Level.SEVERE, "could not reseed this broker", e);
            return false;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Standing for election
    // ----------------------------------------------------------------------------------------

    /**
     * Runs one election, then becomes the leader or goes back to following.
     *
     * <p>Two rounds. The pre-vote asks whether this broker <em>could</em> win without raising
     * anybody's epoch; only if it could does the real round happen. The delay before standing is
     * randomised, so two followers that lost the same leader do not stand at the same instant, split
     * the vote, and repeat that forever.
     */
    private void standForElection() throws InterruptedException {
        long settle = randomisedTimeoutMillis() - config.electionTimeout().toMillis();
        if (settle > 0) {
            pause(settle);
        }
        if (!running || state != State.CANDIDATE) {
            return;
        }
        if (hasLeaderContact()) {
            // A leader turned up while this broker was waiting its turn.
            state = State.FOLLOWER;
            return;
        }

        QueueManager.LogPosition position = manager.logPosition();
        long own = manager.epoch();
        long contested = Math.max(own, latestEpochHeardOf) + 1;

        if (!canvass(contested, position, true)) {
            LOG.fine(() -> "pre-vote for epoch " + contested + " did not find a majority");
            standAside();
            noteAttempt();
            return;
        }

        try {
            synchronized (electionLock) {
                if (state != State.CANDIDATE || manager.epoch() != own || hasLeaderContact()) {
                    // This broker voted for somebody else while it was asking, perhaps in this very
                    // epoch, and it has one vote.
                    state = manager.role() == ReplicationRole.LEADER ? State.LEADER : State.FOLLOWER;
                    return;
                }
                // Only now does anything become durable, and the first vote recorded is this
                // broker's own: a candidate votes for itself, and must not be able to vote for
                // anybody else in the epoch it is contesting.
                manager.recordVote(contested, config.brokerId());
            }
        } catch (IOException | IllegalStateException e) {
            lastError = String.valueOf(e.getMessage());
            LOG.log(Level.SEVERE, "could not record this broker's own vote; not standing", e);
            standAside();
            return;
        }
        elections++;

        if (!canvass(contested, position, false)) {
            LOG.info(() -> "lost the election for epoch " + contested);
            standAside();
            noteAttempt();
            return;
        }

        try {
            synchronized (electionLock) {
                if (state != State.CANDIDATE || manager.epoch() != contested) {
                    LOG.info(() -> "won epoch " + contested + ", which has been superseded by "
                            + manager.epoch() + " in the meantime");
                    return;
                }
                manager.assumeLeadership(contested, config.brokerId(), this::countAfresh);
                // The contact clock starts now. It was last set while this broker was following
                // somebody else, and a leader reads it as "when I last had a majority behind me" —
                // so leaving it alone means a new leader stands itself down before its replicas have
                // had a chance to fetch from it even once. The first three-broker run outside a test
                // did exactly that.
                noteContact(config.brokerId());
                state = State.LEADER;
            }
            Membership won = membership();
            LOG.warning(() -> "elected leader of epoch " + contested + " by a majority of " + won);
            announceLeadership();
        } catch (IOException | IllegalStateException e) {
            lastError = String.valueOf(e.getMessage());
            LOG.log(Level.SEVERE, "won the election but could not take leadership", e);
            standAside();
        }
    }

    /** Stops being a candidate, unless something has already decided what this broker is. */
    private void standAside() {
        synchronized (electionLock) {
            if (state == State.CANDIDATE) {
                state = State.FOLLOWER;
            }
        }
    }

    /**
     * Asks every other peer for a vote, in parallel, and says whether a majority said yes.
     *
     * <p>In parallel because a peer that is down costs the connect timeout, and asking three peers
     * in turn would make an election take as long as the slowest sum rather than the slowest one.
     * This broker's own vote is counted without being asked.
     */
    private boolean canvass(long epoch, QueueManager.LogPosition position, boolean preVote) {
        Membership cluster = membership();
        List<ReplicationConfig.Peer> others = otherPeers();
        if (others.isEmpty()) {
            return true;
        }
        // Who granted, not how many. A plain count cannot answer the question a joint configuration
        // asks -- three of five can be a majority of both lists or of neither -- so the ids come back
        // and Membership decides. This broker votes for itself by being in the set from the start.
        Set<String> granted = new LinkedHashSet<>();
        granted.add(config.brokerId());

        ExecutorService canvassers = Executors.newFixedThreadPool(others.size(), runnable -> {
            Thread worker = new Thread(runnable, "relaymq-canvass-" + config.brokerId());
            worker.setDaemon(true);
            return worker;
        });
        try {
            List<Callable<Response>> asks = new ArrayList<>(others.size());
            for (ReplicationConfig.Peer peer : others) {
                asks.add(() -> {
                    try (ReplicationLink link = ReplicationLink.connect(config, versions,
                            peer.host(), peer.port(), CONNECT_TIMEOUT_MILLIS,
                            (int) config.electionTimeout().toMillis())) {
                        return link.requestVote(epoch, position.nextSequence(),
                                position.lastEpoch(), preVote);
                    }
                });
            }
            List<Future<Response>> answers =
                    canvassers.invokeAll(asks, config.electionTimeout().toMillis(),
                            TimeUnit.MILLISECONDS);
            for (Future<Response> answer : answers) {
                Response response = resultOf(answer);
                if (response instanceof Response.Vote vote) {
                    if (preVote && vote.epoch() >= epoch) {
                        // Somebody is already in the epoch being contested, or past it. Nobody has
                        // voted here yet, so it may have a leader: one that was promoted by hand,
                        // which takes an epoch without asking for votes. Going on to win the same
                        // epoch would make two leaders in it, whose records nothing tells apart
                        // afterwards. That holds whether or not the broker saying so would vote for
                        // this one. The next attempt is for the epoch after.
                        latestEpochHeardOf = Math.max(latestEpochHeardOf, vote.epoch());
                        return false;
                    }
                    if (vote.granted()) {
                        if (couldFollow(vote)) {
                            granted.add(vote.voterId());
                        }
                    } else if (vote.epoch() > epoch) {
                        // Somebody is further ahead than the epoch being contested. Stand down and
                        // adopt it rather than keep asking; this election cannot be won. An equal
                        // epoch, in this round, is only a voter that chose another.
                        observeHigherEpoch(vote.epoch());
                        return false;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            canvassers.shutdownNow();
        }

        boolean won = cluster.isDecidedBy(granted);
        Set<String> counted = Set.copyOf(granted);
        LOG.fine(() -> (preVote ? "pre-vote" : "vote") + " for epoch " + epoch + ": " + counted
                + (won ? " is" : " is not") + " a majority of " + cluster);
        return won;
    }

    /**
     * Whether a broker that votes for this one could then follow it.
     *
     * <p>A broker that writes a newer log format than the others read can win their votes and not
     * keep one of them as a follower. It would lead nobody, and the record that opens its
     * leadership would put its log ahead of theirs, so that none of them could be elected in its
     * place. So in the middle of an upgrade that changes the format it leaves the leading to an
     * older broker until enough of them have been upgraded. Counting fewer votes than were given
     * can cost an election and can never elect two leaders.
     */
    private boolean couldFollow(Response.Vote vote) {
        int written = manager.logFormat();
        if (vote.logFormat() >= written) {
            votersThatCannotFollow.remove(vote.voterId());
            return true;
        }
        Integer before = votersThatCannotFollow.put(vote.voterId(), vote.logFormat());
        if (before == null || before != vote.logFormat()) {
            LOG.warning(() -> "'" + vote.voterId() + "' would vote for this broker but reads log "
                    + "format " + vote.logFormat() + " and this one writes " + written
                    + ", so its vote is not counted; upgrade it");
        }
        return false;
    }

    private static Response resultOf(Future<Response> answer) {
        if (answer.isCancelled()) {
            return null;
        }
        try {
            return answer.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (java.util.concurrent.ExecutionException e) {
            // A peer that is down, refuses, or answers nonsense is a peer that did not vote. There
            // is nothing else to do about it and nothing to log loudly: losing a peer is the case
            // this whole mechanism exists for.
            return null;
        }
    }

    private void observeHigherEpoch(long epoch) {
        try {
            superseded(epoch, "a voter is in epoch " + epoch);
        } catch (IOException e) {
            LOG.log(Level.SEVERE, "could not record a later epoch", e);
        }
        standAside();
    }

    private void noteAttempt() throws InterruptedException {
        // A fresh randomised wait before the next attempt, so repeated split votes do not repeat in
        // lockstep.
        pause(randomisedTimeoutMillis());
    }

    // ----------------------------------------------------------------------------------------
    // Leading
    // ----------------------------------------------------------------------------------------

    /**
     * Watches this broker's own grip on the cluster.
     *
     * <p>A leader that cannot reach a majority has already stopped acknowledging writes — that is the
     * write concern, and it is what makes a partitioned leader harmless. Standing down on top of that
     * is not needed for safety; it is needed so that clients are told where to go. A broker that goes
     * on claiming leadership after the cluster has moved on answers {@code NOT_LEADER} to nobody and
     * names itself to everybody who asks.
     */
    private void lead() throws InterruptedException {
        pause(Math.min(500, config.electionTimeout().toMillis() / 2));
        if (!running || state != State.LEADER || !config.electsItsLeader()) {
            return;
        }
        // The same question the write concern asks, asked of the same object, so a leader cannot be
        // refusing writes for want of a majority while believing it still has one.
        Membership cluster = membership();
        if (registry.acceptingWrites()) {
            noteContact(config.brokerId());
            return;
        }
        if (sinceContactMillis() < config.electionTimeout().toMillis() * 2) {
            return;
        }
        synchronized (electionLock) {
            if (state != State.LEADER) {
                return;
            }
            LOG.warning(() -> "standing down from epoch " + manager.epoch() + ": "
                    + registry.inContact() + " replica(s) in contact is not a majority of " + cluster);
            try {
                manager.demote("");
            } catch (IOException | IllegalStateException e) {
                LOG.log(Level.SEVERE, "could not stand down cleanly", e);
            }
            registry.leadershipLost();
            believedLeader = "";
            state = State.FOLLOWER;
            noteContact(config.brokerId());
        }
    }

    // ----------------------------------------------------------------------------------------

    /**
     * The cluster this broker is counting against.
     *
     * <p>From the log, by way of the queue manager, not from the configuration -- which is the whole
     * of the milestone in one method. The configuration is consulted only by
     * {@link #adoptBootstrapMembership}, once, on a broker whose log has never held a membership
     * record.
     */
    Membership membership() {
        return manager.membership();
    }

    /** Every member of the cluster but this one, as something to connect to. */
    private List<ReplicationConfig.Peer> otherPeers() {
        List<ReplicationConfig.Peer> others = new ArrayList<>();
        for (Membership.Member member : membership().voters()) {
            if (!member.id().equals(config.brokerId())) {
                others.add(ReplicationConfig.Peer.of(member));
            }
        }
        return others;
    }

    /** Where to fetch from next: the believed leader, or peers in turn until one redirects. */
    private ReplicationConfig.Peer nextTarget() {
        String believed = believedLeader;
        if (!believed.isEmpty() && !believed.equals(config.brokerId())) {
            Membership.Member member = membership().find(believed);
            if (member != null) {
                return ReplicationConfig.Peer.of(member);
            }
        }
        if (!config.electsItsLeader()) {
            return config.leaderHost() == null
                    ? null
                    : new ReplicationConfig.Peer("leader", config.leaderHost(), config.leaderPort());
        }
        List<ReplicationConfig.Peer> others = otherPeers();
        if (others.isEmpty()) {
            // No membership yet: a joining broker, which knows only the seeds it was given. It
            // fetches from them exactly as it would from a member, and is redirected to the leader
            // by the ordinary NOT_LEADER refusal; the membership record arrives with the log.
            others = config.otherPeers();
        }
        if (others.isEmpty()) {
            return null;
        }
        return others.get(Math.floorMod(nextPeerToTry++, others.size()));
    }

    private void stepDown(String why) throws IOException {
        if (state == State.LEADER && manager.role() == ReplicationRole.LEADER) {
            LOG.warning(() -> "standing down from epoch " + manager.epoch() + ": " + why);
            manager.demote("");
            registry.leadershipLost();
        }
        state = State.FOLLOWER;
        closeLink();
    }

    /**
     * Records that this broker is being served by {@code target}, so a refused client can be sent on.
     *
     * <p>Only in a cluster that elects. In a fixed-role deployment the peer is a synthetic entry
     * standing for "the configured address" and its id is not a broker's name, so writing it down
     * would replace the real leader's name — taken from the {@code EpochBegin} record, which is
     * authoritative — with a placeholder. The first run of the full suite after this hint was added
     * found exactly that.
     */
    private void noteLeaderServing(ReplicationConfig.Peer target) {
        if (config.electsItsLeader()) {
            manager.observeLeader(target.id());
        }
    }

    private void noteContact(String leaderId) {
        lastLeaderContactMillis = System.currentTimeMillis();
        if (leaderId != null && !leaderId.isBlank()) {
            believedLeader = leaderId;
        }
    }

    /**
     * Whether this broker is entitled to stand for election at all.
     *
     * <p>A broker whose log holds no membership record does not know who is in the cluster, and
     * {@link Membership#isDecidedBy} answers "yes" for an empty cluster -- correctly, because a
     * standalone broker decides everything alone. A joining broker reading that answer would win an
     * election by itself while the cluster it is joining is still running, which is two leaders in
     * one epoch. So the question is asked here instead, where the answer is "not until somebody has
     * told me what the cluster is".
     *
     * <p>A broker removed from the cluster is in the same position from the other end: it holds a
     * membership that no longer names it. It has the record, so it knows it is not a voter, and a
     * broker that is not a voter cannot win -- the others will refuse it -- so standing would be a
     * storm of refused elections rather than a safety problem. It is stopped here because a refused
     * election still raises nobody's epoch but costs everybody a round of connections.
     */
    private boolean standingIsPossible() {
        Membership cluster = membership();
        return !cluster.isEmpty() && cluster.isVoter(config.brokerId());
    }

    private boolean hasLeaderContact() {
        return sinceContactMillis() < config.electionTimeout().toMillis();
    }

    private long sinceContactMillis() {
        return System.currentTimeMillis() - lastLeaderContactMillis;
    }

    /**
     * The election timeout for one attempt, spread over a range.
     *
     * <p>Between one and two times the configured timeout. Without the spread, every follower that
     * lost the same leader stands at the same moment, each votes for itself, nobody gets a majority,
     * and the cluster repeats that until the randomness it does not have saves it.
     */
    private long randomisedTimeoutMillis() {
        long base = config.electionTimeout().toMillis();
        return base + random.nextLong(base);
    }

    private int readTimeoutMillis() {
        return (int) (config.fetchWait().toMillis() + READ_TIMEOUT_MARGIN_MILLIS);
    }

    /**
     * Who to believe in after {@code target} has refused a fetch, or nothing.
     *
     * <p>Nothing covers two cases that look different and are not. A refusal that names nobody is a
     * broker that does not know who leads; a refusal that names <em>the refusing broker itself</em>
     * is a broker whose record of the leadership has not caught up with its role, which happens for
     * real -- replay sets {@code leaderId} from the {@code EpochBegin} record, so an ex-leader that
     * is restarted comes up as a follower naming itself until it has fetched from somebody. Both
     * answers say the same thing about where to go next, which is "somewhere else". Believing the
     * second would have a follower ask the same broker the same question for ever, and the broker
     * answering it cannot break the loop either, because it is telling the truth as it has it.
     */
    static String leaderToBelieveAfter(String refusal, String target) {
        String named = leaderNamedIn(refusal);
        return named.equals(target) ? "" : named;
    }

    /** Who a {@code NOT_LEADER} refusal named, if it named anybody. */
    private static String leaderNamedIn(String message) {
        int start = message.indexOf("the leader is '");
        if (start < 0) {
            return "";
        }
        int from = start + "the leader is '".length();
        int end = message.indexOf('\'', from);
        return end < 0 ? "" : message.substring(from, end);
    }

    /** Waits, unless this node is stopping, in which case it returns at once. */
    private void pause(long millis) throws InterruptedException {
        synchronized (shutdown) {
            if (!running) {
                return;
            }
            shutdown.wait(millis);
        }
    }

    private void sleepQuietly(long millis) {
        try {
            pause(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeLink() {
        ReplicationLink link = current;
        if (link != null) {
            link.close();
        }
    }

    /**
     * Stops this node and waits for its thread to finish.
     *
     * <p>Deliberately without {@link Thread#interrupt()}: see {@link #shutdown}. The thread is
     * blocked on either a socket read or a wait, and closing the socket ends the first while waking
     * the monitor ends the second, so an interrupt would buy nothing and could cost the log.
     *
     * <p>Waits rather than abandoning the thread, because it may be in the middle of applying a
     * batch, and whoever closes this is about to close the queue manager underneath it.
     */
    @Override
    public void close() {
        synchronized (shutdown) {
            running = false;
            shutdown.notifyAll();
        }
        closeLink();
        try {
            thread.join(10_000);
            if (thread.isAlive()) {
                LOG.severe("the consensus thread did not stop; not interrupting it, because that "
                        + "would close the log's channel. Something is blocked.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
