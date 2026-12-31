package com.relaymq.server.replication;

import com.relaymq.core.Membership;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;
import com.relaymq.protocol.VersionRange;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The replication layer as the rest of the broker sees it.
 *
 * <p>One object whether this broker is standalone, a leader or a follower, so that nothing outside
 * this package has to ask which it is before calling. A standalone broker gets an instance whose
 * {@link #acceptingWrites()} is always true and whose registry counts nobody, and the write path
 * then needs no conditional at all.
 *
 * <h2>Write concern</h2>
 *
 * <p>A leader configured with {@code minimumReplicas > 0} does not acknowledge a persistent write
 * until that many replicas hold it, and one that was elected waits for a majority of its cluster.
 * That is the whole point of running replicas: an acknowledgement
 * that only one machine has seen is an acknowledgement that machine's disk can take with it. The
 * wait itself is {@link WriteConcern}, the same for every protocol. The
 * cost is latency — a put waits for a network round trip to a replica's {@code fsync} — and the
 * honest trade is stated in the README rather than hidden behind a default.
 */
public final class ReplicationService implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(ReplicationService.class.getName());

    /** How long a write waits for replicas before it is refused. */
    private static final long WRITE_CONCERN_TIMEOUT_MILLIS = 10_000;

    /**
     * How many fetches may be parked at once.
     *
     * <p>A parked fetch holds no thread — see {@link #parkFetch} — so this bounds bookkeeping rather
     * than capacity, and is generous. It is a cap at all so that a broker cannot be made to hold an
     * unbounded number of waiters by something opening connections and asking to wait on each.
     */
    public static final int DEFAULT_PARKED_FETCH_LIMIT = 64;

    private final ReplicationConfig config;
    private final QueueManager manager;
    private final ReplicaRegistry registry;

    private final int parkedFetchLimit;

    /** Guards {@link #logEnd} and {@link #fetchWaiters}. */
    private final Object logGrew = new Object();

    /**
     * Where the log ended as of the last append, kept here rather than read from the queue manager.
     *
     * <p>A parked fetch must not call into the queue manager while holding {@link #logGrew}: the
     * append listener runs with the queue manager's lock held and takes {@code logGrew}, so a waiter
     * that took them in the other order would deadlock every writer on the broker. Keeping the number
     * here means the waiter needs one lock and the writer needs the other in a fixed order.
     */
    private volatile long logEnd;

    /** Fetches waiting for the log to grow. Guarded by {@link #logGrew}. */
    private final java.util.Set<Runnable> fetchWaiters = new java.util.LinkedHashSet<>();

    private volatile ConsensusNode node;
    private volatile boolean started;

    /** The protocol versions this broker offers the ones it connects to. */
    private final VersionRange versions;

    public ReplicationService(ReplicationConfig config, QueueManager manager, int parkedFetchLimit) {
        this(config, manager, parkedFetchLimit, VersionRange.SPOKEN);
    }

    public ReplicationService(ReplicationConfig config, QueueManager manager,
                              VersionRange versions) {
        this(config, manager, DEFAULT_PARKED_FETCH_LIMIT, versions);
    }

    private ReplicationService(ReplicationConfig config, QueueManager manager, int parkedFetchLimit,
                               VersionRange versions) {
        this.versions = versions;
        this.config = config;
        this.manager = manager;
        this.parkedFetchLimit = Math.max(0, parkedFetchLimit);
        this.registry = new ReplicaRegistry(
                config.minimumReplicas(), config.replicaLeaseTimeout().toMillis());
        this.logEnd = manager.nextSequence();
        manager.onLogAppend(sequence -> {
            List<Runnable> woken;
            synchronized (logGrew) {
                logEnd = sequence;
                if (fetchWaiters.isEmpty()) {
                    return;
                }
                woken = List.copyOf(fetchWaiters);
                fetchWaiters.clear();
            }
            for (Runnable waiter : woken) {
                waiter.run();
            }
        });
    }

    public ReplicationService(ReplicationConfig config, QueueManager manager) {
        this(config, manager, DEFAULT_PARKED_FETCH_LIMIT);
    }

    /** A service for a broker with no replication configured. */
    public static ReplicationService standalone(QueueManager manager) {
        return new ReplicationService(ReplicationConfig.standalone(), manager);
    }

    public ReplicationConfig config() {
        return config;
    }

    public ReplicaRegistry registry() {
        return registry;
    }

    public boolean isReplicating() {
        return config.isReplicating();
    }

    /**
     * Establishes this broker's role.
     *
     * <p>A leader writes an {@code EpochBegin} record, which is how a replica that reconnects learns
     * it is following a different epoch than before. A follower starts its fetch loop. A standalone
     * broker does neither, and its log stays free of records that exist only for replication.
     */
    public void start() throws IOException {
        if (started) {
            throw new IllegalStateException("replication has already started");
        }
        started = true;
        if (!config.isReplicating()) {
            return;
        }
        if (config.electsItsLeader()) {
            // Nobody starts with authority in a cluster that elects: the first election decides, and
            // a broker that assumed leadership on start-up would be a second leader every time one
            // was restarted.
            if (manager.role() == ReplicationRole.LEADER) {
                manager.demote("");
            }
            // The configuration is consulted exactly here and never again. A founding member adopts
            // the list it was given; a joining one adopts nothing and waits to be told. From the
            // first membership record onwards the log is the authority, which is what makes the
            // cluster changeable without stopping it -- and what makes editing the file afterwards a
            // no-op rather than a hazard.
            boolean founded = manager.bootstrapMembership(config.bootstrapMembership());
            Membership cluster = manager.membership();
            registry.useMembership(cluster, config.brokerId());
            ConsensusNode consensus = new ConsensusNode(config, manager, registry, versions);
            consensus.onLeadership(this::finishInheritedChange);
            this.node = consensus;
            consensus.start();
            if (cluster.isEmpty()) {
                LOG.info(() -> "broker " + config.brokerId() + " is waiting to be added to a "
                        + "cluster; it will fetch from " + config.otherPeers() + " and take no part "
                        + "in an election until a membership record tells it what the cluster is");
            } else {
                LOG.info(() -> "broker " + config.brokerId()
                        + (founded ? " founded " : " rejoined ") + "a cluster of " + cluster
                        + "; a write must reach a majority of it, this broker included");
            }
            return;
        }
        if (config.isFollower()) {
            if (manager.role() == ReplicationRole.LEADER) {
                // A broker started as a follower whose data directory was last written by a leader:
                // ordinary after a failover is reversed. Standing down first is what makes its log
                // safe to overwrite from the leader's.
                manager.demote(config.leaderHost() + ":" + config.leaderPort());
            }
            ConsensusNode follower = new ConsensusNode(config, manager, registry, versions);
            this.node = follower;
            follower.start();
        } else {
            long epoch = manager.beginEpoch(config.brokerId());
            LOG.info(() -> "broker " + config.brokerId() + " leads epoch " + epoch
                    + ", requiring " + config.minimumReplicas() + " replica(s) per write");
        }
    }

    /**
     * Answers another broker's request for this one's vote.
     *
     * <p>A broker with no cluster configured refuses: it was never told who else is in the cluster,
     * so it cannot know whether the asker belongs to one, and a vote from a broker that is not a
     * member is a vote that corrupts the arithmetic every other member is doing.
     */
    public Response.Vote vote(Command.RequestVote request) throws IOException {
        ConsensusNode consensus = node;
        if (consensus == null || !config.electsItsLeader()) {
            return new Response.Vote(manager.epoch(), false, config.brokerId(),
                    "this broker is not a member of a cluster that elects its leader",
                    manager.logFormat());
        }
        Membership cluster = manager.membership();
        if (cluster.isEmpty()) {
            // This broker has not been told what the cluster is, so it cannot say whether the asker
            // belongs to one. A joining broker is in this state until the leader ships it the
            // membership record, and a vote it gave meanwhile would be a vote counted by brokers
            // arriving at a majority it has no way to compute.
            return new Response.Vote(manager.epoch(), false, config.brokerId(),
                    "this broker does not yet know who is in the cluster", manager.logFormat());
        }
        if (!cluster.isVoter(request.candidateId())) {
            return new Response.Vote(manager.epoch(), false, config.brokerId(),
                    "'" + request.candidateId() + "' is not a member of " + cluster,
                    manager.logFormat());
        }
        return consensus.vote(request);
    }

    /**
     * Stands this broker down if a replica asking to be served is in a later epoch than it leads.
     *
     * <p>Such a replica will take nothing from this broker again, and this broker would otherwise
     * never learn why it stopped asking for more. It is a broker that voted in an election nobody won,
     * or that was promoted by hand beside a leader still running. Only a voter is believed: a broker
     * outside the cluster has no say in who leads it.
     * And only a leader acts on it: a follower that moved to a later epoch than its leader's would be
     * another replica that follows nobody.
     */
    public void standDownIfSuperseded(String replicaId, long epoch) throws IOException {
        ConsensusNode consensus = node;
        if (epoch > manager.epoch() && manager.role() == ReplicationRole.LEADER && consensus != null
                && config.electsItsLeader() && manager.membership().isVoter(replicaId)) {
            consensus.superseded(epoch, "replica '" + replicaId + "' is in epoch " + epoch);
        }
    }

    /**
     * Arranges for {@code onGrowth} to run once the log passes {@code fromSequence}.
     *
     * <p>No thread is held. An earlier version of this blocked a broker thread until the log grew,
     * which was wrong for a reason worth recording: the broker pins each connection to one of its
     * threads for that connection's lifetime, so a replica parked for two seconds also stalled every
     * client connection that happened to be pinned to the same thread. Parking has to be a
     * registration, exactly as a consumer's waiting {@code Get} is.
     *
     * <p>{@code onGrowth} runs on the thread that appended the record, with the queue manager's lock
     * held. It must therefore do nothing but hand the work to an executor: anything that blocks, or
     * that calls back into the queue manager, would stall or deadlock every writer on the broker.
     *
     * @return true if it was parked; false if there is already something to send, or the cap is
     *         reached, in which case the caller should answer now
     */
    public boolean parkFetch(long fromSequence, Runnable onGrowth) {
        if (parkedFetchLimit == 0) {
            return false;
        }
        synchronized (logGrew) {
            if (logEnd > fromSequence) {
                return false;
            }
            if (fetchWaiters.size() >= parkedFetchLimit) {
                return false;
            }
            fetchWaiters.add(onGrowth);
            return true;
        }
    }

    /** Takes a parked fetch off the list, because it timed out or its connection went away. */
    public void unparkFetch(Runnable onGrowth) {
        synchronized (logGrew) {
            fetchWaiters.remove(onGrowth);
        }
    }

    /** How many replicas are parked on a fetch right now. */
    public int parkedFetches() {
        synchronized (logGrew) {
            return fetchWaiters.size();
        }
    }

    /** Records that a replica asked for records from this position. */
    public void recordFetch(String replicaId, long fromSequence) {
        registry.recordFetch(replicaId, fromSequence);
    }

    /**
     * Whether a write may be attempted at all.
     *
     * <p>Checked before the write rather than only after it, so a leader that has lost its replicas
     * refuses in a millisecond instead of accepting the work, forcing it to disk, and then refusing
     * ten seconds later having already written it.
     */
    public boolean acceptingWrites() {
        return registry.acceptingWrites();
    }

    /**
     * Whether writes on this broker have to reach replicas before they are acknowledged.
     *
     * <p>Asked of the membership in force and not of the configuration, so the answer can change while
     * the broker runs: see {@link ReplicaRegistry#needsReplicas}.
     */
    public boolean writeConcernApplies() {
        return registry.needsReplicas();
    }

    /** Whether they do or might come to, because this broker is in a cluster that can be added to. */
    boolean mayEverNeedReplicas() {
        return config.electsItsLeader() || writeConcernApplies();
    }

    /** Whether the write ending at {@code sequence} has reached the replicas it needs. */
    public boolean isReplicated(long sequence) {
        return registry.isReplicated(sequence);
    }

    /**
     * Registers {@code onReplicated} to run when that write reaches its replicas, or
     * {@code onAbandoned} if this broker stops leading first. A client's write goes through
     * {@link WriteConcern}, which knows in what order to ask the rest.
     */
    public void awaitReplication(long sequence, Runnable onReplicated, Runnable onAbandoned) {
        registry.awaitReplication(sequence, onReplicated, onAbandoned);
    }

    /** Stops waiting on a write, because it timed out or was answered another way. */
    public void cancelReplicationWait(Runnable onReplicated) {
        registry.cancelWait(onReplicated);
    }

    /** How long a write waits for its replicas before the client is told it was not acknowledged. */
    public long writeConcernTimeoutMillis() {
        return WRITE_CONCERN_TIMEOUT_MILLIS;
    }

    /** Why a write may not be attempted now, for a client, or null if it may. */
    public String refusal() {
        if (acceptingWrites()) {
            return null;
        }
        return "this broker requires " + registry.minimumReplicas()
                + " replica(s) to hold a write before acknowledging it, and "
                + registry.inContact() + " are in contact; "
                + "writes are refused until a replica catches up";
    }

    /** This broker's replication state, for the {@code replication} command. */
    /**
     * The consensus counters, which say what this broker has <em>done</em> rather than what it is.
     *
     * <p>{@link Response.Replication} answers the state question -- who leads, at what epoch, how far
     * behind each replica is -- and a state is all a human operator needs. A counter answers the
     * other question: how often. An epoch of 47 says nothing by itself; 47 elections in an hour says
     * the cluster is flapping, and that is only visible as a rate over a counter.
     *
     * @param elections      leaderships this broker has stood for, won or lost
     * @param recordsApplied log records accepted from a leader
     * @param reseeds        times this broker was told to discard its log and start again
     */
    public record ConsensusCounters(long elections, long recordsApplied, long reseeds) {

        static final ConsensusCounters NONE = new ConsensusCounters(0, 0, 0);
    }

    /** Zeroes when this broker does not elect its leader; there is nothing to count. */
    public ConsensusCounters consensusCounters() {
        ConsensusNode consensus = node;
        return consensus == null
                ? ConsensusCounters.NONE
                : new ConsensusCounters(consensus.elections(), consensus.recordsApplied(),
                        consensus.reseeds());
    }

    public Response.Replication status() {
        QueueManager.ReplicationState state = manager.replicationState();
        ConsensusNode consensus = node;
        boolean leader = state.role() == ReplicationRole.LEADER;
        List<Response.ReplicaPosition> replicas = leader
                ? registry.positions(state.nextSequence())
                : followerPosition();
        String consensusState;
        if (!config.electsItsLeader()) {
            consensusState = config.isReplicating() ? "fixed" : "standalone";
        } else if (consensus == null) {
            consensusState = "starting";
        } else {
            consensusState = consensus.state().name().toLowerCase(java.util.Locale.ROOT);
        }
        String believedLeader = leader
                ? config.brokerId()
                : (consensus == null || consensus.believedLeader().isEmpty()
                        ? state.leaderId()
                        : consensus.believedLeader());
        return new Response.Replication(
                state.role().name().toLowerCase(java.util.Locale.ROOT),
                state.epoch(),
                believedLeader,
                state.nextSequence(),
                leader && registry.acceptingWrites(),
                registry.minimumReplicas(),
                consensusState,
                manager.votedFor(),
                Math.max(manager.membership().voters().size(), config.peers().size()),
                manager.lastEpoch(),
                replicas);
    }

    /**
     * A follower's own position, reported in the same shape a leader reports its replicas'.
     *
     * <p>So that {@code replication} answers usefully on either broker. On a follower the one entry
     * is this broker itself, measured against the leader it last heard from, which is the number an
     * operator deciding whether to promote needs to see.
     */
    private List<Response.ReplicaPosition> followerPosition() {
        ConsensusNode loop = node;
        if (loop == null) {
            return List.of();
        }
        long observed = loop.observedLeaderNextSequence();
        long here = manager.nextSequence();
        return List.of(new Response.ReplicaPosition(
                config.brokerId(),
                here,
                loop.isConnected() ? 0 : -1,
                observed >= 0 && here >= observed));
    }

    /**
     * Makes this broker the leader.
     *
     * <p>Refused unless this follower holds everything its leader had, because the records it is
     * missing were acknowledged to clients and promoting discards them. {@code force} says that is
     * understood and accepted.
     *
     * @return the new epoch, or empty with a reason if the promotion was refused
     */
    // ----------------------------------------------------------------------------------------
    // Changing who is in the cluster
    // ----------------------------------------------------------------------------------------

    /**
     * How long a joining broker is given to catch up before the change is refused.
     *
     * <p>Expressed in election timeouts rather than seconds, because the election timeout is already
     * this cluster's own statement of what counts as a long time: it is how long a follower waits
     * before deciding its leader is gone. A deployment that tightened it is a deployment on a fast
     * network that expects things to happen quickly, and one that loosened it is the opposite. Fixed
     * seconds here would be a second, unrelated opinion about the same network.
     */
    private long catchUpTimeoutMillis() {
        return config.electionTimeout().toMillis() * 8;
    }

    /** How long each half of a change waits to be committed; see {@link #catchUpTimeoutMillis}. */
    private long commitTimeoutMillis() {
        return config.electionTimeout().toMillis() * 4;
    }

    /** What a membership change did, or why it did nothing. */
    public record MembershipResult(boolean succeeded, String detail, Membership membership) {

        static MembershipResult refused(String why) {
            return new MembershipResult(false, why, Membership.NONE);
        }
    }

    /**
     * Runs the two halves of a membership change, one at a time.
     *
     * <p>A thread of its own because both halves wait: the first for the joint configuration to be
     * committed, the second for the destination. Waiting is the one thing that must not happen on a
     * broker thread -- a connection is pinned to one, so a change that blocked the thread its own
     * replicas fetch on would wait for a commit it had made impossible. Single-threaded because only
     * one change may be in flight; a second is refused rather than queued, since the second would be
     * computed against a membership the first is in the middle of replacing.
     */
    private volatile ExecutorService transitions;

    private final AtomicBoolean changing = new AtomicBoolean();

    /**
     * Adds a broker to the cluster.
     *
     * <p>The broker must already be running and fetching: a member is added to the configuration
     * <em>after</em> it has caught up, never before. The reason is arithmetic rather than tidiness.
     * Adding an empty broker to a cluster of three makes a majority three of four, and the new
     * member holds nothing, so every write from that instant waits for a replica that is hours of
     * log behind. The cluster would be correct and unavailable, which is the failure mode an
     * operator is least likely to expect from a command that says "add".
     */
    public CompletableFuture<MembershipResult> addBroker(Membership.Member joining) {
        MembershipResult unable = whyItCannotChange();
        if (unable != null) {
            return done(unable);
        }
        Membership cluster = manager.membership();
        if (cluster.isVoter(joining.id())) {
            return done(MembershipResult.refused(
                    "'" + joining.id() + "' is already a member of " + cluster));
        }
        return change(cluster.with(joining), joining.id(), "adding " + joining);
    }

    /**
     * Removes a broker from the cluster.
     *
     * <p>Including the leader itself, which is the case worth saying out loud: a leader that removes
     * itself stays leader until the destination configuration is committed and then stands down, so
     * the change it is making is carried out by the authority it is giving up. Doing it the other way
     * round -- standing down first -- would leave the change half done with nobody who knows about it.
     */
    public CompletableFuture<MembershipResult> removeBroker(String leaving) {
        MembershipResult unable = whyItCannotChange();
        if (unable != null) {
            return done(unable);
        }
        Membership cluster = manager.membership();
        if (!cluster.isVoter(leaving)) {
            return done(MembershipResult.refused(
                    "'" + leaving + "' is not a member of " + cluster));
        }
        if (cluster.current().size() == 1) {
            return done(MembershipResult.refused(
                    "'" + leaving + "' is the only broker in the cluster; removing the last one is "
                            + "a shutdown, not a membership change"));
        }
        return change(cluster.without(leaving), null, "removing '" + leaving + "'");
    }

    private static CompletableFuture<MembershipResult> done(MembershipResult result) {
        return CompletableFuture.completedFuture(result);
    }

    /**
     * Why this broker cannot change the membership at all, or null if it can.
     *
     * <p>Asked before anything about the particular broker being added or removed, because
     * otherwise the answer is about the wrong thing: a standalone broker asked to remove
     * {@code broker-2} would say that broker-2 is not a member, which is true and useless. What the
     * operator needs to hear is that this broker has no membership to change.
     */
    private MembershipResult whyItCannotChange() {
        if (!config.electsItsLeader()) {
            return MembershipResult.refused(
                    "this broker is not in a cluster that elects its leader, so it has no membership "
                            + "to change; a fixed-role leader and follower are configured, not voted on");
        }
        if (manager.role() != ReplicationRole.LEADER) {
            return MembershipResult.refused(
                    "only the leader can change the membership, and this broker is a "
                            + manager.role().name().toLowerCase(java.util.Locale.ROOT));
        }
        Membership cluster = manager.membership();
        if (cluster.isEmpty()) {
            return MembershipResult.refused("this broker does not yet know who is in the cluster, "
                    + "so it cannot change it; it is waiting to be added to one");
        }
        if (cluster.isJoint()) {
            return MembershipResult.refused("this cluster is already changing its membership: "
                    + cluster + "; wait for that change to finish");
        }
        return null;
    }

    private CompletableFuture<MembershipResult> change(Membership destination, String catchUp,
            String what) {
        MembershipResult unable = whyItCannotChange();
        if (unable != null) {
            // Asked twice on purpose: once before the particular broker was considered, and again
            // here, because leadership can be lost between the two and the second ask is the one
            // immediately before a record is written.
            return done(unable);
        }
        Membership cluster = manager.membership();
        if (!changing.compareAndSet(false, true)) {
            return done(MembershipResult.refused(
                    "another membership change is already running on this broker"));
        }
        CompletableFuture<MembershipResult> answer = new CompletableFuture<>();
        executor().execute(() -> {
            try {
                answer.complete(run(cluster, destination, catchUp, what));
            } catch (Throwable e) {
                LOG.log(Level.SEVERE, "membership change failed: " + what, e);
                answer.complete(MembershipResult.refused(what + " failed: " + e));
            } finally {
                changing.set(false);
            }
        });
        return answer;
    }

    private synchronized ExecutorService executor() {
        if (transitions == null) {
            transitions = Executors.newSingleThreadExecutor(runnable -> {
                Thread worker = new Thread(runnable, "relaymq-membership-" + config.brokerId());
                worker.setDaemon(true);
                return worker;
            });
        }
        return transitions;
    }

    /**
     * The change itself: catch up, joint, commit, destination, commit, stand down if removed.
     *
     * <p>Every step before the last is abortable and the last is not, which is the shape joint
     * consensus has to have. Up to and including the joint record being committed, giving up leaves
     * the cluster working under a rule both lists agree on. After the destination record is
     * committed there is nothing to give up: the change has happened. The gap between the two is the
     * one an operator should know about, and it is reported rather than hidden -- a leader that dies
     * holding a committed joint configuration leaves its successor in it, and the successor finishes
     * the change on its own.
     */
    private MembershipResult run(Membership from, Membership destination, String catchUp, String what)
            throws IOException, InterruptedException {
        LOG.warning(() -> "membership change: " + what + ", from " + from + " to " + destination);

        if (catchUp != null) {
            String behind = awaitCaughtUp(catchUp);
            if (behind != null) {
                return MembershipResult.refused(behind);
            }
        }

        Membership joint = from.jointWith(destination);
        long jointAt = appendMembership(joint, "joint configuration");
        // The wait is the step, not a politeness before it. Writing the destination without it would
        // let the new list alone decide things while brokers that never received the joint record
        // were still deciding under the old one -- which is the pair of disjoint majorities this
        // whole procedure exists to prevent, arrived at by a different route.
        //
        // No test fails when this wait is removed, and none can: in a run where nothing fails the
        // joint record commits in milliseconds and both orders produce the same log. The difference
        // shows only when a broker dies between the two records. Recorded in the README rather than
        // papered over with a test that would pass either way.
        if (!awaitCommitted(jointAt)) {
            // The joint record is written and in force, and cannot be taken back by writing the old
            // configuration again: that would itself be a membership change needing a majority of
            // both lists, which is exactly what is not available. The cluster is correct in this
            // state -- both lists must agree on everything, so nothing contradictory can be decided
            // -- but it needs a majority of both to make progress, and an operator has to know.
            return new MembershipResult(false, "the joint configuration " + joint
                    + " was written but not committed within " + commitTimeoutMillis()
                    + "ms. The cluster is safe and is still accepting writes that reach a majority "
                    + "of both lists; it is not finished. Bring the missing brokers back, or promote "
                    + "by hand once a majority of both lists is reachable.", joint);
        }

        long settledAt = appendMembership(destination, "new configuration");
        if (!awaitCommitted(settledAt)) {
            return new MembershipResult(false, "the new configuration " + destination
                    + " was written but not committed within " + commitTimeoutMillis()
                    + "ms; the cluster is now using it and the joint rule no longer applies, so this "
                    + "is a report about replication lag rather than an incomplete change.",
                    destination);
        }

        if (!destination.isVoter(config.brokerId())) {
            // The last act of a leader that removed itself. Done after the destination is committed,
            // so the cluster it is leaving already agrees that it has left.
            LOG.warning(() -> "standing down: " + config.brokerId() + " is no longer a member of "
                    + destination);
            uninterrupted(() -> manager.demote(""));
            ConsensusNode loop = node;
            if (loop != null) {
                loop.steppedDown();
            }
        }
        LOG.warning(() -> "membership change finished: the cluster is now " + destination);
        return new MembershipResult(true, what + " finished; the cluster is now " + destination,
                destination);
    }

    /**
     * Finishes a membership change this broker inherited by being elected in the middle of one.
     *
     * <p>A joint configuration is a correct place for a cluster to sit and a poor place for it to
     * stay: everything needs a majority of both lists, so the cluster tolerates fewer failures than
     * either list alone would. The broker that started the change may be the one that died, so
     * finishing it cannot be that broker's responsibility -- it belongs to whoever leads now, which
     * is what this is. Nothing is decided here: the destination was decided when the joint record was
     * written, and this writes the list that record already named.
     *
     * <p>Also where a new leader tells its registry what the cluster is, which is not the same
     * question as what the election counted -- the election is over and the writes are what comes
     * next.
     */
    private void finishInheritedChange() {
        Membership cluster = manager.membership();
        registry.useMembership(cluster, config.brokerId());
        if (!cluster.isJoint()) {
            return;
        }
        if (!changing.compareAndSet(false, true)) {
            return;
        }
        Membership destination = Membership.of(cluster.current());
        executor().execute(() -> {
            try {
                LOG.warning(() -> "elected into an unfinished membership change " + cluster
                        + "; finishing it");
                long settledAt = appendMembership(destination, "inherited new configuration");
                if (!awaitCommitted(settledAt)) {
                    LOG.warning(() -> "the inherited change to " + destination + " is written and in "
                            + "force but not yet committed; it will commit as replicas catch up");
                }
                if (!destination.isVoter(config.brokerId())) {
                    LOG.warning(() -> "standing down: " + config.brokerId()
                            + " is not a member of " + destination);
                    uninterrupted(() -> manager.demote(""));
                    ConsensusNode loop = node;
                    if (loop != null) {
                        loop.steppedDown();
                    }
                }
            } catch (IOException | IllegalStateException e) {
                LOG.log(Level.SEVERE, "could not finish the inherited membership change", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                changing.set(false);
            }
        });
    }

    /** A step of a membership change that writes to the log. */
    @FunctionalInterface
    private interface Step {
        void run() throws IOException;
    }

    /** Held while a membership change is writing, and by {@link #close} to interrupt its waits. */
    private final Object changeWriting = new Object();

    /**
     * Writes to the log on the one thread here that is stopped by an interrupt.
     *
     * <p>An interrupt that reaches a thread in the middle of a write closes the log's file for good,
     * and one that arrived before it does the same at the first byte. So {@link #close} waits for a
     * write to finish, and a change that has been interrupted writes nothing more.
     */
    private void uninterrupted(Step step) throws IOException, InterruptedException {
        synchronized (changeWriting) {
            if (Thread.interrupted()) {
                throw new InterruptedException("stopped before writing to the log");
            }
            step.run();
        }
    }

    private long appendMembership(Membership next, String which)
            throws IOException, InterruptedException {
        long[] written = new long[1];
        uninterrupted(() -> written[0] = manager.changeMembership(next));
        long sequence = written[0];
        registry.useMembership(next, config.brokerId());
        LOG.info(() -> "wrote the " + which + " " + next + " at record " + sequence);
        return sequence;
    }

    /**
     * Waits until a majority -- under whatever rule is now in force -- holds everything up to here.
     *
     * <p>Registered rather than polled, and registered before the first check, so a position that
     * advances between the two is caught by the registration instead of missed by it. This is the
     * same bargain every write makes; the difference is that this caller has a thread to spare and
     * so can afford to block on it.
     */
    private boolean awaitCommitted(long sequence) throws InterruptedException {
        long through = sequence + 1;
        CountDownLatch committed = new CountDownLatch(1);
        Runnable release = committed::countDown;
        // Abandoned is not committed, and there is nothing more to wait for.
        AtomicBoolean abandoned = new AtomicBoolean();
        registry.awaitReplication(through, release, () -> {
            abandoned.set(true);
            committed.countDown();
        });
        try {
            if (registry.isReplicated(through)) {
                return true;
            }
            return committed.await(commitTimeoutMillis(), TimeUnit.MILLISECONDS)
                    && !abandoned.get();
        } finally {
            registry.cancelWait(release);
        }
    }

    /**
     * Waits for a broker that is not yet a member to reach the end of this leader's log.
     *
     * <p>"The end" moves, so this asks for a position within one fetch batch of it rather than for
     * equality, which a busy cluster would never grant. A broker that cannot get that close in half
     * a minute is not going to be helped by being made a voter -- it would simply become a voter that
     * holds up every write -- so the change is refused and says what the gap was.
     *
     * @return null if it caught up, or why it did not
     */
    private String awaitCaughtUp(String joining) throws InterruptedException {
        long timeout = catchUpTimeoutMillis();
        long deadline = System.currentTimeMillis() + timeout;
        long seen = -1;
        while (System.currentTimeMillis() < deadline) {
            long end = manager.nextSequence();
            seen = registry.positionOf(joining);
            if (seen >= 0 && end - seen <= config.fetchBatchRecords()) {
                return null;
            }
            Thread.sleep(50);
        }
        String refusal = registry.refusalOf(joining);
        if (refusal != null) {
            return refusal;
        }
        if (seen < 0) {
            return "'" + joining + "' has never fetched from this broker, so it holds none of the "
                    + "log and cannot be made a voter. Start it with a seed list naming this "
                    + "cluster, check that it can authenticate with the replicate permission, and "
                    + "try again.";
        }
        long behind = manager.nextSequence() - seen;
        return "'" + joining + "' is still " + behind + " record(s) behind after "
                + catchUpTimeoutMillis() + "ms. Adding it now would make every write wait for a "
                + "broker that cannot keep up; let it catch up and try again.";
    }

    public PromotionResult promote(boolean force) throws IOException {
        if (manager.role() == ReplicationRole.LEADER) {
            return PromotionResult.refused("this broker already leads epoch " + manager.epoch());
        }
        ConsensusNode loop = node;
        if (!force && config.electsItsLeader()) {
            // Being level with the leader is no protection here. The others may still be following
            // it, whether or not this broker can hear it, and it goes on acknowledging writes to
            // them; a promoted broker's log counts as the later one from then on, whatever those
            // writes were. An election is what can tell, and the cluster holds one by itself.
            return PromotionResult.refused("this broker is a member of a cluster that elects its "
                    + "leader, and does so by itself when it has lost one. Another broker may be "
                    + "acknowledging writes that this one, once promoted, would have it discard; "
                    + "promote with force to accept that loss");
        }
        long observed = loop == null ? -1 : loop.observedLeaderNextSequence();
        long here = manager.nextSequence();

        if (!force) {
            if (observed < 0) {
                return PromotionResult.refused(
                        "this broker has never reached its leader, so it cannot tell whether it is "
                                + "up to date; promote with force to take over anyway, accepting "
                                + "that any record it never received is lost");
            }
            if (here < observed) {
                return PromotionResult.refused(
                        "this broker's log ends at " + here + " but its leader's ended at " + observed
                                + ", so promoting it would discard " + (observed - here)
                                + " record(s) that were acknowledged to clients; promote with force "
                                + "to accept that loss");
            }
        }

        long lost = observed > here ? observed - here : 0;
        if (loop != null && !config.electsItsLeader()) {
            // In a fixed-role deployment the loop is stopped outright: nothing is going to tell this
            // broker to follow anybody again. In a cluster it keeps running, because it is the thing
            // that will notice if a later epoch appears and stand this broker down.
            loop.close();
            node = null;
        }
        long epoch;
        if (loop != null && config.electsItsLeader()) {
            epoch = loop.promote();
        } else {
            epoch = manager.promote(config.brokerId());
            registry.forgetAll();
        }
        if (lost > 0) {
            LOG.warning(() -> "forced promotion discarded " + lost
                    + " record(s) the old leader had acknowledged");
        }
        return PromotionResult.promoted(epoch, manager.nextSequence(), lost);
    }

    /**
     * The outcome of a promotion.
     *
     * @param epoch       the new epoch, if it happened
     * @param nextSequence where the new leader's log ends
     * @param recordsLost how many acknowledged records a forced promotion discarded
     * @param refusal     why it did not happen, or null
     */
    public record PromotionResult(long epoch, long nextSequence, long recordsLost, String refusal) {

        static PromotionResult refused(String reason) {
            return new PromotionResult(0, 0, 0, reason);
        }

        static PromotionResult promoted(long epoch, long nextSequence, long recordsLost) {
            return new PromotionResult(epoch, nextSequence, recordsLost, null);
        }

        public boolean succeeded() {
            return refusal == null;
        }
    }

    @Override
    public void close() {
        ConsensusNode consensus = node;
        if (consensus != null) {
            consensus.close();
            node = null;
        }
        ExecutorService transitions = this.transitions;
        if (transitions != null) {
            synchronized (changeWriting) {
                transitions.shutdownNow();
            }
        }
    }
}
