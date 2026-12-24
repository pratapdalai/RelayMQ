package com.infymq.server.replication;

import com.infymq.core.QueueManager;
import com.infymq.core.ReplicationRole;
import com.infymq.protocol.Command;
import com.infymq.protocol.Response;

import java.io.IOException;
import java.util.List;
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
 * until that many replicas hold it. That is the whole point of running replicas: an acknowledgement
 * that only one machine has seen is an acknowledgement that machine's disk can take with it. The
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

    public ReplicationService(ReplicationConfig config, QueueManager manager, int parkedFetchLimit) {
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
            ConsensusNode consensus = new ConsensusNode(config, manager, registry);
            this.node = consensus;
            consensus.start();
            LOG.info(() -> "broker " + config.brokerId() + " joined a cluster of "
                    + config.peers().size() + "; a write must reach " + config.quorum()
                    + " of them, this broker included");
            return;
        }
        if (config.isFollower()) {
            if (manager.role() == ReplicationRole.LEADER) {
                // A broker started as a follower whose data directory was last written by a leader:
                // ordinary after a failover is reversed. Standing down first is what makes its log
                // safe to overwrite from the leader's.
                manager.demote(config.leaderHost() + ":" + config.leaderPort());
            }
            ConsensusNode follower = new ConsensusNode(config, manager, registry);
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
                    "this broker is not a member of a cluster that elects its leader");
        }
        if (config.peer(request.candidateId()).isEmpty()) {
            return new Response.Vote(manager.epoch(), false, config.brokerId(),
                    "'" + request.candidateId() + "' is not a member of this broker's cluster");
        }
        return consensus.vote(request);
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

    /** Whether writes on this broker have to reach replicas before they are acknowledged. */
    public boolean writeConcernApplies() {
        return registry.minimumReplicas() > 0;
    }

    /** Whether the write ending at {@code sequence} has reached the replicas it needs. */
    public boolean isReplicated(long sequence) {
        return registry.isReplicated(sequence);
    }

    /** Registers {@code onReplicated} to run when that write reaches its replicas. */
    public void awaitReplication(long sequence, Runnable onReplicated) {
        registry.awaitReplication(sequence, onReplicated);
    }

    /** Stops waiting on a write, because it timed out or was answered another way. */
    public void cancelReplicationWait(Runnable onReplicated) {
        registry.cancelWait(onReplicated);
    }

    /** How long a write waits for its replicas before the client is told it was not acknowledged. */
    public long writeConcernTimeoutMillis() {
        return WRITE_CONCERN_TIMEOUT_MILLIS;
    }

    /** Explains, for a client, why a write was refused. */
    public String unreplicatedMessage() {
        return "this broker requires " + registry.minimumReplicas()
                + " replica(s) to hold a write before acknowledging it, and "
                + registry.inContact() + " are in contact; "
                + "writes are refused until a replica catches up";
    }

    /** This broker's replication state, for the {@code replication} command. */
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
                config.peers().size(),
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
    public PromotionResult promote(boolean force) throws IOException {
        if (manager.role() == ReplicationRole.LEADER) {
            return PromotionResult.refused("this broker already leads epoch " + manager.epoch());
        }
        ConsensusNode loop = node;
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
        long epoch = manager.promote(config.brokerId());
        registry.forgetAll();
        if (loop != null && config.electsItsLeader()) {
            loop.assumedLeadership();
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
    }
}
