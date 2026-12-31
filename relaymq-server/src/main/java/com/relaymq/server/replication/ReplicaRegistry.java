package com.relaymq.server.replication;

import com.relaymq.core.Membership;
import com.relaymq.protocol.Response;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * What the leader knows about its replicas, and what that lets it promise.
 *
 * <h2>Position comes from the fetch, not from a separate report</h2>
 *
 * <p>A replica asking for record N has told the leader it holds everything below N on disk; it
 * would not ask otherwise. Deriving the position from the request means there is no second message
 * that could be lost, delayed, or sent optimistically, and therefore no way for a replica's claimed
 * position to be ahead of its real one. A broker that over-reports a replica is a broker that
 * acknowledges writes which have not been replicated.
 *
 * <h2>Two separate questions</h2>
 *
 * <p>{@link #acceptingWrites()} asks whether enough replicas are <em>in contact</em>, and is checked
 * before a write is attempted. {@link #isReplicated} asks whether enough replicas have
 * <em>received</em> a particular write, and is checked after. The first exists so that a leader
 * which has lost its replicas refuses quickly and plainly rather than making every client wait for
 * a timeout before being refused anyway.
 *
 * <h2>Waiting is a registration</h2>
 *
 * <p>{@link #awaitReplication} registers a callback rather than blocking. An earlier version blocked
 * the thread handling the write, and the demo it was written for found the bug within three
 * messages: the broker pins each connection to one of its threads, so a put that blocked waiting for
 * a replica could be sitting on the very thread that connection's fetches arrive on. The write was
 * replicated; the client was told it was not.
 *
 * <h2>A number, or a majority</h2>
 *
 * <p>There are two rules here and which one applies depends on how the cluster is configured. A
 * fixed-role deployment -- a leader told it is the leader, with followers told where to find it --
 * counts replicas: {@code minimumReplicas} of them, whoever they are, because there is no cluster
 * list and no election for a count to have to agree with. A cluster that elects its own leader
 * instead asks {@link Membership#isDecidedBy}, which counts <em>which</em> brokers rather than how
 * many.
 *
 * <p>The difference matters only while the membership is changing, and that is exactly when it
 * matters most. During a joint configuration a write must reach a majority of the list being left
 * behind <em>and</em> a majority of the list being moved to, and no single number expresses that:
 * three replicas out of five can be a majority of both lists or of neither, depending on which
 * three. Counting would let a write be acknowledged that a successor elected under the other list
 * had never seen.
 */
public final class ReplicaRegistry {

    /** A replica's last known position, as of its last fetch. */
    public record Replica(String id, long acknowledgedSequence, long lastContactMillis) {
    }

    private final int minimumReplicas;
    private final long leaseTimeoutMillis;

    /**
     * The cluster this leader is counting against, or {@link Membership#NONE} to count by number.
     *
     * <p>Volatile and replaced wholesale rather than mutated: it changes when a membership record is
     * applied, which happens on whichever thread drove that apply, and it is read on every fetch and
     * every write by all the others. A membership is a small immutable value, so publishing a new
     * one is a single reference write and a reader sees one configuration or the next, never half.
     */
    private volatile Membership membership = Membership.NONE;

    /** This broker's own name, which counts towards a majority without being a replica. */
    private volatile String leaderId = "";

    private final Map<String, Replica> replicas = new ConcurrentHashMap<>();

    /** Replicas this leader will not serve, and why, until each is next served. */
    private final Refusals refusals = new Refusals();

    /** Guards {@link #waiters}. */
    private final Object progress = new Object();

    /** Writes waiting to be replicated, by what to run when they are. */
    private final Map<Runnable, Waiter> waiters = new java.util.LinkedHashMap<>();

    /** The sequence a write is waiting for, and what to run if this broker stops leading first. */
    private record Waiter(long sequence, Runnable onAbandoned) {
    }

    public ReplicaRegistry(int minimumReplicas, long leaseTimeoutMillis) {
        if (minimumReplicas < 0) {
            throw new IllegalArgumentException("minimumReplicas must not be negative");
        }
        this.minimumReplicas = minimumReplicas;
        this.leaseTimeoutMillis = leaseTimeoutMillis;
    }

    /**
     * Tells this registry which cluster it is counting against.
     *
     * <p>Called when a membership record takes effect, and with {@link Membership#NONE} for a
     * deployment that has no cluster list. Any write already waiting is re-examined immediately
     * afterwards, because a change can satisfy one: a cluster of five becoming a cluster of three
     * lowers what a majority is, and a write that was one replica short is suddenly replicated. The
     * alternative is a write that waits for a majority that no longer exists.
     */
    public void useMembership(Membership membership, String leaderId) {
        // The name first: a cluster of this broker alone is a majority only once it is known which
        // broker this is.
        this.leaderId = leaderId == null ? "" : leaderId;
        this.membership = membership == null ? Membership.NONE : membership;
        releaseSatisfiedWaiters();
    }

    public Membership membership() {
        return membership;
    }

    /**
     * Records that a replica has asked for records from {@code fromSequence}.
     *
     * <p>A position never goes backwards here even if a replica asks for an earlier record, which it
     * does after repairing divergence. The replica genuinely has less than it did, but the leader
     * has already counted the higher position towards acknowledgements it has given out, and
     * pretending otherwise would not take those acknowledgements back. What it would do is make a
     * later write appear replicated when it is not. The honest accounting is that a repaired replica
     * is behind, so its position does fall — see {@link #resetPosition}.
     */
    public void recordFetch(String replicaId, long fromSequence) {
        refusals.forget(replicaId);
        replicas.compute(replicaId, (id, existing) -> {
            long position = existing == null
                    ? fromSequence
                    : Math.max(existing.acknowledgedSequence(), fromSequence);
            return new Replica(id, position, System.currentTimeMillis());
        });
        releaseSatisfiedWaiters();
    }

    /**
     * Moves a replica's position back, because it discarded records.
     *
     * <p>Called when a replica is seen to have diverged. Acknowledgements the leader already gave
     * out cannot be withdrawn, but every one it gives from now on must be judged against what the
     * replica actually holds.
     */
    public void resetPosition(String replicaId, long fromSequence) {
        refusals.forget(replicaId);
        replicas.put(replicaId, new Replica(replicaId, fromSequence, System.currentTimeMillis()));
        releaseSatisfiedWaiters();
    }

    /**
     * Records that this leader will not serve a replica, and stops counting it towards anything.
     *
     * <p>Its position goes too. A replica that was served and now is not -- the same broker started
     * again as an older release -- still holds what it held, but it will take nothing more, and one
     * that is asking and being turned away is not one this leader is in contact with.
     *
     * @return whether to log it; see {@link Refusals}
     */
    public boolean refuse(String replicaId, String why) {
        replicas.remove(replicaId);
        return refusals.isNews(replicaId, why);
    }

    /** Why this leader last refused to serve a replica, or null if it has served it since. */
    public String refusalOf(String replicaId) {
        return refusals.of(replicaId);
    }

    /**
     * Forgets every replica's position.
     *
     * <p>Called by a broker that has just taken leadership. Positions learned while following a
     * different leader say nothing about what this one has sent, and counting them would make a
     * write look replicated on the strength of records somebody else shipped.
     */
    public void forgetAll() {
        leadershipLost();
        refusals.forgetAll();
    }

    /**
     * Gives up on every write still waiting, because this broker no longer leads the epoch it was
     * written in.
     *
     * <p>A waiter knows a sequence number and nothing else. The record under that number may be
     * discarded for a successor's and the number used again, and a replica that then reaches it holds
     * something else entirely; and this broker may be leading again when it does. So no wait outlives
     * the leadership it began in, and neither does a position learned during it.
     */
    public void leadershipLost() {
        List<Waiter> abandoned;
        synchronized (progress) {
            replicas.clear();
            abandoned = List.copyOf(waiters.values());
            waiters.clear();
        }
        for (Waiter waiter : abandoned) {
            waiter.onAbandoned().run();
        }
    }

    /** Forgets a replica, so a decommissioned one stops counting towards a quorum. */
    public void forget(String replicaId) {
        replicas.remove(replicaId);
        refusals.forget(replicaId);
        releaseSatisfiedWaiters();
    }

    /**
     * Whether this leader currently has enough replicas in contact to accept a write.
     *
     * <p>This is the fence against a partitioned leader. One that can no longer reach the replicas
     * it was told to keep stops acknowledging writes, so the window in which it could accept work
     * that a successor will never see is bounded by the lease rather than by how long the partition
     * lasts. It does not make the window zero — nothing short of consensus does — and the honest
     * statement of the guarantee is in the README.
     */
    public boolean acceptingWrites() {
        Membership cluster = membership;
        if (!cluster.isEmpty()) {
            return cluster.isDecidedBy(idsInContact());
        }
        if (minimumReplicas == 0) {
            return true;
        }
        return inContact() >= minimumReplicas;
    }

    /**
     * The brokers this leader has heard from within the lease, itself included.
     *
     * <p>Itself included because a leader is a member of its own cluster and holds everything it has
     * written; leaving it out would make a cluster of three need both its replicas, which is not a
     * majority of three but all of it.
     */
    private Set<String> idsInContact() {
        long now = System.currentTimeMillis();
        Set<String> ids = new LinkedHashSet<>();
        if (!leaderId.isEmpty()) {
            ids.add(leaderId);
        }
        for (Replica replica : replicas.values()) {
            if (now - replica.lastContactMillis() <= leaseTimeoutMillis) {
                ids.add(replica.id());
            }
        }
        return ids;
    }

    /** How many replicas have been heard from within the lease. */
    public int inContact() {
        long now = System.currentTimeMillis();
        int count = 0;
        for (Replica replica : replicas.values()) {
            if (now - replica.lastContactMillis() <= leaseTimeoutMillis) {
                count++;
            }
        }
        return count;
    }

    /**
     * How far one replica has got, or -1 if it has never fetched.
     *
     * <p>Asked about a broker that is not yet a member, to decide whether it is close enough to the
     * end of the log to be made one. The distinction between "behind" and "never seen" matters to
     * whoever is asking: the first is a broker to wait for and the second is a broker that cannot
     * reach this one, which is a different problem with a different fix.
     */
    public long positionOf(String replicaId) {
        Replica replica = replicas.get(replicaId);
        return replica == null ? -1 : replica.acknowledgedSequence();
    }

    /** Whether enough replicas already hold everything below {@code sequence}. */
    public boolean isReplicated(long sequence) {
        Membership cluster = membership;
        if (!cluster.isEmpty()) {
            return cluster.isDecidedBy(idsAtLeast(sequence));
        }
        return minimumReplicas == 0 || replicasAtLeast(sequence) >= minimumReplicas;
    }

    /** The brokers that hold everything below {@code sequence}, this leader included. */
    private Set<String> idsAtLeast(long sequence) {
        Set<String> ids = new LinkedHashSet<>();
        if (!leaderId.isEmpty()) {
            ids.add(leaderId);
        }
        for (Replica replica : replicas.values()) {
            if (replica.acknowledgedSequence() >= sequence) {
                ids.add(replica.id());
            }
        }
        return ids;
    }

    /**
     * Registers {@code onReplicated} to run once enough replicas hold everything below
     * {@code sequence}.
     *
     * <p>Does not fire for a write that is already replicated: a caller registers and then checks
     * {@link #isReplicated}, in that order, so that a position advancing between the two is caught by
     * the registration rather than missed by it.
     *
     * <p>The callback runs on whichever thread advanced a replica's position, which is a thread
     * serving that replica's fetch. It must not block, and neither must {@code onAbandoned}, which
     * runs instead of it on the thread that ends this broker's leadership.
     */
    public void awaitReplication(long sequence, Runnable onReplicated, Runnable onAbandoned) {
        synchronized (progress) {
            waiters.put(onReplicated, new Waiter(sequence, onAbandoned));
        }
    }

    /** Takes a waiter off the list, because it timed out or was satisfied another way. */
    public void cancelWait(Runnable onReplicated) {
        synchronized (progress) {
            waiters.remove(onReplicated);
        }
    }

    /** How many writes are waiting to be replicated. */
    public int waitingWrites() {
        synchronized (progress) {
            return waiters.size();
        }
    }

    /** Runs, outside the lock, every waiter whose write has now reached enough replicas. */
    private void releaseSatisfiedWaiters() {
        List<Runnable> ready = null;
        synchronized (progress) {
            if (waiters.isEmpty()) {
                return;
            }
            var iterator = waiters.entrySet().iterator();
            while (iterator.hasNext()) {
                var waiter = iterator.next();
                if (isReplicated(waiter.getValue().sequence())) {
                    if (ready == null) {
                        ready = new ArrayList<>();
                    }
                    ready.add(waiter.getKey());
                    iterator.remove();
                }
            }
        }
        if (ready != null) {
            for (Runnable waiter : ready) {
                waiter.run();
            }
        }
    }

    private int replicasAtLeast(long sequence) {
        int count = 0;
        for (Replica replica : replicas.values()) {
            if (replica.acknowledgedSequence() >= sequence) {
                count++;
            }
        }
        return count;
    }

    /**
     * The sequence every counted replica has reached.
     *
     * <p>Where a successor would resume from if it were promoted now, and therefore the point up to
     * which this leader's writes would survive losing it.
     */
    public long replicatedThrough() {
        if (replicas.isEmpty()) {
            return 0;
        }
        long lowest = Long.MAX_VALUE;
        for (Replica replica : replicas.values()) {
            lowest = Math.min(lowest, replica.acknowledgedSequence());
        }
        return lowest;
    }

    /**
     * Whether a write needs anybody but this leader to hold it, by the rule in force now.
     *
     * <p>Not what was configured. A cluster founded with one broker, and a broker that was started to
     * join one, were configured with nobody to wait for, and either may lead a cluster of three. A
     * cluster of one is a majority by itself and waits for nothing.
     */
    public boolean needsReplicas() {
        Membership cluster = membership;
        return cluster.isEmpty() ? minimumReplicas > 0 : !cluster.isDecidedBy(Set.of(leaderId));
    }

    /**
     * How many replicas a write must reach, for telling somebody.
     *
     * <p>In a cluster this follows the membership and not the configuration, and which replicas matters
     * as well as how many: see {@link Membership#quorum}.
     */
    public int minimumReplicas() {
        Membership cluster = membership;
        return cluster.isEmpty() ? minimumReplicas : cluster.quorum() - 1;
    }

    /** Every replica's position, for reporting. Sorted by name so the output is stable. */
    public List<Response.ReplicaPosition> positions(long leaderNextSequence) {
        long now = System.currentTimeMillis();
        List<Response.ReplicaPosition> positions = new ArrayList<>(replicas.size());
        for (Replica replica : replicas.values()) {
            positions.add(new Response.ReplicaPosition(
                    replica.id(),
                    replica.acknowledgedSequence(),
                    now - replica.lastContactMillis(),
                    replica.acknowledgedSequence() >= leaderNextSequence));
        }
        positions.sort(Comparator.comparing(Response.ReplicaPosition::replicaId));
        return positions;
    }
}
