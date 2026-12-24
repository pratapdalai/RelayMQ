package com.infymq.server.replication;

import com.infymq.protocol.Response;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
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
 */
public final class ReplicaRegistry {

    /** A replica's last known position, as of its last fetch. */
    public record Replica(String id, long acknowledgedSequence, long lastContactMillis) {
    }

    private final int minimumReplicas;
    private final long leaseTimeoutMillis;

    private final Map<String, Replica> replicas = new ConcurrentHashMap<>();

    /** Guards {@link #waiters}. */
    private final Object progress = new Object();

    /** Writes waiting to be replicated: what to run, and the sequence it is waiting for. */
    private final Map<Runnable, Long> waiters = new java.util.LinkedHashMap<>();

    public ReplicaRegistry(int minimumReplicas, long leaseTimeoutMillis) {
        if (minimumReplicas < 0) {
            throw new IllegalArgumentException("minimumReplicas must not be negative");
        }
        this.minimumReplicas = minimumReplicas;
        this.leaseTimeoutMillis = leaseTimeoutMillis;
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
        replicas.put(replicaId, new Replica(replicaId, fromSequence, System.currentTimeMillis()));
        releaseSatisfiedWaiters();
    }

    /**
     * Forgets every replica's position.
     *
     * <p>Called by a broker that has just taken leadership. Positions learned while following a
     * different leader say nothing about what this one has sent, and counting them would make a
     * write look replicated on the strength of records somebody else shipped.
     */
    public void forgetAll() {
        replicas.clear();
        releaseSatisfiedWaiters();
    }

    /** Forgets a replica, so a decommissioned one stops counting towards a quorum. */
    public void forget(String replicaId) {
        replicas.remove(replicaId);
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
        if (minimumReplicas == 0) {
            return true;
        }
        return inContact() >= minimumReplicas;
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

    /** Whether enough replicas already hold everything below {@code sequence}. */
    public boolean isReplicated(long sequence) {
        return minimumReplicas == 0 || replicasAtLeast(sequence) >= minimumReplicas;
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
     * serving that replica's fetch. It must not block.
     */
    public void awaitReplication(long sequence, Runnable onReplicated) {
        synchronized (progress) {
            waiters.put(onReplicated, sequence);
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
                if (isReplicated(waiter.getValue())) {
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

    public int minimumReplicas() {
        return minimumReplicas;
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
