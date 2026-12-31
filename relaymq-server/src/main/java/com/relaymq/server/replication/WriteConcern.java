package com.relaymq.server.replication;

import com.relaymq.core.QueueManager;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * The wait between a write being on this broker's disk and a client being told that it is safe.
 *
 * <p>One of these for the whole broker, and every listener asks it. What a client is promised does not
 * depend on the protocol it speaks, and up to 0.3.4 it did: a native put waited for its replicas and
 * an AMQP transfer was accepted from the leader's disk alone, because the wait lived in the native
 * dispatcher and nowhere else.
 *
 * <p>Used in three steps. {@link #refusal} before the write says whether it is worth attempting.
 * {@link #beforeWriting} is called before it too, because what it notes cannot be found out
 * afterwards. {@link Promise#kept} is called once the write is on this broker's disk, and completes
 * when there is something to tell the client. None of them blocks. How the answer is worded is the
 * caller's: a protocol has its own way of saying "not known, try again".
 */
public final class WriteConcern {

    /** How the wait for a write's replicas ended. */
    public enum Outcome {

        /** Enough replicas have it, or none are asked for. The one outcome that is a yes. */
        REPLICATED,

        /**
         * They did not say so in time. The write is on this broker's disk and may reach them yet, so
         * this is not a refusal: a client told that nothing had happened would be told wrong.
         */
        TIMED_OUT,

        /**
         * This broker no longer leads the epoch the write was made in. The record may have been
         * discarded for a successor's, and its number may now be another's.
         */
        LEADERSHIP_ENDED
    }

    private static final CompletableFuture<Outcome> REPLICATED =
            CompletableFuture.completedFuture(Outcome.REPLICATED);
    private static final CompletableFuture<Outcome> TIMED_OUT =
            CompletableFuture.completedFuture(Outcome.TIMED_OUT);
    private static final CompletableFuture<Outcome> LEADERSHIP_ENDED =
            CompletableFuture.completedFuture(Outcome.LEADERSHIP_ENDED);

    private static final WriteConcern NONE = new WriteConcern();

    private final QueueManager manager;
    private final ReplicationService replication;
    private final ScheduledExecutorService timeouts;

    /** What there is to wait for on a broker that never has replicas to wait for. */
    private final Promise nothing = new Promise(0);

    private WriteConcern() {
        this.manager = null;
        this.replication = null;
        this.timeouts = null;
    }

    /** @param timeouts runs what ends a wait that has gone on too long, which never blocks */
    public WriteConcern(QueueManager manager, ReplicationService replication,
                        ScheduledExecutorService timeouts) {
        this.manager = Objects.requireNonNull(manager, "manager");
        this.replication = Objects.requireNonNull(replication, "replication");
        this.timeouts = Objects.requireNonNull(timeouts, "timeouts");
    }

    /** For something that writes on behalf of no broker with replicas, which is to say a test. */
    public static WriteConcern none() {
        return NONE;
    }

    /**
     * Why a write should not be attempted now, or null if it may be.
     *
     * <p>Null as well on a broker that does not lead. That one refuses the write itself, and names
     * the broker to go to; being told of missing replicas would send a client back here for ever.
     */
    public String refusal() {
        return replication == null || !replication.writeConcernApplies()
                || !manager.role().isLeader() ? null : replication.refusal();
    }

    /**
     * Notes what has to be known about a write from before it was made: the epoch.
     *
     * <p>Whatever number its record has means that record only while this broker goes on leading the
     * epoch it was written in. For a resend of something already here, call it before looking.
     */
    public Promise beforeWriting() {
        return replication == null || !replication.mayEverNeedReplicas()
                ? nothing : new Promise(manager.epoch());
    }

    /** What a client is owed for one write; see {@link #beforeWriting}. */
    public final class Promise {

        private final long epoch;

        private Promise(long epoch) {
            this.epoch = epoch;
        }

        /** The epoch this broker was in before the write. */
        public long epoch() {
            return epoch;
        }

        /** Whether this broker has no replicas and cannot be given any, so there is nothing to chain. */
        public boolean asksForNothing() {
            return this == nothing;
        }

        /**
         * Waits for the replicas, once the write is on this broker's disk.
         *
         * <p>The sequence is read here: the record is on the disk, so the log's next sequence is at
         * or past it and waiting through that waits for at least this write. So is whether anything
         * has to be waited for, because the cluster may have been given a second broker since.
         *
         * <p>Registered before the check, not after, so a replica's position advancing between the
         * two is caught rather than missed.
         *
         * <p>Whether this broker still leads is asked last. If it does, then the log has not been cut
         * back since the write, no other leader's records are in it, and the positions that were just
         * counted were reported to this leadership. If it stops leading later, the registry says so.
         *
         * @return completed already if there is nothing to wait for; otherwise completed on the
         *         thread that serves a replica, ends the leadership or counts the time, so whatever
         *         is chained to it must do no more than hand the answer on. Never fails
         */
        public CompletableFuture<Outcome> kept() {
            if (asksForNothing() || !replication.writeConcernApplies()) {
                return REPLICATED;
            }
            long sequence = manager.nextSequence();
            CompletableFuture<Outcome> outcome = new CompletableFuture<>();
            Runnable replicated = () -> outcome.complete(Outcome.REPLICATED);
            replication.awaitReplication(sequence, replicated,
                    () -> outcome.complete(Outcome.LEADERSHIP_ENDED));
            boolean alreadyThere = replication.isReplicated(sequence);
            if (!manager.leadsEpoch(epoch)) {
                replication.cancelReplicationWait(replicated);
                return LEADERSHIP_ENDED;
            }
            if (alreadyThere) {
                replication.cancelReplicationWait(replicated);
                return REPLICATED;
            }
            ScheduledFuture<?> timeout;
            try {
                timeout = timeouts.schedule(() -> outcome.complete(Outcome.TIMED_OUT),
                        replication.writeConcernTimeoutMillis(), TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                // The broker is stopping and will not be here to count to ten.
                replication.cancelReplicationWait(replicated);
                return TIMED_OUT;
            }
            outcome.whenComplete((ignored, failure) -> {
                timeout.cancel(false);
                replication.cancelReplicationWait(replicated);
            });
            return outcome;
        }

        /** Whether everything this broker holds now has its replicas, without waiting for any. */
        public boolean isKept() {
            if (asksForNothing() || !replication.writeConcernApplies()) {
                return true;
            }
            return replication.isReplicated(manager.nextSequence()) && manager.leadsEpoch(epoch);
        }
    }
}
