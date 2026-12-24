package com.infymq.server.replication;

import com.infymq.core.QueueManager;
import com.infymq.core.StaleEpochException;
import com.infymq.protocol.Response;

import java.io.IOException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One thread that keeps a follower's log equal to its leader's.
 *
 * <h2>The loop</h2>
 *
 * <p>Connect, then repeatedly ask for records from wherever this broker's log ends. The leader
 * answers with records, or parks the request until there are some. Each answer also carries where
 * the leader's own log ends, which is how divergence is noticed on the ordinary path rather than
 * only when something goes wrong: a follower whose log is longer than its leader's is holding
 * records the leader never had, and must throw them away.
 *
 * <h2>What it does not do</h2>
 *
 * <p>It does not elect anybody. A follower whose leader is unreachable keeps retrying forever and
 * says so in its status; it never decides to take over. Promotion is an operator's command, for the
 * reason set out in the README: two brokers that both decide they are the leader is the one failure
 * a queue manager must never produce, and avoiding it without consensus means not letting a broker
 * make that decision at all.
 */
final class FollowerLoop implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(FollowerLoop.class.getName());

    /** Enough to outlast a parked fetch and the round trip, so a healthy wait is not a timeout. */
    private static final long READ_TIMEOUT_MARGIN_MILLIS = 10_000;

    private static final int CONNECT_TIMEOUT_MILLIS = 5_000;

    private final ReplicationConfig config;
    private final QueueManager manager;
    private final Thread thread;

    private volatile boolean running = true;
    private volatile boolean connected;
    private volatile String lastError = "";
    private volatile long leaderNextSequence = -1;
    private volatile long batchesApplied;
    private volatile long recordsApplied;

    /** The link in use, so a stop can break a parked fetch instead of waiting it out. */
    private volatile ReplicationLink current;

    FollowerLoop(ReplicationConfig config, QueueManager manager) {
        this.config = config;
        this.manager = manager;
        this.thread = new Thread(this::run, "infymq-follower-" + config.brokerId());
        this.thread.setDaemon(true);
    }

    void start() {
        thread.start();
    }

    /**
     * Where the leader's log ended when this follower last heard from it, or -1 if never.
     *
     * <p>The number a promotion is judged against. A follower that has never reached its leader
     * cannot say whether it is caught up, which is a different answer from "it is behind" and is
     * reported as such.
     */
    long observedLeaderNextSequence() {
        return leaderNextSequence;
    }

    boolean isConnected() {
        return connected;
    }

    String lastError() {
        return lastError;
    }

    long batchesApplied() {
        return batchesApplied;
    }

    long recordsApplied() {
        return recordsApplied;
    }

    private void run() {
        long retryMillis = config.retryDelay().toMillis();
        while (running) {
            try (ReplicationLink link = ReplicationLink.connect(config, CONNECT_TIMEOUT_MILLIS,
                    (int) (config.fetchWait().toMillis() + READ_TIMEOUT_MARGIN_MILLIS))) {
                current = link;
                connected = true;
                lastError = "";
                LOG.info(() -> "following " + config.leaderHost() + ":" + config.leaderPort()
                        + " as replica " + config.brokerId());
                follow(link);
            } catch (IOException e) {
                lastError = String.valueOf(e.getMessage());
                LOG.log(Level.WARNING, () -> "replication link to " + config.leaderHost() + ":"
                        + config.leaderPort() + " failed: " + e.getMessage());
            } catch (RuntimeException e) {
                lastError = String.valueOf(e.getMessage());
                LOG.log(Level.SEVERE, "the follower loop failed unexpectedly", e);
            } finally {
                connected = false;
                current = null;
            }
            if (!running) {
                break;
            }
            try {
                Thread.sleep(retryMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        LOG.info(() -> "replica " + config.brokerId() + " has stopped following");
    }

    /** Fetches in a loop on one connection, returning when the connection is no longer usable. */
    private void follow(ReplicationLink link) throws IOException {
        while (running) {
            long from = manager.nextSequence();
            Response response = link.fetch(from, config.fetchBatchRecords(),
                    config.fetchWait().toMillis());

            if (response instanceof Response.Error error) {
                lastError = error.errorCode() + ": " + error.message();
                if (ReplicationLink.isPermanent(error.errorCode())) {
                    // Retrying will not help and would hammer the leader's authenticator while
                    // logging a failure a second apart forever. Stop, loudly.
                    running = false;
                    LOG.log(Level.SEVERE, () -> "this replica is not permitted to follow "
                            + config.leaderHost() + ":" + config.leaderPort() + ": "
                            + error.errorCode() + ": " + error.message()
                            + "; fix the configuration and restart this broker");
                    return;
                }
                LOG.log(Level.WARNING, () -> "the leader refused a fetch from " + from + ": "
                        + error.errorCode() + ": " + error.message());
                return;
            }
            if (!(response instanceof Response.Records records)) {
                throw new IOException("the leader answered a fetch with "
                        + response.getClass().getSimpleName());
            }

            leaderNextSequence = records.leaderNextSequence();

            if (records.replicaIsAhead(from)) {
                repair(records.leaderNextSequence(), from);
                continue;
            }
            if (records.records().isEmpty()) {
                // Caught up. The leader parked the request for as long as it was allowed to, so
                // asking again immediately is not a busy loop.
                continue;
            }

            try {
                manager.applyReplicated(records.epoch(), records.fromSequence(), records.records());
                batchesApplied++;
                recordsApplied += records.records().size();
            } catch (StaleEpochException e) {
                // This broker holds a higher epoch than the leader it is talking to, which means it
                // is talking to a superseded leader. Stop rather than follow backwards.
                lastError = e.getMessage();
                LOG.log(Level.SEVERE, () -> "refusing records from epoch " + e.offeredEpoch()
                        + " while holding epoch " + e.currentEpoch()
                        + "; this replica is pointed at a leader that has been superseded");
                running = false;
                return;
            } catch (IllegalStateException e) {
                // Promoted underneath the loop, almost certainly. Stop quietly; a leader does not
                // follow.
                lastError = String.valueOf(e.getMessage());
                LOG.info(() -> "the follower loop is stopping: " + e.getMessage());
                running = false;
                return;
            }
        }
    }

    /**
     * Throws away records the leader does not have.
     *
     * <p>Truncating to the leader's end is enough: everything below it was replicated from a leader
     * and the logs agree there, and everything at or above it exists only here. Byte-identical
     * shipping is what makes that reasoning sound — a follower never writes a record of its own, so
     * the two logs cannot differ anywhere they both have records.
     */
    private void repair(long leaderEnd, long replicaEnd) throws IOException {
        LOG.log(Level.WARNING, () -> "this replica's log ends at " + replicaEnd
                + " but the leader's ends at " + leaderEnd
                + "; discarding " + (replicaEnd - leaderEnd) + " record(s) that exist nowhere else");
        try {
            long removed = manager.repairDivergence(leaderEnd);
            LOG.log(Level.WARNING, () -> "discarded " + removed + " diverged record(s)");
        } catch (com.infymq.core.wal.DivergedBeyondRepairException e) {
            // The records to discard are below what this log still holds, so there is nothing left
            // to truncate to. Nothing this broker can do about it on its own.
            lastError = "diverged beyond repair: " + e.getMessage();
            LOG.log(Level.SEVERE, () -> "this replica has diverged below its own oldest record and "
                    + "cannot be repaired: " + e.getMessage()
                    + "; reseed it from a copy of the leader's data directory");
            running = false;
        }
    }

    @Override
    public void close() {
        running = false;
        // Closing the socket is what actually ends a parked fetch: the thread is blocked in a
        // socket read, which no interrupt reaches.
        ReplicationLink link = current;
        if (link != null) {
            link.close();
        }
        thread.interrupt();
        try {
            thread.join(2_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
