package com.infymq.server.replication;

import com.infymq.core.ReplicationRole;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

/**
 * How this broker takes part in replication, if it does at all.
 *
 * <h2>Why the write concern defaults to zero</h2>
 *
 * <p>A broker with {@code minimumReplicas} of zero acknowledges a write as soon as it is on its own
 * disk, which is what every milestone before this one promised. Raising it changes the meaning of a
 * successful {@code put} — it then also means "and at least this many other machines have it" — and
 * that is a promise an operator has to make deliberately, because it is one the broker can fail to
 * keep by being alone rather than by being broken.
 *
 * <h2>The credentials</h2>
 *
 * <p>A follower connects to its leader as an ordinary client with the {@code replicate} permission.
 * Replication therefore inherits the whole security layer — TLS, authentication, authorization and
 * the audit log — instead of having a second, quieter way into the broker. A replication port with
 * its own rules is a replication port somebody eventually leaves open.
 *
 * @param role                  leader or follower
 * @param brokerId              this broker's stable name, used as the replica id and in epoch
 *                              records. Must be the same across restarts, or a leader counts one
 *                              replica twice and a quorum that does not exist appears to
 * @param leaderHost            where the leader listens; only meaningful for a follower
 * @param leaderPort            the leader's port
 * @param minimumReplicas       how many replicas a write must reach before it is acknowledged
 * @param replicaLeaseTimeout   how long a leader goes without hearing from enough replicas before
 *                              it stops accepting writes
 * @param fetchWait             how long a leader may hold an idle fetch open
 * @param fetchBatchRecords     the most records to ship in one answer
 * @param retryDelay            how long a follower waits before reconnecting to an absent leader
 * @param replicaUser           the user a follower authenticates as
 * @param replicaPassword       that user's password; held as a char array and cleared after use
 * @param leaderTrustCertificates PEM of the authority that issued the leader's certificate, or null
 *                              for an unencrypted link
 * @param verifyLeaderHostname  whether the leader's certificate must name the host it is reached at
 */
public record ReplicationConfig(
        ReplicationRole role,
        String brokerId,
        String leaderHost,
        int leaderPort,
        int minimumReplicas,
        Duration replicaLeaseTimeout,
        Duration fetchWait,
        int fetchBatchRecords,
        Duration retryDelay,
        String replicaUser,
        char[] replicaPassword,
        Path leaderTrustCertificates,
        boolean verifyLeaderHostname) {

    /** The default lease: three missed fetch rounds is enough to call contact lost. */
    public static final Duration DEFAULT_LEASE_TIMEOUT = Duration.ofSeconds(10);

    public static final Duration DEFAULT_FETCH_WAIT = Duration.ofSeconds(2);
    public static final Duration DEFAULT_RETRY_DELAY = Duration.ofSeconds(1);
    public static final int DEFAULT_BATCH_RECORDS = 256;

    public ReplicationConfig {
        Objects.requireNonNull(role, "role");
        Objects.requireNonNull(brokerId, "brokerId");
        if (brokerId.isBlank()) {
            throw new IllegalArgumentException("brokerId must not be blank: a replica's position is "
                    + "tracked by name, and an unnamed replica cannot be counted");
        }
        if (minimumReplicas < 0) {
            throw new IllegalArgumentException(
                    "minimumReplicas must not be negative, got " + minimumReplicas);
        }
        if (replicaLeaseTimeout.isNegative() || replicaLeaseTimeout.isZero()) {
            throw new IllegalArgumentException(
                    "the replica lease must be positive, got " + replicaLeaseTimeout);
        }
        if (fetchBatchRecords < 1) {
            throw new IllegalArgumentException(
                    "fetchBatchRecords must be at least one, got " + fetchBatchRecords);
        }
        if (role == ReplicationRole.FOLLOWER) {
            if (leaderHost == null || leaderHost.isBlank()) {
                throw new IllegalArgumentException(
                        "a follower needs a leader to follow; set the leader's host");
            }
            if (leaderPort < 1 || leaderPort > 65535) {
                throw new IllegalArgumentException(
                        "the leader's port must be 1..65535, got " + leaderPort);
            }
            if (minimumReplicas > 0) {
                throw new IllegalArgumentException(
                        "minimumReplicas applies to a leader and this broker is a follower; a "
                                + "follower acknowledges nothing to clients, so there is nothing "
                                + "for a write concern to govern");
            }
        }
    }

    /**
     * No replication: a single broker that leads only itself.
     *
     * <p>What every broker before this milestone was, and still the default. Replication is opt-in
     * because a second machine is a decision, and a broker that quietly expected one would refuse
     * writes on a single-machine deployment.
     */
    public static ReplicationConfig standalone() {
        return new ReplicationConfig(ReplicationRole.LEADER, "standalone", null, 0, 0,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true);
    }

    /** A leader that serves replicas and acknowledges writes on its own disk alone. */
    public static ReplicationConfig leader(String brokerId) {
        return new ReplicationConfig(ReplicationRole.LEADER, brokerId, null, 0, 0,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true);
    }

    /** A follower of the broker at this address. */
    public static ReplicationConfig follower(String brokerId, String leaderHost, int leaderPort) {
        return new ReplicationConfig(ReplicationRole.FOLLOWER, brokerId, leaderHost, leaderPort, 0,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true);
    }

    /**
     * Requires each write to reach this many replicas before it is acknowledged.
     *
     * <p>Raising this above the number of replicas that exist makes the broker refuse every write,
     * which is a deliberate outcome rather than a mistake to guard against: a broker told to keep a
     * promise it cannot keep should say so rather than quietly keep a weaker one.
     */
    public ReplicationConfig withMinimumReplicas(int minimumReplicas) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname);
    }

    public ReplicationConfig withCredentials(String user, char[] password) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, user,
                password == null ? null : password.clone(), leaderTrustCertificates,
                verifyLeaderHostname);
    }

    public ReplicationConfig withLeaderTrust(Path certificatesPem) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, certificatesPem, verifyLeaderHostname);
    }

    public ReplicationConfig withLeaseTimeout(Duration replicaLeaseTimeout) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname);
    }

    public ReplicationConfig withFetchWait(Duration fetchWait) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname);
    }

    public ReplicationConfig withRetryDelay(Duration retryDelay) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname);
    }

    /** Accepts a leader certificate whose name does not match the host, which defeats most of TLS. */
    public ReplicationConfig insecurelySkippingLeaderHostnameVerification() {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, false);
    }

    /** Whether this broker replicates at all, as either end of a link. */
    public boolean isReplicating() {
        return role == ReplicationRole.FOLLOWER || minimumReplicas > 0
                || !"standalone".equals(brokerId);
    }

    public boolean isFollower() {
        return role == ReplicationRole.FOLLOWER;
    }

    public boolean isLeaderTlsConfigured() {
        return leaderTrustCertificates != null;
    }

    @Override
    public String toString() {
        // Never the password, even by accident: a configuration dump is the most likely place for
        // one to end up in a log.
        return "ReplicationConfig[role=" + role + ", brokerId=" + brokerId
                + (isFollower() ? ", leader=" + leaderHost + ":" + leaderPort : "")
                + ", minimumReplicas=" + minimumReplicas
                + ", lease=" + replicaLeaseTimeout
                + ", user=" + replicaUser
                + ", password=" + (replicaPassword == null ? "(none)" : "(redacted)")
                + ", leaderTrust=" + leaderTrustCertificates + "]";
    }
}
