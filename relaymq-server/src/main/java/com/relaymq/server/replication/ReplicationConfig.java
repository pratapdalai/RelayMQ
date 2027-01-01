package com.relaymq.server.replication;

import com.relaymq.core.Membership;
import com.relaymq.core.ReplicationRole;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.logging.Logger;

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
 * @param peers                 every broker in the cluster, this one included, when automatic
 *                              failover is configured; empty for a fixed-role deployment. Since
 *                              milestone 27 this is the <em>bootstrap</em> list only: it is adopted
 *                              on a broker whose log holds no membership record, and ignored
 *                              afterwards. Editing it on a cluster that has run changes nothing,
 *                              because who is in the cluster is a log record -- see
 *                              {@link Membership}
 * @param electionTimeout       how long a follower goes without hearing from its leader before it
 *                              stands for election. Randomised per attempt, so two followers that
 *                              lost the same leader do not both stand at the same instant and split
 *                              the vote forever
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
        boolean verifyLeaderHostname,
        List<Peer> peers,
        Duration electionTimeout) {

    private static final Logger LOG = Logger.getLogger(ReplicationConfig.class.getName());

    /**
     * One broker in the cluster: the name it is counted by, and where to reach it.
     *
     * <p>The id is the same string the broker is configured with as its own {@code brokerId}, and is
     * what a vote and a replica position are recorded against. Two brokers sharing one would be
     * counted as one, so a write could look replicated to two machines having reached one.
     */
    public record Peer(String id, String host, int port) {

        /** The same broker as a membership member, which is the form the log keeps it in. */
        public Membership.Member asMember() {
            return new Membership.Member(id, host, port);
        }

        public static Peer of(Membership.Member member) {
            return new Peer(member.id(), member.host(), member.port());
        }

        public Peer {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(host, "host");
            if (id.isBlank()) {
                throw new IllegalArgumentException("a peer needs an id");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("peer " + id + " has no usable port: " + port);
            }
        }

        @Override
        public String toString() {
            return id + "@" + host + ":" + port;
        }
    }

    /**
     * The default election timeout.
     *
     * <p>Several times the fetch wait, so a follower whose leader is healthy but idle — which answers
     * an empty fetch every {@link #DEFAULT_FETCH_WAIT} — is never mistaken for a follower whose
     * leader is gone. An election timeout shorter than the interval at which contact is proved would
     * produce a cluster that unseats a perfectly good leader on a quiet afternoon.
     */
    public static final Duration DEFAULT_ELECTION_TIMEOUT = Duration.ofSeconds(3);

    /** The default lease: three missed fetch rounds is enough to call contact lost. */
    public static final Duration DEFAULT_LEASE_TIMEOUT = Duration.ofSeconds(10);

    public static final Duration DEFAULT_FETCH_WAIT = Duration.ofSeconds(2);
    public static final Duration DEFAULT_RETRY_DELAY = Duration.ofSeconds(1);
    public static final int DEFAULT_BATCH_RECORDS = 256;

    public ReplicationConfig {
        Objects.requireNonNull(role, "role");
        peers = peers == null ? List.of() : List.copyOf(peers);
        Objects.requireNonNull(electionTimeout, "electionTimeout");
        if (electionTimeout.isNegative() || electionTimeout.isZero()) {
            throw new IllegalArgumentException(
                    "the election timeout must be positive, got " + electionTimeout);
        }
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
        // A cluster member starts as a follower with no leader configured, because which broker
        // leads is the thing it is about to find out. Only a fixed-role follower is told.
        if (role == ReplicationRole.FOLLOWER && peers.isEmpty()) {
            if (leaderHost == null || leaderHost.isBlank()) {
                throw new IllegalArgumentException(
                        "a follower needs a leader to follow; set the leader's host, or give a peer "
                                + "list and let the cluster elect one");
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
                DEFAULT_RETRY_DELAY, null, null, null, true, List.of(),
                DEFAULT_ELECTION_TIMEOUT);
    }

    /** A leader that serves replicas and acknowledges writes on its own disk alone. */
    public static ReplicationConfig leader(String brokerId) {
        return new ReplicationConfig(ReplicationRole.LEADER, brokerId, null, 0, 0,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true, List.of(),
                DEFAULT_ELECTION_TIMEOUT);
    }

    /** A follower of the broker at this address. */
    public static ReplicationConfig follower(String brokerId, String leaderHost, int leaderPort) {
        return new ReplicationConfig(ReplicationRole.FOLLOWER, brokerId, leaderHost, leaderPort, 0,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true, List.of(),
                DEFAULT_ELECTION_TIMEOUT);
    }

    /**
     * A member of a cluster that elects its own leader.
     *
     * <p>Starts as a follower, as every broker in such a cluster does: nobody begins with authority,
     * and the first election decides. {@code peers} must include this broker, so that every member
     * computes the same cluster size and therefore the same majority — a member that left itself out
     * would want one vote fewer than the others and could declare itself leader on a minority.
     *
     * <p>The write concern follows from the cluster size and is not separately configurable: a write
     * must reach a majority, because a majority is what an election needs, and the two numbers have
     * to be the same one for a leader to be guaranteed to hold every acknowledged record.
     */
    public static ReplicationConfig cluster(String brokerId, List<Peer> peers) {
        List<Peer> members = List.copyOf(peers);
        if (members.stream().noneMatch(peer -> peer.id().equals(brokerId))) {
            throw new IllegalArgumentException("the peer list must include this broker, '" + brokerId
                    + "', or this broker would compute a different majority from the rest of the "
                    + "cluster; got " + members);
        }
        if (members.size() != members.stream().map(Peer::id).distinct().count()) {
            throw new IllegalArgumentException(
                    "two brokers in the cluster share an id, which would count them as one: " + members);
        }
        if (members.size() % 2 == 0) {
            // Not refused: four brokers tolerate one failure, which is a real configuration. Said
            // out loud because an operator who added a fourth expecting more fault tolerance than
            // three gave them has bought none.
            LOG.warning(() -> "a cluster of " + members.size() + " tolerates "
                    + (members.size() - (members.size() / 2 + 1))
                    + " failure(s) — the same as a cluster of " + (members.size() - 1)
                    + ", with one more machine to keep running; an odd size is the one worth having");
        }
        return new ReplicationConfig(ReplicationRole.FOLLOWER, brokerId, null, 0,
                members.size() / 2 + 1 - 1,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true, members, DEFAULT_ELECTION_TIMEOUT);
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
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname, peers,
                electionTimeout);
    }

    public ReplicationConfig withCredentials(String user, char[] password) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, user,
                password == null ? null : password.clone(), leaderTrustCertificates,
                verifyLeaderHostname, peers, electionTimeout);
    }

    public ReplicationConfig withLeaderTrust(Path certificatesPem) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, certificatesPem, verifyLeaderHostname, peers, electionTimeout);
    }

    public ReplicationConfig withLeaseTimeout(Duration replicaLeaseTimeout) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname, peers,
                electionTimeout);
    }

    public ReplicationConfig withFetchWait(Duration fetchWait) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname, peers,
                electionTimeout);
    }

    public ReplicationConfig withRetryDelay(Duration retryDelay) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname, peers,
                electionTimeout);
    }

    /** Accepts a leader certificate whose name does not match the host, which defeats most of TLS. */
    public ReplicationConfig insecurelySkippingLeaderHostnameVerification() {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, false, peers, electionTimeout);
    }

    public ReplicationConfig withElectionTimeout(Duration electionTimeout) {
        return new ReplicationConfig(role, brokerId, leaderHost, leaderPort, minimumReplicas,
                replicaLeaseTimeout, fetchWait, fetchBatchRecords, retryDelay, replicaUser,
                replicaPassword, leaderTrustCertificates, verifyLeaderHostname, peers,
                electionTimeout);
    }

    /** Whether this broker elects its own leader rather than being told which role to take. */
    public boolean electsItsLeader() {
        return !peers.isEmpty();
    }

    /**
     * The membership to adopt if this broker's log holds none.
     *
     * <p>A cluster has to start somewhere, and the first brokers have no log to read each other out
     * of and no leader to ask. This is that starting point and nothing more: the moment a membership
     * record exists it wins, here and on every later restart. A broker joining an existing cluster
     * therefore does not need a correct list at all -- it needs one entry, the broker it should ask.
     */
    public Membership bootstrapMembership() {
        if (peers.isEmpty() || peer(brokerId).isEmpty()) {
            // A list that does not name this broker is a list of brokers to *ask*, not a cluster to
            // join -- see joining(). Adopting it would be this broker inventing a cluster it is not
            // in, and in the worst case a cluster of one that elects itself while the real one is
            // still running.
            return Membership.NONE;
        }
        return Membership.of(peers.stream().map(Peer::asMember).toList());
    }

    /**
     * A broker joining a cluster that already exists, told only where to find it.
     *
     * <p>The difference from {@link #cluster} is what this broker does before it has heard from
     * anybody, and it is the whole reason the two are separate. A founding member adopts the
     * configured list as the cluster: there is no log to read one from, and every founder adopts the
     * same list, so they all compute the same majority. A joiner must not do that. Its list names
     * brokers to ask, not a cluster, and if it adopted the list as a membership it would be a
     * one-broker cluster that elects itself leader -- in the same epoch as the real one, which is the
     * failure every other guarantee here rests on not happening.
     *
     * <p>So a joiner starts with <em>no</em> membership. It works through its seeds until one of them
     * is the leader and serves it, and it does not vote or stand meanwhile, because it does not yet
     * know what a majority is. An operator then adds it with {@code add-broker} on the leader;
     * starting it is only half the job, and the half that does nothing on its own.
     *
     * <p><b>Name every broker you know of.</b> A refusal from a follower names the leader but not its
     * address -- it is a string in a message, and the address lives in the membership, which is
     * exactly what a joiner has not got yet. So a joiner seeded with one broker that turns out to be
     * a follower has been told the leader's name and has no way to reach it, and will go on asking
     * the only broker it can reach for as long as that broker is not the leader. Rotating through
     * several seeds is what finds the leader, so the list is about reachability rather than about
     * counting, and a stale entry in it costs one refused connection. This is what every Raft
     * implementation asks for an initial peer list for, and it is the same reason.
     *
     * @param seeds brokers already in the cluster; give all of them that you know, because a seed
     *              that is not the leader can only redirect by name and a joiner cannot resolve one
     */
    public static ReplicationConfig joining(String brokerId, List<Peer> seeds) {
        List<Peer> members = List.copyOf(seeds);
        if (members.isEmpty()) {
            throw new IllegalArgumentException("a joining broker needs at least one broker to ask");
        }
        if (members.stream().anyMatch(peer -> peer.id().equals(brokerId))) {
            throw new IllegalArgumentException("the seed list names this broker, '" + brokerId
                    + "'; a joining broker lists the cluster it is asking, not itself. Use "
                    + "cluster() to found a cluster and joining() to join one that exists.");
        }
        return new ReplicationConfig(ReplicationRole.FOLLOWER, brokerId, null, 0, 0,
                DEFAULT_LEASE_TIMEOUT, DEFAULT_FETCH_WAIT, DEFAULT_BATCH_RECORDS,
                DEFAULT_RETRY_DELAY, null, null, null, true, members, DEFAULT_ELECTION_TIMEOUT);
    }

    /** How many votes a candidate needs, its own included. */
    public int quorum() {
        return peers.size() / 2 + 1;
    }

    /** Every broker in the cluster but this one. */
    public List<Peer> otherPeers() {
        return peers.stream().filter(peer -> !peer.id().equals(brokerId)).toList();
    }

    public java.util.Optional<Peer> peer(String id) {
        return peers.stream().filter(peer -> peer.id().equals(id)).findFirst();
    }

    /** Whether this broker replicates at all, as either end of a link. */
    public boolean isReplicating() {
        return role == ReplicationRole.FOLLOWER || minimumReplicas > 0
                || !"standalone".equals(brokerId);
    }

    public boolean isFollower() {
        return role == ReplicationRole.FOLLOWER;
    }

    /**
     * The authorities the leader's certificate has to come from, read from their file as it is now.
     *
     * @throws IOException if it cannot be read, or holds anything but certificates
     */
    public Collection<? extends Certificate> readLeaderTrust() throws IOException {
        Collection<? extends Certificate> certificates;
        try (InputStream file = Files.newInputStream(leaderTrustCertificates)) {
            certificates = CertificateFactory.getInstance("X.509").generateCertificates(file);
        } catch (CertificateException e) {
            throw new IOException(leaderTrustCertificates + " is not a file of certificates", e);
        }
        if (certificates.isEmpty()) {
            throw new IOException(leaderTrustCertificates
                    + " holds no certificates, so nothing would be trusted");
        }
        return certificates;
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
