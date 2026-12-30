package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.BodyCache;
import com.relaymq.core.wal.LogWriteFailedException;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Protocol;
import com.relaymq.core.ReplicationRole;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Authenticator;
import com.relaymq.server.security.LoginLimit;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TlsConfig;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

/**
 * Starts a broker from the command line.
 *
 * <pre>
 *   java -jar relaymq-server.jar [--data DIR] [--port N] [--amqp-port N] [--bind ADDRESS]
 *                              [--sync POLICY]
 * </pre>
 *
 * <p>Defaults are the safe ones: {@code ./relaymq-data}, port {@value ServerConfig#DEFAULT_PORT},
 * loopback only, and {@link SyncPolicy#ALWAYS}. An operator has to ask for anything weaker, because
 * every one of those defaults is the choice that cannot lose a message or expose a queue by
 * accident.
 */
public final class Launcher {

    /** What the process exits with when a write to the log has failed; a refused start is 2. */
    static final int LOG_FAILED = 3;

    private Launcher() {
    }

    /**
     * Stops the process when the log can no longer be written to.
     *
     * <p>Because there is nothing left for it to do. It cannot accept a message, acknowledge one or
     * return one, and it can no longer settle what it has already handed out; a restart cuts away
     * the write that failed and can do all of that again, if the disk can. In a cluster it matters
     * more: a leader that stayed up refusing every write would go on answering its followers, and
     * none of them would stand in its place.
     *
     * <p>On a thread of its own, since the news arrives on one that may hold the broker's locks and
     * the shutdown needs them.
     */
    static void stopWhenTheLogFails(QueueManager manager, java.util.function.IntConsumer exit) {
        manager.onLogFailure(cause -> {
            System.err.println("relaymq: a write to the log failed (" + cause.getMessage() + ")."
                    + " Stopping, because nothing can be accepted or acknowledged until the broker"
                    + " is restarted. Everything forced to the disk before this is safe.");
            new Thread(() -> exit.accept(LOG_FAILED), "relaymq-log-failed").start();
        });
    }

    /**
     * Starts the broker, or explains why it will not.
     *
     * <p>A configuration that is refused is reported as a sentence rather than a stack trace. An
     * operator reading a stack trace reasonably concludes the broker crashed and looks for a bug;
     * these refusals are decisions, and should read as such.
     */
    public static void main(String[] args) throws Exception {
        OneLineFormatter.install();
        try {
            run(args);
        } catch (IllegalArgumentException | java.io.IOException e) {
            System.err.println("relaymq: " + e.getMessage());
            System.exit(statusOf(e));
        }
    }

    /** A start that is refused is for a person to put right. One the disk failed may work next time. */
    static int statusOf(Exception refusal) {
        return refusal instanceof LogWriteFailedException ? LOG_FAILED : 2;
    }

    private static void run(String[] args) throws Exception {
        Path dataDirectory = Path.of("relaymq-data");
        int port = ServerConfig.DEFAULT_PORT;
        int amqpPort = ServerConfig.DEFAULT_AMQP_PORT;
        int metricsPort = ServerConfig.METRICS_DISABLED;
        int adminPort = AdminConfig.DISABLED;
        AdminConfig.Access adminAccess = AdminConfig.Access.READ_WRITE;
        AdminConfig.Transport adminTransport = null;
        String bindAddress = ServerConfig.LOOPBACK;
        SyncPolicy syncPolicy = SyncPolicy.ALWAYS;
        Path userFile = null;
        Path policyFile = null;
        Path tlsCertificate = null;
        Path tlsKey = null;
        String tlsKeyPassword = null;
        Path tlsClientAuthorities = null;
        TlsConfig.ClientCertificates clientCertificates = TlsConfig.ClientCertificates.NONE;
        boolean allowPasswordsOverPlaintext = false;
        Duration prunePeriod = ServerConfig.DEFAULT_PRUNE_PERIOD;
        int brokerThreads = ServerConfig.defaultBrokerThreads();
        long bodyCacheBytes = BodyCache.DEFAULT_MAX_BYTES;
        int maxQueueDepth = QueueManager.UNLIMITED_QUEUE_DEPTH;
        int maxConnections = ConnectionLimit.UNLIMITED;
        int maxLoginFailures = LoginLimit.DEFAULT_FAILURES;
        long minFreeDiskBytes = DEFAULT_MIN_FREE_DISK_BYTES;
        String role = null;
        String brokerId = null;
        String leaderAddress = null;
        int minimumReplicas = 0;
        String replicaUser = null;
        char[] replicaPassword = null;
        Path leaderTrust = null;
        java.util.List<ReplicationConfig.Peer> peers = new java.util.ArrayList<>();
        Duration electionTimeout = ReplicationConfig.DEFAULT_ELECTION_TIMEOUT;

        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--data" -> dataDirectory = Path.of(requireValue(args, ++i, flag));
                case "--port" -> port = Integer.parseInt(requireValue(args, ++i, flag));
                case "--amqp-port" -> amqpPort = parseAmqpPort(requireValue(args, ++i, flag));
                case "--metrics-port" -> metricsPort =
                        parseMetricsPort(requireValue(args, ++i, flag));
                case "--admin-port" -> adminPort = parseAdminPort(requireValue(args, ++i, flag));
                case "--admin-read-only" -> adminAccess = AdminConfig.Access.READ_ONLY;
                case "--admin-transport" -> adminTransport = AdminConfig.Transport.valueOf(
                        requireValue(args, ++i, flag).toUpperCase(Locale.ROOT));
                case "--bind" -> bindAddress = requireValue(args, ++i, flag);
                case "--sync" -> syncPolicy = SyncPolicy.valueOf(
                        requireValue(args, ++i, flag).toUpperCase());
                case "--users" -> userFile = Path.of(requireValue(args, ++i, flag));
                case "--policy" -> policyFile = Path.of(requireValue(args, ++i, flag));
                case "--tls-cert" -> tlsCertificate = Path.of(requireValue(args, ++i, flag));
                case "--tls-key" -> tlsKey = Path.of(requireValue(args, ++i, flag));
                case "--tls-key-password" -> tlsKeyPassword = requireValue(args, ++i, flag);
                case "--tls-client-ca" -> tlsClientAuthorities =
                        Path.of(requireValue(args, ++i, flag));
                case "--tls-client-certificates" -> clientCertificates =
                        TlsConfig.ClientCertificates.valueOf(
                                requireValue(args, ++i, flag).toUpperCase());
                case "--prune-period" -> prunePeriod =
                        parsePrunePeriod(requireValue(args, ++i, flag));
                case "--broker-threads" -> brokerThreads =
                        Integer.parseInt(requireValue(args, ++i, flag));
                case "--body-cache" -> bodyCacheBytes =
                        parseBodyCacheBytes(requireValue(args, ++i, flag));
                case "--max-queue-depth" -> maxQueueDepth =
                        parseLimit(flag, requireValue(args, ++i, flag));
                case "--max-connections" -> maxConnections =
                        parseLimit(flag, requireValue(args, ++i, flag));
                case "--max-login-failures" -> maxLoginFailures =
                        parseLimit(flag, requireValue(args, ++i, flag));
                case "--min-free-disk" -> minFreeDiskBytes =
                        parseMinFreeDisk(requireValue(args, ++i, flag));
                case "--role" -> role = requireValue(args, ++i, flag);
                case "--broker-id" -> brokerId = requireValue(args, ++i, flag);
                case "--leader" -> leaderAddress = requireValue(args, ++i, flag);
                case "--minimum-replicas" -> minimumReplicas =
                        Integer.parseInt(requireValue(args, ++i, flag));
                case "--replica-user" -> replicaUser = requireValue(args, ++i, flag);
                case "--replica-password-stdin" -> replicaPassword = readPasswordFromStdin();
                case "--leader-trust" -> leaderTrust = Path.of(requireValue(args, ++i, flag));
                case "--peer" -> peers.add(parsePeer(requireValue(args, ++i, flag)));
                case "--election-timeout" -> electionTimeout = Duration.ofMillis(
                        Math.round(Double.parseDouble(requireValue(args, ++i, flag)) * 1000));
                case "--insecure-allow-plaintext-passwords" -> allowPasswordsOverPlaintext = true;
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> {
                    System.err.println("unknown option: " + flag);
                    printUsage();
                    System.exit(2);
                }
            }
        }

        WriteAheadLog.Config walConfig = new WriteAheadLog.Config(
                syncPolicy, 64L * 1024 * 1024, syncPolicy == SyncPolicy.INTERVAL ? 100 : 0);

        SecurityConfig security = buildSecurity(userFile, policyFile, tlsCertificate, tlsKey,
                tlsKeyPassword, clientCertificates, tlsClientAuthorities,
                allowPasswordsOverPlaintext).withLoginLimit(new LoginLimit(maxLoginFailures));
        ReplicationConfig replication = buildReplication(role, brokerId, leaderAddress,
                minimumReplicas, replicaUser, replicaPassword, leaderTrust, peers, electionTimeout);
        ServerConfig serverConfig = new ServerConfig(bindAddress, port, amqpPort, 1, 0, brokerThreads,
                Duration.ofSeconds(5), prunePeriod, Protocol.MAX_FRAME_BYTES,
                Duration.ofSeconds(30), security, replication, metricsPort,
                buildAdmin(adminPort, adminAccess, adminTransport, security), maxConnections);

        if (syncPolicy != SyncPolicy.ALWAYS) {
            System.err.println("WARNING: --sync " + syncPolicy
                    + " does not give assured delivery; a power failure can lose acknowledged messages");
        }

        QueueManager manager = QueueManager.open(dataDirectory, walConfig, Clock.systemUTC(),
                replication.role(), bodyCacheBytes);
        stopWhenTheLogFails(manager, System::exit);
        QueueManager.RecoveryReport report = manager.recoveryReport();
        System.out.println("recovered " + report.messagesRecovered() + " message(s) across "
                + report.queuesRecovered() + " queue(s) from " + report.recordsReplayed() + " log record(s)");
        if (report.transactionsDiscarded() > 0) {
            System.out.println("discarded " + report.transactionsDiscarded()
                    + " transaction(s) that were open when the broker last stopped");
        }
        if (report.transactionsInDoubt() > 0) {
            // Printed because it is something an operator has to act on, not just a statistic. These
            // transactions are holding messages and will go on holding them until a transaction
            // manager resolves them or an administrator does.
            System.out.println("recovered " + report.transactionsInDoubt()
                    + " prepared transaction(s) still in doubt; they hold messages until resolved");
        }

        // Before the listener starts, so there is no moment at which a client is served by a broker
        // that has not yet been told its limits.
        manager.limitQueueDepth(maxQueueDepth);
        manager.requireFreeSpace(minFreeDiskBytes);
        System.out.println(describeLimits(maxQueueDepth, maxConnections, minFreeDiskBytes,
                maxLoginFailures));

        RelayMqServer server;
        try {
            server = RelayMqServer.start(manager, serverConfig);
        } catch (Exception e) {
            try {
                manager.close();
            } catch (Exception closing) {
                e.addSuppressed(closing);
            }
            if (manager.logHasFailed()) {
                throw new LogWriteFailedException(e);
            }
            throw e;
        }
        CountDownLatch stopped = new CountDownLatch(1);

        // Stop in the right order on Ctrl-C: the listener first, so no new work arrives, then the
        // queue manager, which forces the log on its way out.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("shutting down");
            server.close();
            try {
                manager.close();
            } catch (IOException e) {
                System.err.println("failed to close the queue manager cleanly: " + e.getMessage());
            }
            stopped.countDown();
        }, "relaymq-shutdown"));

        System.out.println("RelayMQ listening on " + server.bindAddress() + ":" + server.port()
                + " (protocol v" + Protocol.OLDEST_VERSION + " to v" + Protocol.VERSION
                + ", log format " + manager.logFormat() + ", sync=" + syncPolicy + ")");
        if (serverConfig.isAmqpEnabled()) {
            // On its own line and in the same place an operator looks for the first one. A second
            // listener nobody mentions is a port somebody finds open and cannot account for.
            System.out.println("AMQP 1.0 listening on " + server.bindAddress() + ":"
                    + server.amqpPort());
        }
        if (replication.electsItsLeader()) {
            System.out.println("cluster: '" + replication.brokerId() + "' of "
                    + replication.peers().size() + " (" + replication.peers()
                    + "); a write must reach " + replication.quorum()
                    + ", and an election needs the same");
        } else if (replication.isReplicating()) {
            System.out.println("replication: " + manager.role().name().toLowerCase()
                    + " '" + replication.brokerId() + "'"
                    + (replication.isFollower()
                            ? ", following " + replication.leaderHost() + ":" + replication.leaderPort()
                            : ", requiring " + replication.minimumReplicas() + " replica(s) per write"));
        }
        stopped.await();
    }

    /**
     * Parses an AMQP port, where 'off' is a legitimate answer.
     *
     * <p>Spelled as a word rather than as -1, because an operator turning the listener off should
     * be able to read the command line back and see that they did.
     */
    private static int parseAmqpPort(String value) {
        if ("off".equalsIgnoreCase(value) || "none".equalsIgnoreCase(value)) {
            return ServerConfig.AMQP_DISABLED;
        }
        int port = Integer.parseInt(value);
        if (port < 0) {
            throw new IllegalArgumentException(
                    "--amqp-port takes a port or 'off', not " + value);
        }
        return port;
    }

    /**
     * How to serve the admin API, with a transport chosen for the operator when they did not say.
     *
     * <p>The default is the one that cannot be wrong: TLS where this broker has a certificate,
     * plaintext where it has none. Defaulting to plaintext throughout would hand the console's
     * passwords to the network on a broker that had gone to the trouble of configuring TLS;
     * defaulting to TLS throughout would refuse to start a development broker that has no
     * certificate. Neither silently weakens anything, because the one remaining case -- plaintext in
     * front of a proxy that encrypts -- has to be asked for by name.
     */
    static AdminConfig buildAdmin(int port, AdminConfig.Access access,
                                  AdminConfig.Transport transport, SecurityConfig security) {
        if (port == AdminConfig.DISABLED) {
            return AdminConfig.disabled();
        }
        AdminConfig.Transport chosen = transport != null
                ? transport
                : security.tls() != null
                        ? AdminConfig.Transport.TLS
                        : AdminConfig.Transport.PLAINTEXT;
        return new AdminConfig(port, access, chosen);
    }

    /** The admin port, or {@code on} for the conventional one, or {@code off}. */
    static int parseAdminPort(String value) {
        if ("off".equalsIgnoreCase(value) || "none".equalsIgnoreCase(value)) {
            return AdminConfig.DISABLED;
        }
        if ("on".equalsIgnoreCase(value)) {
            return AdminConfig.DEFAULT_PORT;
        }
        int port = Integer.parseInt(value);
        if (port < 0) {
            throw new IllegalArgumentException(
                    "--admin-port takes a port, 'on' or 'off', not " + value);
        }
        return port;
    }

    /**
     * The metrics port, or {@code on} for the conventional one, or {@code off}.
     *
     * <p>{@code on} exists because an operator who wants metrics usually does not care which port,
     * and {@code --metrics-port on} reads better than looking 9099 up.
     */
    static int parseMetricsPort(String value) {
        if ("off".equalsIgnoreCase(value) || "none".equalsIgnoreCase(value)) {
            return ServerConfig.METRICS_DISABLED;
        }
        if ("on".equalsIgnoreCase(value)) {
            return ServerConfig.DEFAULT_METRICS_PORT;
        }
        int port = Integer.parseInt(value);
        if (port < 0) {
            throw new IllegalArgumentException(
                    "--metrics-port takes a port, 'on' or 'off', not " + value);
        }
        return port;
    }

    private static String requireValue(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException(flag + " needs a value");
        }
        return args[index];
    }

    /**
     * Assembles the security configuration from the flags, refusing the combinations that do not
     * mean what the operator appears to think they mean.
     *
     * <p>Two refusals in particular. A user file with no policy would authenticate everyone and then
     * permit nothing, which looks like a broken broker rather than a configuration mistake. A policy
     * with no user file would write rules about roles that nothing can ever hold.
     */
    private static SecurityConfig buildSecurity(
            Path userFile, Path policyFile, Path tlsCertificate, Path tlsKey,
            String tlsKeyPassword, TlsConfig.ClientCertificates clientCertificates,
            Path tlsClientAuthorities, boolean allowPasswordsOverPlaintext) throws IOException {

        if ((tlsCertificate == null) != (tlsKey == null)) {
            throw new IllegalArgumentException(
                    "--tls-cert and --tls-key go together; one without the other configures nothing");
        }
        if (userFile == null && policyFile != null) {
            throw new IllegalArgumentException(
                    "--policy without --users writes rules about roles that no one can hold, "
                            + "because nothing would ever authenticate");
        }
        if (userFile != null && policyFile == null) {
            throw new IllegalArgumentException(
                    "--users without --policy would authenticate every user and then permit none "
                            + "of them anything; add --policy");
        }

        TlsConfig tls = null;
        if (tlsCertificate != null) {
            tls = new TlsConfig(tlsCertificate, tlsKey, tlsKeyPassword, clientCertificates,
                    tlsClientAuthorities);
        }

        if (userFile == null) {
            if (tls == null) {
                return SecurityConfig.insecureDevelopment();
            }
            // TLS without authentication is a real configuration: the traffic is encrypted and the
            // broker is reachable only by things that already have network access to it.
            return new SecurityConfig(Authenticator.allowAnonymous(),
                    AccessPolicy.allowEverything(), tls, false);
        }

        Authenticator authenticator = PasswordFileAuthenticator.load(userFile);
        AccessPolicy policy = AccessPolicy.load(policyFile);
        SecurityConfig security =
                new SecurityConfig(authenticator, policy, tls, allowPasswordsOverPlaintext);
        if (tls == null) {
            System.err.println("WARNING: authentication is enabled without TLS, so every password "
                    + "crosses the network in the clear");
        }
        return security;
    }

    /**
     * Assembles the replication configuration, refusing combinations that cannot work.
     *
     * <p>A broker id is required as soon as replication is asked for: it is how a leader counts a
     * replica towards a quorum, and two replicas sharing one would be counted as one, making a write
     * look replicated to two machines when it reached one.
     */
    private static ReplicationConfig buildReplication(
            String role, String brokerId, String leaderAddress, int minimumReplicas,
            String replicaUser, char[] replicaPassword, Path leaderTrust,
            java.util.List<ReplicationConfig.Peer> peers, Duration electionTimeout) {

        if (!peers.isEmpty()) {
            if (role != null) {
                throw new IllegalArgumentException(
                        "--role and --peer are different deployments. --peer elects a leader, so no "
                                + "broker is given one; --role fixes the roles and leaves promotion "
                                + "to an operator. Pick one.");
            }
            if (leaderAddress != null) {
                throw new IllegalArgumentException(
                        "--leader names a fixed leader and makes no sense with --peer, where the "
                                + "cluster elects one");
            }
            if (minimumReplicas > 0) {
                throw new IllegalArgumentException(
                        "--minimum-replicas is not configurable with --peer: a write must reach a "
                                + "majority, because a majority is what an election needs, and the "
                                + "two have to be the same number");
            }
            if (brokerId == null || brokerId.isBlank()) {
                throw new IllegalArgumentException(
                        "--broker-id is required with --peer, and must be one of the peer ids: it is "
                                + "how this broker's own vote and position are counted");
            }
            ReplicationConfig cluster = ReplicationConfig.cluster(brokerId, peers)
                    .withElectionTimeout(electionTimeout);
            if (replicaUser != null) {
                if (replicaPassword == null) {
                    throw new IllegalArgumentException(
                            "--replica-user needs --replica-password-stdin");
                }
                cluster = cluster.withCredentials(replicaUser, replicaPassword);
            } else if (replicaPassword != null) {
                throw new IllegalArgumentException("--replica-password-stdin needs --replica-user");
            }
            if (leaderTrust != null) {
                cluster = cluster.withLeaderTrust(leaderTrust);
            } else if (replicaUser != null) {
                System.err.println("WARNING: this broker authenticates to its peers without TLS, so "
                        + "its password and every message it fetches cross the network in the clear");
            }
            return cluster;
        }

        if (role == null) {
            if (leaderAddress != null || minimumReplicas > 0 || brokerId != null) {
                throw new IllegalArgumentException(
                        "--role leader or --role follower is needed before any other replication "
                                + "option takes effect");
            }
            return ReplicationConfig.standalone();
        }
        ReplicationRole wanted = switch (role.toLowerCase(java.util.Locale.ROOT)) {
            case "leader" -> ReplicationRole.LEADER;
            case "follower" -> ReplicationRole.FOLLOWER;
            default -> throw new IllegalArgumentException(
                    "--role takes 'leader' or 'follower', not '" + role + "'");
        };
        if (brokerId == null || brokerId.isBlank()) {
            throw new IllegalArgumentException(
                    "--broker-id is required with --role: a replica is counted towards a write by "
                            + "that name, and two replicas sharing one would be counted as one");
        }

        if (wanted == ReplicationRole.LEADER) {
            if (leaderAddress != null) {
                throw new IllegalArgumentException(
                        "--leader names the broker to follow and makes no sense with --role leader");
            }
            return ReplicationConfig.leader(brokerId).withMinimumReplicas(minimumReplicas);
        }

        if (leaderAddress == null) {
            throw new IllegalArgumentException(
                    "--role follower needs --leader HOST:PORT; a follower that does not know its "
                            + "leader does nothing at all");
        }
        if (minimumReplicas > 0) {
            throw new IllegalArgumentException(
                    "--minimum-replicas is a leader's write concern and has no meaning on a follower");
        }
        int colon = leaderAddress.lastIndexOf(':');
        if (colon <= 0 || colon == leaderAddress.length() - 1) {
            throw new IllegalArgumentException(
                    "--leader takes HOST:PORT, not '" + leaderAddress + "'");
        }
        String host = leaderAddress.substring(0, colon);
        int leaderPort;
        try {
            leaderPort = Integer.parseInt(leaderAddress.substring(colon + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "--leader takes HOST:PORT, and '" + leaderAddress.substring(colon + 1)
                            + "' is not a port");
        }
        if (replicaUser != null && replicaPassword == null) {
            throw new IllegalArgumentException(
                    "--replica-user needs --replica-password-stdin; a replica has to authenticate "
                            + "like anything else that connects");
        }
        if (replicaPassword != null && replicaUser == null) {
            throw new IllegalArgumentException("--replica-password-stdin needs --replica-user");
        }

        ReplicationConfig follower = ReplicationConfig.follower(brokerId, host, leaderPort);
        if (replicaUser != null) {
            follower = follower.withCredentials(replicaUser, replicaPassword);
        }
        if (leaderTrust != null) {
            follower = follower.withLeaderTrust(leaderTrust);
        } else if (replicaUser != null) {
            System.err.println("WARNING: this replica authenticates to its leader without TLS, so "
                    + "its password and every message it fetches cross the network in the clear");
        }
        return follower;
    }

    /** Reads {@code id@host:port}. */
    private static ReplicationConfig.Peer parsePeer(String value) {
        int at = value.indexOf('@');
        int colon = value.lastIndexOf(':');
        if (at < 1 || colon < at + 2 || colon == value.length() - 1) {
            throw new IllegalArgumentException(
                    "--peer takes ID@HOST:PORT, not '" + value + "'");
        }
        try {
            return new ReplicationConfig.Peer(value.substring(0, at),
                    value.substring(at + 1, colon),
                    Integer.parseInt(value.substring(colon + 1)));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--peer takes ID@HOST:PORT, and '"
                    + value.substring(colon + 1) + "' is not a port");
        }
    }

    /**
     * Reads the replica's password from standard input.
     *
     * <p>Not a {@code --replica-password} flag, because a password on a command line is visible in
     * the process list to every user on the machine and is written to the shell's history.
     */
    private static char[] readPasswordFromStdin() throws IOException {
        java.io.BufferedReader reader = new java.io.BufferedReader(
                new java.io.InputStreamReader(System.in, java.nio.charset.StandardCharsets.UTF_8));
        String line = reader.readLine();
        if (line == null || line.isBlank()) {
            throw new IllegalArgumentException(
                    "--replica-password-stdin expects the password on standard input");
        }
        return line.toCharArray();
    }

    /**
     * Reads a prune period in minutes, or {@code off}.
     *
     * <p>Minutes rather than an ISO duration because this is a number an operator types, and
     * {@code off} is spelled out rather than being written as {@code 0}: turning automatic disk
     * reclamation off should look deliberate in a start-up script.
     */
    static long parseBodyCacheBytes(String value) {
        long megabytes;
        try {
            megabytes = Long.parseLong(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "--body-cache takes a number of megabytes, not '" + value + "'");
        }
        if (megabytes < 0) {
            throw new IllegalArgumentException(
                    "--body-cache cannot be negative; 0 disables the cache, which is slower and "
                            + "just as safe, because the bodies are read back from the log either way");
        }
        return megabytes * 1024 * 1024;
    }

    /**
     * How much disk an unattended broker keeps free: 512 MiB.
     *
     * <p>On by default, unlike the other two limits, because it is the one whose absence cannot be
     * recovered from. A queue with no depth limit or a broker with no connection limit degrades; a
     * broker that has filled its disk can no longer record an acknowledgement, so nothing can drain
     * it and it stays full. Eight log segments is room for a prune to restate what it must and for
     * consumers to acknowledge a great deal of work, and it is small beside any disk a broker
     * should be given.
     */
    static final long DEFAULT_MIN_FREE_DISK_BYTES = 512L * 1024 * 1024;

    /**
     * Reads a count for {@code --max-queue-depth} and the like, or {@code off}.
     *
     * <p>{@code off} is spelled out and zero is refused, for the reason {@code --prune-period} does
     * the same: zero is the natural thing to type for "none allowed", which is the opposite of what
     * it would mean here, and a broker that accepts no connections because of a typing mistake
     * looks exactly like a broker that is down.
     */
    static int parseLimit(String flag, String value) {
        if (value.equalsIgnoreCase("off")) {
            return 0;
        }
        int limit;
        try {
            limit = Integer.parseInt(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " takes a whole number or 'off', not '"
                    + value + "'");
        }
        if (limit < 1) {
            throw new IllegalArgumentException(flag + " must be at least 1; write 'off' for no "
                    + "limit, so that it reads as a decision");
        }
        return limit;
    }

    /** Reads {@code --min-free-disk}: megabytes to keep free, or {@code off}. */
    static long parseMinFreeDisk(String value) {
        if (value.equalsIgnoreCase("off")) {
            return 0;
        }
        long megabytes;
        try {
            megabytes = Long.parseLong(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "--min-free-disk takes a number of megabytes or 'off', not '" + value + "'");
        }
        if (megabytes < 1) {
            throw new IllegalArgumentException("--min-free-disk must be at least 1 megabyte; write "
                    + "'off' to let the broker fill its disk, so that it reads as a decision");
        }
        if (megabytes > Long.MAX_VALUE / (1024 * 1024)) {
            throw new IllegalArgumentException(
                    "--min-free-disk is in megabytes; " + megabytes + " is more than any disk holds");
        }
        return megabytes * 1024 * 1024;
    }

    /** The limits a broker is starting with, as the one line an operator reads at start-up. */
    static String describeLimits(int maxQueueDepth, int maxConnections, long minFreeDiskBytes,
                                 int maxLoginFailures) {
        return "limits: "
                + (maxQueueDepth == 0 ? "no queue depth limit"
                        : maxQueueDepth + " message(s) a queue")
                + ", "
                + (maxConnections == 0 ? "no connection limit"
                        : maxConnections + " client connection(s)")
                + ", "
                + (minFreeDiskBytes == 0 ? "no free disk floor"
                        : (minFreeDiskBytes / (1024 * 1024)) + " MiB of disk kept free")
                + ", "
                + (maxLoginFailures == 0 ? "no limit on failed logins"
                        : maxLoginFailures + " failed login(s) before a wait");
    }

    static Duration parsePrunePeriod(String value) {
        if (value.equalsIgnoreCase("off")) {
            return Duration.ZERO;
        }
        long minutes;
        try {
            minutes = Long.parseLong(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "--prune-period takes a number of minutes, or 'off', not '" + value + "'");
        }
        if (minutes <= 0) {
            throw new IllegalArgumentException(
                    "--prune-period must be a positive number of minutes; write 'off' to disable "
                            + "automatic pruning, so that it reads as a decision");
        }
        return Duration.ofMinutes(minutes);
    }

    private static void printUsage() {
        System.out.println("""
                RelayMQ broker

                  --data DIR      data directory (default: ./relaymq-data)
                  --port N        TCP port, 0 for any free port (default: 7999)
                  --amqp-port N   TCP port for AMQP 1.0, 0 for any free port, or 'off'
                                  (default: 5672, the port IANA assigns to AMQP). A
                                  separate listener, because the two protocols have
                                  different first bytes and guessing is not a handshake.
                  --metrics-port N  serve Prometheus metrics on this port, 'on' for 9099, or 'off'
                                  (default off; the endpoint is unauthenticated)
                  --admin-port N  serve the admin API and console on this port, 'on' for 9900,
                                  or 'off' (default off). Authenticated against --users and
                                  --policy, exactly as the wire protocol is.
                  --admin-read-only
                                  serve only the reads: GET works, everything else is refused
                                  whoever asks. For an endpoint that may be watched and not
                                  changed.
                  --admin-transport TLS | PLAINTEXT | TLS_TERMINATED_BY_A_PROXY
                                  default: TLS when --tls-cert is set, PLAINTEXT otherwise.
                                  A password sent to a PLAINTEXT endpoint is refused, since
                                  Basic re-sends it on every request.
                  --bind ADDRESS  interface to bind (default: 127.0.0.1)
                  --sync POLICY   ALWAYS | INTERVAL | NEVER (default: ALWAYS)
                  --prune-period MINUTES             how often to discard log records
                                  recovery no longer reads, or 'off' (default: 60).
                                  Pruning is what keeps the data directory bounded.
                  --broker-threads N                 threads running queue work, which
                                  block on fsync (default: 4x cores, 16 to 64). This is
                                  also how many writes can share one disk flush, so it
                                  bounds write throughput; raise it before anything else.
                  --body-cache MB how much heap to spend caching message bodies, or 0
                                  (default: 64). A persistent message's body lives in
                                  the log, not in the queue, and is read back on
                                  delivery; this only decides how often that read is
                                  avoided. It is not a correctness setting: 0 is slower
                                  and just as safe.
                  --help          this message

                Limits. What the broker refuses to take on, so that one producer
                or one full disk cannot take the rest of it down.

                  --min-free-disk MB        accept no new message while less than
                                  this is free on the data directory's volume, or
                                  'off' (default: 512). Acknowledgements are still
                                  accepted below it, because consuming is what frees
                                  the space.
                  --max-queue-depth N       the most messages one queue may hold,
                                  ready and in flight together, or 'off' (default:
                                  off). A put to a full queue is refused with
                                  QUEUE_FULL; nothing already held is ever dropped.
                  --max-connections N       the most clients connected at once,
                                  both listeners together, or 'off' (default: off).
                                  An administrator and a replica are let in past it.

                Security. --users and --policy go together; neither alone is a
                configuration that does anything useful.

                  --users FILE    name:passwordHash:roles, one user per line
                  --policy FILE   role:queuePattern:permissions, one rule per line
                  --tls-cert FILE certificate chain, PEM
                  --tls-key FILE  private key, PEM
                  --tls-key-password PASSWORD        if the key is encrypted
                  --tls-client-certificates MODE     none | optional | required
                  --tls-client-ca FILE               the CA that issues client
                                  certificates, PEM. Required whenever client
                                  certificates are asked for: without it the public
                                  trust store would decide, and any certificate from
                                  any public authority would be accepted.
                  --max-login-failures N             wrong passwords for one user from
                                  one address before each further try has to wait,
                                  1 second and then twice as long each time up to 5
                                  minutes, or 'off' (default: 5). Counted over every
                                  port together. Raise it, or switch it off, if
                                  clients reach the broker through something that
                                  makes them all come from one address.
                  --insecure-allow-plaintext-passwords
                                  accept passwords without TLS. Only where something
                                  else already encrypts the path.

                Availability, electing. --peer, given once per broker including
                this one, makes a cluster that elects its own leader and fails
                over on its own. A write must reach a majority, which is the same
                majority an election needs.

                  --peer ID@HOST:PORT       every broker in the cluster, this one
                                  included. Repeat the flag; give every member the
                                  same list, or they would compute different
                                  majorities.
                  --broker-id ID  which of those peers this broker is
                  --election-timeout SECONDS         how long a follower goes
                                  without hearing from the leader before standing
                                  for election (default: 3). Randomised per
                                  attempt, so two followers do not split the vote
                                  forever.

                Availability, fixed. A leader serves clients and ships its log; a
                follower fetches that log and serves nobody until an operator
                promotes it. Nothing elects anybody.

                  --role ROLE     leader | follower
                  --broker-id ID  this broker's name, as replicas are counted by
                  --leader HOST:PORT                 the leader to follow
                  --minimum-replicas N               how many replicas must hold a
                                  write before the leader acknowledges it (leader
                                  only, default 0, which replicates without waiting)
                  --replica-user NAME                the account this replica uses
                  --replica-password-stdin           its password, read from stdin
                  --leader-trust FILE                the CA that issued the leader's
                                  certificate, PEM. Without it the link to the leader
                                  is unencrypted.

                Generate a password hash with:
                  java -cp ... com.relaymq.server.security.PasswordTool

                Binding beyond 127.0.0.1 is refused unless --users and --policy are
                given: an unauthenticated broker on a routable address lets anyone who
                can reach the port read and write every queue.""");
    }
}
