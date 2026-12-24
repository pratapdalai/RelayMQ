package com.infymq.server;

import com.infymq.core.QueueManager;
import com.infymq.core.wal.SyncPolicy;
import com.infymq.core.wal.WriteAheadLog;
import com.infymq.protocol.Protocol;
import com.infymq.server.security.AccessPolicy;
import com.infymq.server.security.Authenticator;
import com.infymq.server.security.PasswordFileAuthenticator;
import com.infymq.server.security.SecurityConfig;
import com.infymq.server.security.TlsConfig;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;

/**
 * Starts a broker from the command line.
 *
 * <pre>
 *   java -jar infymq-server.jar [--data DIR] [--port N] [--bind ADDRESS] [--sync POLICY]
 * </pre>
 *
 * <p>Defaults are the safe ones: {@code ./infymq-data}, port {@value ServerConfig#DEFAULT_PORT},
 * loopback only, and {@link SyncPolicy#ALWAYS}. An operator has to ask for anything weaker, because
 * every one of those defaults is the choice that cannot lose a message or expose a queue by
 * accident.
 */
public final class Launcher {

    private Launcher() {
    }

    /**
     * Starts the broker, or explains why it will not.
     *
     * <p>A configuration that is refused is reported as a sentence rather than a stack trace. An
     * operator reading a stack trace reasonably concludes the broker crashed and looks for a bug;
     * these refusals are decisions, and should read as such.
     */
    public static void main(String[] args) throws Exception {
        try {
            run(args);
        } catch (IllegalArgumentException | java.io.IOException e) {
            System.err.println("infymq: " + e.getMessage());
            System.exit(2);
        }
    }

    private static void run(String[] args) throws Exception {
        Path dataDirectory = Path.of("infymq-data");
        int port = ServerConfig.DEFAULT_PORT;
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

        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--data" -> dataDirectory = Path.of(requireValue(args, ++i, flag));
                case "--port" -> port = Integer.parseInt(requireValue(args, ++i, flag));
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
                allowPasswordsOverPlaintext);
        ServerConfig serverConfig = new ServerConfig(bindAddress, port, 1, 0, 4,
                Duration.ofSeconds(5), prunePeriod, Protocol.MAX_FRAME_BYTES,
                Duration.ofSeconds(30), security);

        if (syncPolicy != SyncPolicy.ALWAYS) {
            System.err.println("WARNING: --sync " + syncPolicy
                    + " does not give assured delivery; a power failure can lose acknowledged messages");
        }

        QueueManager manager = QueueManager.open(dataDirectory, walConfig, Clock.systemUTC());
        QueueManager.RecoveryReport report = manager.recoveryReport();
        System.out.println("recovered " + report.messagesRecovered() + " message(s) across "
                + report.queuesRecovered() + " queue(s) from " + report.recordsReplayed() + " log record(s)");
        if (report.transactionsDiscarded() > 0) {
            System.out.println("discarded " + report.transactionsDiscarded()
                    + " transaction(s) that were open when the broker last stopped");
        }

        InfyMqServer server = InfyMqServer.start(manager, serverConfig);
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
        }, "infymq-shutdown"));

        System.out.println("INFYMQ listening on " + server.bindAddress() + ":" + server.port()
                + " (protocol v" + Protocol.VERSION + ", sync=" + syncPolicy + ")");
        stopped.await();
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
     * Reads a prune period in minutes, or {@code off}.
     *
     * <p>Minutes rather than an ISO duration because this is a number an operator types, and
     * {@code off} is spelled out rather than being written as {@code 0}: turning automatic disk
     * reclamation off should look deliberate in a start-up script.
     */
    private static Duration parsePrunePeriod(String value) {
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
                INFYMQ broker

                  --data DIR      data directory (default: ./infymq-data)
                  --port N        TCP port, 0 for any free port (default: 7999)
                  --bind ADDRESS  interface to bind (default: 127.0.0.1)
                  --sync POLICY   ALWAYS | INTERVAL | NEVER (default: ALWAYS)
                  --prune-period MINUTES             how often to discard log records
                                  recovery no longer reads, or 'off' (default: 60).
                                  Pruning is what keeps the data directory bounded.
                  --help          this message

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
                  --insecure-allow-plaintext-passwords
                                  accept passwords without TLS. Only where something
                                  else already encrypts the path.

                Generate a password hash with:
                  java -cp ... com.infymq.server.security.PasswordTool

                Binding beyond 127.0.0.1 is refused unless --users and --policy are
                given: an unauthenticated broker on a routable address lets anyone who
                can reach the port read and write every queue.""");
    }
}
