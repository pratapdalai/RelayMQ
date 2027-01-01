package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.BodyCache;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.security.LoginLimit;
import com.relaymq.server.security.TlsConfig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * What the broker has been asked to be, by its command line and by the file {@code --config} names.
 *
 * <p>Both are read as the same flags by the same code, the file first, so that the command line has
 * the last word on anything both of them set. The exception is {@code --peer}, which adds to a list:
 * a peer on the command line replaces the file's list and does not join it, because two halves of two
 * lists are a third cluster, with a majority of its own.
 *
 * <p>A path in the file is taken from the directory the file is in, and one on the command line from
 * the directory the broker was started in. Taken from the latter, the same file would name a new and
 * empty data directory each time the broker was started from somewhere else, and a broker that has
 * lost its messages is what that looks like.
 */
final class BrokerOptions {

    static final String CONFIG = "--config";
    static final String PEER = "--peer";

    /** The flags that are followed by a value. */
    static final Set<String> VALUED = Set.of("--data", "--port", "--amqp-port", "--metrics-port",
            "--admin-port", "--admin-transport", "--bind", "--sync", "--users", "--policy",
            "--tls-cert", "--tls-key", "--tls-key-password", "--tls-key-password-file",
            "--tls-client-ca", "--tls-client-certificates", "--prune-period", "--broker-threads",
            "--body-cache", "--max-queue-depth", "--max-connections", "--max-login-failures",
            "--min-free-disk", "--role", "--broker-id", "--leader", "--minimum-replicas",
            "--replica-user", "--replica-password-file", "--leader-trust", PEER,
            "--election-timeout");

    /** The flags that are not. */
    static final Set<String> SWITCHES = Set.of("--admin-read-only", "--replica-password-stdin",
            "--insecure-allow-plaintext-passwords");

    /** Asked for on the command line and nowhere else. */
    private static final Set<String> COMMANDS = Set.of("--check", "--help", "-h");

    /** An option there is none of, which is answered with the list of those there are. */
    static final class UnknownOption extends IllegalArgumentException {
        UnknownOption(String flag) {
            super("unknown option: " + flag);
        }
    }

    boolean help;
    boolean check;

    Path dataDirectory = Path.of("relaymq-data");
    int port = ServerConfig.DEFAULT_PORT;
    int amqpPort = ServerConfig.DEFAULT_AMQP_PORT;
    int metricsPort = ServerConfig.METRICS_DISABLED;
    int adminPort = AdminConfig.DISABLED;
    AdminConfig.Access adminAccess = AdminConfig.Access.READ_WRITE;
    AdminConfig.Transport adminTransport;
    String bindAddress = ServerConfig.LOOPBACK;
    SyncPolicy syncPolicy = SyncPolicy.ALWAYS;
    Path userFile;
    Path policyFile;
    Path tlsCertificate;
    Path tlsKey;
    Path tlsClientAuthorities;
    TlsConfig.ClientCertificates clientCertificates = TlsConfig.ClientCertificates.NONE;
    boolean allowPasswordsOverPlaintext;
    Duration prunePeriod = ServerConfig.DEFAULT_PRUNE_PERIOD;
    int brokerThreads = ServerConfig.defaultBrokerThreads();
    long bodyCacheBytes = BodyCache.DEFAULT_MAX_BYTES;
    int maxQueueDepth = QueueManager.UNLIMITED_QUEUE_DEPTH;
    int maxConnections = ConnectionLimit.UNLIMITED;
    int maxLoginFailures = LoginLimit.DEFAULT_FAILURES;
    long minFreeDiskBytes = Launcher.DEFAULT_MIN_FREE_DISK_BYTES;
    String role;
    String brokerId;
    String leaderAddress;
    int minimumReplicas;
    String replicaUser;
    Path leaderTrust;
    final List<ReplicationConfig.Peer> peers = new ArrayList<>();
    Duration electionTimeout = ReplicationConfig.DEFAULT_ELECTION_TIMEOUT;

    private String tlsKeyPassword;
    private Path tlsKeyPasswordFile;
    private boolean replicaPasswordFromStdin;
    private Path replicaPasswordFile;

    /** What was asked for and where, for {@code --check}: flag, then a line for each time it counts. */
    private final Map<String, List<String>> asked = new LinkedHashMap<>();

    private BrokerOptions() {
    }

    /**
     * Reads the command line, and the settings file if it names one.
     *
     * @throws UnknownOption            for a flag the broker does not have
     * @throws IllegalArgumentException for anything else that is wrong with either of them
     */
    static BrokerOptions read(String[] args) throws IOException {
        BrokerOptions options = new BrokerOptions();
        Path file = null;
        List<String[]> commandLine = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            if (COMMANDS.contains(flag)) {
                options.check |= flag.equals("--check");
                options.help |= !flag.equals("--check");
            } else if (SWITCHES.contains(flag)) {
                commandLine.add(new String[] {flag, null});
            } else if (flag.equals(CONFIG) || VALUED.contains(flag)) {
                if (++i >= args.length) {
                    throw new IllegalArgumentException(flag + " needs a value");
                }
                if (!flag.equals(CONFIG)) {
                    commandLine.add(new String[] {flag, args[i]});
                } else if (file != null) {
                    throw new IllegalArgumentException("--config can be given once");
                } else {
                    file = path(flag, args[i], null);
                }
            } else {
                throw new UnknownOption(flag);
            }
        }
        if (options.help) {
            return options;
        }

        if (file != null) {
            Path directory = file.toAbsolutePath().normalize().getParent();
            boolean peersOnTheCommandLine =
                    commandLine.stream().anyMatch(setting -> setting[0].equals(PEER));
            for (ConfigFile.Setting setting : ConfigFile.read(file)) {
                if (setting.flag().equals(PEER) && peersOnTheCommandLine) {
                    continue;
                }
                String where = ConfigFile.where(file, setting.line());
                try {
                    options.set(setting.flag(), setting.value(), directory);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(where + ": " + e.getMessage(), e);
                }
                options.remember(setting.flag(), setting.value(), where);
            }
        }
        for (String[] setting : commandLine) {
            options.set(setting[0], setting[1], null);
            if (!setting[0].equals(PEER)) {
                options.asked.remove(setting[0]);
            }
            options.asked.remove(OTHER_WAY.get(setting[0]));
            options.remember(setting[0], setting[1], "command line");
        }
        return options;
    }

    /** Two ways of giving one password, of which the later replaces the earlier. */
    private static final Map<String, String> OTHER_WAY = Map.of(
            "--tls-key-password", "--tls-key-password-file",
            "--tls-key-password-file", "--tls-key-password",
            "--replica-password-stdin", "--replica-password-file",
            "--replica-password-file", "--replica-password-stdin");

    private void remember(String flag, String value, String where) {
        String shown = flag.equals("--tls-key-password") ? "(not shown)"
                : value == null ? "true" : value;
        asked.computeIfAbsent(flag, name -> new ArrayList<>())
                .add(flag.substring(2) + " = " + shown + "   (" + where + ")");
    }

    /** Every setting that was given, and who gave it. Never a password. */
    List<String> describe() {
        return asked.values().stream().flatMap(List::stream).toList();
    }

    /** @param directory what a relative path is relative to, or null for the working directory */
    private void set(String flag, String value, Path directory) {
        switch (flag) {
            case "--data" -> dataDirectory = path(flag, value, directory);
            case "--port" -> port = port(flag, value, "a port");
            case "--amqp-port" -> amqpPort = Launcher.parseAmqpPort(value);
            case "--metrics-port" -> metricsPort = Launcher.parseMetricsPort(value);
            case "--admin-port" -> adminPort = Launcher.parseAdminPort(value);
            case "--admin-read-only" -> adminAccess = AdminConfig.Access.READ_ONLY;
            case "--admin-transport" ->
                    adminTransport = oneOf(flag, value, AdminConfig.Transport.values());
            case "--bind" -> bindAddress = value;
            case "--sync" -> syncPolicy = oneOf(flag, value, SyncPolicy.values());
            case "--users" -> userFile = path(flag, value, directory);
            case "--policy" -> policyFile = path(flag, value, directory);
            case "--tls-cert" -> tlsCertificate = path(flag, value, directory);
            case "--tls-key" -> tlsKey = path(flag, value, directory);
            case "--tls-key-password" -> {
                tlsKeyPassword = value;
                tlsKeyPasswordFile = null;
            }
            case "--tls-key-password-file" -> {
                tlsKeyPasswordFile = path(flag, value, directory);
                tlsKeyPassword = null;
            }
            case "--tls-client-ca" -> tlsClientAuthorities = path(flag, value, directory);
            case "--tls-client-certificates" ->
                    clientCertificates = oneOf(flag, value, TlsConfig.ClientCertificates.values());
            case "--prune-period" -> prunePeriod = Launcher.parsePrunePeriod(value);
            case "--broker-threads" -> brokerThreads = atLeast(1, flag, value);
            case "--body-cache" -> bodyCacheBytes = Launcher.parseBodyCacheBytes(value);
            case "--max-queue-depth" -> maxQueueDepth = Launcher.parseLimit(flag, value);
            case "--max-connections" -> maxConnections = Launcher.parseLimit(flag, value);
            case "--max-login-failures" -> maxLoginFailures = Launcher.parseLimit(flag, value);
            case "--min-free-disk" -> minFreeDiskBytes = Launcher.parseMinFreeDisk(value);
            case "--role" -> role = value;
            case "--broker-id" -> brokerId = value;
            case "--leader" -> leaderAddress = value;
            case "--minimum-replicas" -> minimumReplicas = atLeast(0, flag, value);
            case "--replica-user" -> replicaUser = value;
            case "--replica-password-stdin" -> {
                replicaPasswordFromStdin = true;
                replicaPasswordFile = null;
            }
            case "--replica-password-file" -> {
                replicaPasswordFile = path(flag, value, directory);
                replicaPasswordFromStdin = false;
            }
            case "--leader-trust" -> leaderTrust = path(flag, value, directory);
            case PEER -> peers.add(Launcher.parsePeer(value));
            case "--election-timeout" -> electionTimeout = seconds(flag, value);
            case "--insecure-allow-plaintext-passwords" -> allowPasswordsOverPlaintext = true;
            default -> throw new UnknownOption(flag);
        }
    }

    /** The private key's password, from the flag or from the file that holds it, or null. */
    String tlsKeyPassword() throws IOException {
        return tlsKeyPasswordFile == null ? tlsKeyPassword
                : firstLine("--tls-key-password-file", tlsKeyPasswordFile);
    }

    /**
     * The password this broker gives its leader, or null.
     *
     * <p>Under {@code --check} standard input is left alone: nobody may be there to type, and a
     * check that waits for a password looks like one that has hung.
     */
    char[] replicaPassword() throws IOException {
        if (replicaPasswordFile != null) {
            return firstLine("--replica-password-file", replicaPasswordFile).toCharArray();
        }
        if (!replicaPasswordFromStdin) {
            return null;
        }
        return check ? new char[] {'?'} : Launcher.readPasswordFromStdin();
    }

    /** A password on the first line of a file, and nothing about what it is if it is not there. */
    private static String firstLine(String flag, Path file) throws IOException {
        if (ConfigFile.isNoFile(file)) {
            throw new IllegalArgumentException(flag + " does not name a file: " + file);
        }
        String text;
        try {
            text = Files.readString(file, StandardCharsets.UTF_8);
        } catch (java.nio.charset.CharacterCodingException e) {
            throw new IllegalArgumentException(flag + ": " + file + " is not UTF-8 text", e);
        }
        String line = text.startsWith("\uFEFF") ? text.substring(1) : text;
        line = line.split("\r\n|\r|\n", 2)[0];
        if (line.isBlank()) {
            throw new IllegalArgumentException(flag + ": the first line of " + file
                    + " is empty, and is where the password goes");
        }
        return line;
    }

    private static Path path(String flag, String value, Path directory) {
        try {
            return directory == null ? Path.of(value) : directory.resolve(value);
        } catch (InvalidPathException e) {
            throw new IllegalArgumentException(flag + " takes a path, and this is not one: "
                    + e.getMessage(), e);
        }
    }

    static int port(String flag, String value, String takes) {
        int port;
        try {
            port = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            port = -1;
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException(flag + " takes " + takes + ", not '" + value + "'");
        }
        return port;
    }

    private static int atLeast(int least, String flag, String value) {
        int number;
        try {
            number = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            number = least - 1;
        }
        if (number < least) {
            throw new IllegalArgumentException(flag + " takes a whole number, " + least
                    + " or more, not '" + value + "'");
        }
        return number;
    }

    private static Duration seconds(String flag, String value) {
        double seconds;
        try {
            seconds = Double.parseDouble(value);
        } catch (NumberFormatException e) {
            seconds = Double.NaN;
        }
        if (!(seconds > 0) || Double.isInfinite(seconds)) {
            throw new IllegalArgumentException(flag + " takes a number of seconds, more than 0, not '"
                    + value + "'");
        }
        return Duration.ofMillis(Math.round(seconds * 1000));
    }

    private static <E extends Enum<E>> E oneOf(String flag, String value, E[] choices) {
        for (E choice : choices) {
            if (choice.name().equals(value.toUpperCase(Locale.ROOT))) {
                return choice;
            }
        }
        throw new IllegalArgumentException(flag + " takes one of " + Arrays.toString(choices)
                + ", not '" + value + "'");
    }
}
