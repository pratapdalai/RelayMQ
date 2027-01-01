package com.relaymq.server;

import com.relaymq.core.queue.BodyCache;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The command line is configuration, and a flag that silently takes the wrong value misconfigures a
 * broker in production rather than failing in a build. These are the two flags that take a number
 * with a unit attached, which is where that goes wrong.
 */
class LauncherTest {

    @org.junit.jupiter.api.io.TempDir
    java.nio.file.Path tempDir;

    @Test
    @DisplayName("a broker whose log has failed stops, and says so with its exit status")
    void aBrokerThatCannotWriteStops() throws Exception {
        try (var manager = com.relaymq.core.QueueManager.open(tempDir,
                com.relaymq.core.wal.WriteAheadLog.Config.durable(), java.time.Clock.systemUTC())) {
            var exited = new java.util.concurrent.CompletableFuture<Integer>();
            Launcher.stopWhenTheLogFails(manager, status -> {
                // What the shutdown hook does, and it needs every lock the failed write held.
                try {
                    manager.close();
                    exited.complete(status);
                } catch (java.io.IOException e) {
                    exited.completeExceptionally(e);
                }
            });
            manager.defineQueue(com.relaymq.core.queue.QueueConfig.persistent("ORDERS"));
            manager.put("ORDERS", new byte[8]);
            assertFalse(exited.isDone(), "nothing has failed yet");

            com.relaymq.core.BrokenLog.under(manager);
            assertThrows(java.io.IOException.class, () -> manager.put("ORDERS", new byte[8]));
            assertEquals(Launcher.LOG_FAILED,
                    exited.get(20, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    @DisplayName("a second broker on a data directory says so in a sentence and exits with status 2")
    void aSecondBrokerIsRefused() throws Exception {
        try (var manager = com.relaymq.core.QueueManager.open(tempDir,
                com.relaymq.core.wal.WriteAheadLog.Config.durable(), java.time.Clock.systemUTC())) {
            // A process, because exiting is what is being asked about.
            Process second = new ProcessBuilder(
                    java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Xmx128m", "-Dstderr.encoding=UTF-8",
                    "-cp", System.getProperty("java.class.path"),
                    Launcher.class.getName(), "--data", tempDir.toString(),
                    "--port", Integer.toString(TestPorts.next()), "--amqp-port", "off")
                    .redirectErrorStream(true)
                    .redirectOutput(tempDir.resolve("said").toFile()).start();
            try {
                assertTrue(second.waitFor(60, java.util.concurrent.TimeUnit.SECONDS),
                        "it was not refused, and is running on the first one's log");
                assertEquals(java.util.List.of("relaymq: another broker is using the data directory "
                                + tempDir.toAbsolutePath().normalize()),
                        java.nio.file.Files.readAllLines(tempDir.resolve("said")));
                assertEquals(2, second.exitValue());
            } finally {
                second.destroyForcibly().waitFor();
            }
            assertEquals(java.util.Set.of(), manager.queueNames());
        }
    }

    @Test
    @DisplayName("the broker's own console cannot be given a line by whoever it is logging about")
    void theConsoleIsOneLineToAMessage() throws Exception {
        var root = java.util.logging.Logger.getLogger("");
        var console = new java.util.logging.ConsoleHandler();
        var plain = new java.util.logging.SimpleFormatter();
        console.setFormatter(plain);
        var before = new java.util.HashMap<java.util.logging.Handler, java.util.logging.Formatter>();
        for (var handler : root.getHandlers()) {
            before.put(handler, handler.getFormatter());
        }
        root.addHandler(console);
        try {
            Launcher.main(new String[] {"--help"});
            org.junit.jupiter.api.Assertions.assertInstanceOf(OneLineFormatter.class,
                    console.getFormatter());
        } finally {
            root.removeHandler(console);
            before.forEach(java.util.logging.Handler::setFormatter);
        }
    }

    @Test
    @DisplayName("a start the disk refused is worth another try, and one the data refused is not")
    void aRefusedStartHasAStatus() {
        assertEquals(Launcher.LOG_FAILED, Launcher.statusOf(
                new com.relaymq.core.wal.LogWriteFailedException(new java.io.IOException("no space"))));
        assertEquals(2, Launcher.statusOf(new com.relaymq.core.wal.CorruptLogException("damaged")));
        assertEquals(2, Launcher.statusOf(new IllegalArgumentException("--port takes a number")));
        assertEquals(2, Launcher.statusOf(new java.nio.file.NoSuchFileException("users")));
        assertEquals(1, Launcher.statusOf(new java.net.BindException("Address already in use")),
                "it may be free in a moment");
    }

    @Test
    @DisplayName("a file that is not there and one that may not be read are told apart")
    void aFileIsMoreThanItsName() {
        assertEquals("no such file: users",
                Launcher.sentence(new java.nio.file.NoSuchFileException("users")));
        assertEquals("the user the broker runs as is not allowed to use: users",
                Launcher.sentence(new java.nio.file.AccessDeniedException("users")));
        assertEquals("damaged", Launcher.sentence(new java.io.IOException("damaged")));
    }

    @Test
    @DisplayName("--body-cache is read as megabytes")
    void bodyCacheIsMegabytes() {
        assertEquals(64L * 1024 * 1024, Launcher.parseBodyCacheBytes("64"));
        assertEquals(512L * 1024 * 1024, Launcher.parseBodyCacheBytes("512"),
                "a cache larger than the default must not overflow an int on the way in");
        assertEquals(BodyCache.DEFAULT_MAX_BYTES, Launcher.parseBodyCacheBytes("64"),
                "the documented default and the flag must mean the same thing");
    }

    @Test
    @DisplayName("--body-cache 0 is a legal choice, not an error")
    void aZeroBodyCacheIsAllowed() {
        // Zero is the one setting that proves the cache is not load-bearing. Refusing it would
        // imply the broker needs it.
        assertEquals(0L, Launcher.parseBodyCacheBytes("0"));
    }

    @Test
    @DisplayName("--body-cache refuses what it cannot honour")
    void aNegativeBodyCacheIsRefused() {
        IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseBodyCacheBytes("-1"));
        assertTrue(negative.getMessage().contains("--body-cache"),
                "the message must name the flag the operator typed: " + negative.getMessage());

        IllegalArgumentException words = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseBodyCacheBytes("64MB"));
        assertTrue(words.getMessage().contains("64MB"),
                "the message must quote back what was typed: " + words.getMessage());
    }

    @Test
    @DisplayName("--prune-period takes minutes, and 'off' rather than a zero")
    void prunePeriodIsMinutes() {
        assertEquals(Duration.ofMinutes(60), Launcher.parsePrunePeriod("60"));
        assertEquals(Duration.ZERO, Launcher.parsePrunePeriod("off"));
        assertEquals(Duration.ZERO, Launcher.parsePrunePeriod("OFF"),
                "an operator should not have to guess the case");
        // Zero is refused on purpose where it is accepted for --body-cache: switching pruning off
        // unbounds the data directory, so it has to be spelled.
        assertThrows(IllegalArgumentException.class, () -> Launcher.parsePrunePeriod("0"));
        assertThrows(IllegalArgumentException.class, () -> Launcher.parsePrunePeriod("-5"));
        assertThrows(IllegalArgumentException.class, () -> Launcher.parsePrunePeriod("hourly"));
    }

    @Test
    @DisplayName("--metrics-port reads a port, 'on' or 'off'")
    void metricsPortIsReadThreeWays() {
        assertEquals(9123, Launcher.parseMetricsPort("9123"));
        assertEquals(0, Launcher.parseMetricsPort("0"), "zero asks for any free port");
        assertEquals(ServerConfig.DEFAULT_METRICS_PORT, Launcher.parseMetricsPort("on"),
                "'on' exists so an operator who wants metrics need not look the port up");
        assertEquals(ServerConfig.METRICS_DISABLED, Launcher.parseMetricsPort("off"));
        assertEquals(ServerConfig.METRICS_DISABLED, Launcher.parseMetricsPort("NONE"),
                "and the words are read whatever their case, as --amqp-port's are");
        assertThrows(IllegalArgumentException.class, () -> Launcher.parseMetricsPort("-1"),
                "a negative port is a typo, not a way of turning it off");
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseMetricsPort("yes")).getMessage().contains("--metrics-port"),
                "the refusal names the flag");
    }

    @Test
    @DisplayName("metrics are off unless asked for, and a bad port is refused outright")
    void metricsAreOffByDefault() {
        assertFalse(ServerConfig.localhost().isMetricsEnabled(),
                "the endpoint is unauthenticated, so a broker does not open it unasked");
        assertTrue(ServerConfig.localhost().withMetricsPort(0).isMetricsEnabled());
        assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.localhost().withMetricsPort(70_000));
        assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.localhost().withMetricsPort(-2),
                "only the named sentinel means off; any other negative is a mistake");
    }

    @Test
    @DisplayName("--admin-port reads a port, 'on' or 'off'")
    void adminPortIsReadThreeWays() {
        assertEquals(9123, Launcher.parseAdminPort("9123"));
        assertEquals(0, Launcher.parseAdminPort("0"), "zero asks for any free port");
        assertEquals(AdminConfig.DEFAULT_PORT, Launcher.parseAdminPort("on"));
        assertEquals(AdminConfig.DISABLED, Launcher.parseAdminPort("off"));
        assertEquals(AdminConfig.DISABLED, Launcher.parseAdminPort("NONE"));
        assertThrows(IllegalArgumentException.class, () -> Launcher.parseAdminPort("-1"),
                "a negative port is a typo, not a way of turning it off");
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseAdminPort("yes")).getMessage().contains("--admin-port"),
                "the refusal names the flag");
    }

    @Test
    @DisplayName("the admin transport defaults to whichever cannot be wrong")
    void theAdminTransportFollowsTheBrokersTls() throws Exception {
        SecurityConfig withoutTls = SecurityConfig.insecureDevelopment();
        SecurityConfig withTls = SecurityConfig.insecureDevelopment().withTls(tlsConfig());

        // No certificate: plaintext, because defaulting to TLS would refuse to start a development
        // broker that has none.
        assertEquals(AdminConfig.Transport.PLAINTEXT,
                Launcher.buildAdmin(9900, AdminConfig.Access.READ_WRITE, null, withoutTls)
                        .transport());
        // A certificate: TLS, because defaulting to plaintext on a broker that went to the trouble
        // of configuring TLS would hand the console's passwords to the network -- and Basic sends
        // one on every request.
        assertEquals(AdminConfig.Transport.TLS,
                Launcher.buildAdmin(9900, AdminConfig.Access.READ_WRITE, null, withTls)
                        .transport());
        // Neither default can be the one that quietly trusts a proxy nobody mentioned.
        assertEquals(AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY,
                Launcher.buildAdmin(9900, AdminConfig.Access.READ_WRITE,
                        AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY, withTls).transport());
    }

    @Test
    @DisplayName("the admin API is off unless a port was asked for")
    void theAdminApiIsOffByDefault() {
        assertFalse(ServerConfig.localhost().isAdminEnabled(),
                "it accepts commands, so a broker does not open it unasked");
        assertFalse(Launcher.buildAdmin(AdminConfig.DISABLED, AdminConfig.Access.READ_WRITE,
                null, SecurityConfig.insecureDevelopment()).isEnabled());
        // An explicit transport does not switch it on; only a port does.
        assertFalse(Launcher.buildAdmin(AdminConfig.DISABLED, AdminConfig.Access.READ_WRITE,
                AdminConfig.Transport.TLS, SecurityConfig.insecureDevelopment()).isEnabled());
    }

    @Test
    @DisplayName("--max-queue-depth and --max-connections take a count, or 'off'")
    void aLimitIsACountOrOff() {
        assertEquals(100_000, Launcher.parseLimit("--max-queue-depth", "100000"));
        assertEquals(1, Launcher.parseLimit("--max-connections", "1"),
                "one is a legal limit, if an unusual one");
        assertEquals(0, Launcher.parseLimit("--max-connections", "off"));
        assertEquals(0, Launcher.parseLimit("--max-queue-depth", "OFF"));
        assertEquals(ConnectionLimit.UNLIMITED, Launcher.parseLimit("--max-connections", "off"),
                "'off' must be the value the broker reads as no limit");
        assertEquals(com.relaymq.core.QueueManager.UNLIMITED_QUEUE_DEPTH,
                Launcher.parseLimit("--max-queue-depth", "off"));
    }

    @Test
    @DisplayName("a limit of zero is refused rather than read as 'none allowed' or 'no limit'")
    void aZeroLimitIsRefused() {
        // Zero is what somebody types to mean either, and the two are opposites. A broker that
        // accepted no connections because of it would look exactly like a broker that was down.
        IllegalArgumentException zero = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseLimit("--max-connections", "0"));
        assertTrue(zero.getMessage().contains("--max-connections"), zero.getMessage());
        assertTrue(zero.getMessage().contains("'off'"),
                "the message must say how to ask for no limit: " + zero.getMessage());

        assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseLimit("--max-queue-depth", "-5"));
        IllegalArgumentException words = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseLimit("--max-queue-depth", "10k"));
        assertTrue(words.getMessage().contains("--max-queue-depth")
                        && words.getMessage().contains("10k"),
                "the message must name the flag and quote what was typed: " + words.getMessage());
    }

    @Test
    @DisplayName("--min-free-disk is megabytes, 'off' removes the floor, and the default keeps one")
    void minFreeDiskIsMegabytes() {
        assertEquals(2_048L * 1024 * 1024, Launcher.parseMinFreeDisk("2048"));
        assertEquals(5_000_000L * 1024 * 1024, Launcher.parseMinFreeDisk("5000000"),
                "a floor of terabytes must not overflow an int on the way in");
        assertEquals(0L, Launcher.parseMinFreeDisk("off"));
        // On unless switched off. Every other limit protects one broker from one client; this one
        // protects the data directory from the broker, and a log that cannot be appended to cannot
        // record the acknowledgement that would have let it be pruned.
        assertEquals(512L * 1024 * 1024, Launcher.DEFAULT_MIN_FREE_DISK_BYTES);

        assertThrows(IllegalArgumentException.class, () -> Launcher.parseMinFreeDisk("0"));
        assertThrows(IllegalArgumentException.class, () -> Launcher.parseMinFreeDisk("-1"));
        IllegalArgumentException words = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseMinFreeDisk("2GB"));
        assertTrue(words.getMessage().contains("2GB") && words.getMessage().contains("megabytes"),
                words.getMessage());
        assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseMinFreeDisk(String.valueOf(Long.MAX_VALUE)),
                "a figure that overflows when multiplied must be refused, not wrapped to a negative");
    }

    @Test
    @DisplayName("the start-up line says what each limit is, and says so when there is none")
    void theLimitsAreDescribedAtStartUp() {
        String all = Launcher.describeLimits(50_000, 200, 512L * 1024 * 1024, 5);
        assertTrue(all.contains("50000 message(s) a queue"), all);
        assertTrue(all.contains("200 client connection(s)"), all);
        assertTrue(all.contains("512 MiB of disk kept free"), all);
        assertTrue(all.contains("5 failed login(s) before a wait"), all);

        // An absent limit is stated rather than left out. Somebody reading a log to find out why a
        // disk filled should not have to infer a setting from a missing phrase.
        String none = Launcher.describeLimits(0, 0, 0, 0);
        assertTrue(none.contains("no queue depth limit"), none);
        assertTrue(none.contains("no connection limit"), none);
        assertTrue(none.contains("no free disk floor"), none);
        assertTrue(none.contains("no limit on failed logins"), none);
    }

    @Test
    @DisplayName("a broker accepts any number of connections unless told otherwise")
    void connectionsAreUnlimitedByDefault() {
        assertEquals(ConnectionLimit.UNLIMITED, ServerConfig.localhost().maxConnections());
        assertEquals(ConnectionLimit.UNLIMITED, ServerConfig.ephemeral().maxConnections());

        ServerConfig limited = ServerConfig.ephemeral().withMaxConnections(40);
        assertEquals(40, limited.maxConnections());
        // The other with-ers rebuild the record, and one that forgot this component would silently
        // switch the limit off for whoever configured it first.
        assertEquals(40, limited.withMetricsPort(0).withSecurity(
                SecurityConfig.insecureDevelopment()).maxConnections());
        assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.ephemeral().withMaxConnections(-1));
    }

    /**
     * A TLS configuration whose files exist and are never read.
     *
     * <p>{@link com.relaymq.server.security.TlsConfig} checks readability when a
     * {@link SecurityConfig} is built, and nothing here performs a handshake: what these tests need
     * is a broker that <em>has</em> a certificate, not one that can serve with it.
     */
    private com.relaymq.server.security.TlsConfig tlsConfig() throws java.io.IOException {
        java.nio.file.Path chain = java.nio.file.Files.createFile(tempDir.resolve("chain.pem"));
        java.nio.file.Path key = java.nio.file.Files.createFile(tempDir.resolve("key.pem"));
        return com.relaymq.server.security.TlsConfig.of(chain, key);
    }
}
