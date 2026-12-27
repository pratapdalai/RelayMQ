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
        assertThrows(NumberFormatException.class, () -> Launcher.parseMetricsPort("yes"));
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
        assertThrows(NumberFormatException.class, () -> Launcher.parseAdminPort("yes"));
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
