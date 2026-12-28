package com.relaymq.server;

import com.relaymq.server.admin.AdminAuthentication;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.security.SecurityConfig;

import java.time.Duration;

/**
 * How the listener is set up.
 *
 * <h2>Why the default binds to loopback</h2>
 *
 * <p>The default {@link SecurityConfig} authenticates nobody and permits everything, which is right
 * for a development broker and only because it is also loopback-only: unauthenticated and reachable
 * is the combination that matters, and either one alone is defensible. The constructor therefore
 * refuses a bind address beyond loopback unless the security configuration actually enforces
 * something, so the two cannot drift apart by someone forgetting to set the second.
 *
 * @param bindAddress        interface to listen on
 * @param port               TCP port; 0 asks the operating system for a free one, which tests use
 * @param amqpPort           TCP port for the AMQP 1.0 listener; {@link #AMQP_DISABLED} turns it off,
 *                           0 asks the operating system for a free one. A port of its own rather
 *                           than a negotiation on the first one: the two protocols begin with
 *                           different bytes and sniffing which is which would mean reading a
 *                           client's first frame before deciding who it is
 * @param acceptorThreads    threads accepting connections
 * @param ioThreads          threads doing socket I/O; 0 lets Netty choose from the core count
 * @param brokerThreads      threads running queue manager work, which blocks on fsync; see
 *                           {@link #defaultBrokerThreads()} for why this is not sized by core count
 * @param housekeepingPeriod how often lapsed leases are reclaimed and expired messages dropped
 * @param prunePeriod        how often the log is pruned of records recovery no longer reads;
 *                           {@link Duration#ZERO} turns automatic pruning off, leaving it to an
 *                           administrator. Far longer than the housekeeping period, because a prune
 *                           writes and deletes files rather than touching memory
 * @param maxFrameBytes      largest frame accepted from a client
 * @param maxGetWait         longest a consumer's Get may be held open; a client asking for more
 *                           is capped at this, so no client can park a request indefinitely
 * @param security           who may connect and what they may do; see {@link SecurityConfig}
 * @param replication        whether this broker leads, follows, or stands alone; see
 *                           {@link ReplicationConfig}
 * @param metricsPort        where to serve Prometheus metrics, unauthenticated; see
 *                           {@link #metricsPort()}
 * @param admin              whether to serve the administration API, and how much of it; see
 *                           {@link AdminConfig}
 * @param maxConnections     the most clients that may be connected at once across the native and
 *                           AMQP listeners, or {@link ConnectionLimit#UNLIMITED}; see
 *                           {@link ConnectionLimit}
 */
public record ServerConfig(
        String bindAddress,
        int port,
        int amqpPort,
        int acceptorThreads,
        int ioThreads,
        int brokerThreads,
        Duration housekeepingPeriod,
        Duration prunePeriod,
        int maxFrameBytes,
        Duration maxGetWait,
        SecurityConfig security,
        ReplicationConfig replication,
        int metricsPort,
        AdminConfig admin,
        int maxConnections) {

    public static final String LOOPBACK = "127.0.0.1";
    public static final String ALL_INTERFACES = "0.0.0.0";
    public static final int DEFAULT_PORT = 7999;

    /** The port IANA assigns to AMQP. Clients default to it, so this broker listens on it. */
    public static final int DEFAULT_AMQP_PORT = 5672;

    /** No AMQP listener at all. */
    public static final int AMQP_DISABLED = -1;

    /**
     * No metrics listener at all, which is the default.
     *
     * <p>Off unless asked for, because the endpoint is unauthenticated by design -- see
     * {@link #metricsPort()} -- and a broker should not open a port nobody asked it to.
     */
    public static final int METRICS_DISABLED = -1;

    /** The port the Prometheus ecosystem has settled on for a broker-ish exporter. */
    public static final int DEFAULT_METRICS_PORT = 9099;

    /**
     * How often an unattended broker prunes its log.
     *
     * <p>Hourly. Often enough that a busy broker's disk use stays bounded without anyone watching,
     * rare enough that the writing and deleting it does is lost in the noise.
     */
    public static final Duration DEFAULT_PRUNE_PERIOD = Duration.ofHours(1);

    /**
     * How many broker threads to run when nobody says.
     *
     * <h2>Why this is not the core count</h2>
     *
     * <p>A broker thread spends almost all of its time blocked on an {@code fsync}, not computing,
     * so sizing it by cores sizes it for the wrong resource. It is also the limit on how many writes
     * can be collected into one force: a channel is pinned to a broker thread for its life and a put
     * blocks that thread until its record is durable, so the number of producers that can be inside
     * a write at the same instant <em>is</em> this number, whatever the client count.
     *
     * <p>Measured on this machine with 32 clients putting 256-byte messages over a socket: 3,500 a
     * second with 8 of these threads, 6,500 with 16, 12,300 with 32, 13,700 with 64 -- against a
     * ceiling of about 15,000 for the queue manager alone. Four, which this was, gave about 1,500.
     *
     * <p>So: generous, with a floor for small machines and a cap so that a large one does not spend
     * a gigabyte of stack reservation on it. The real fix is for a put not to hold its thread across
     * the force at all, the way a parked {@code Get} and the write-concern wait already do not; until
     * then this number is the concurrency.
     */
    public static int defaultBrokerThreads() {
        int cores = Runtime.getRuntime().availableProcessors();
        return Math.min(64, Math.max(16, cores * 4));
    }

    public ServerConfig {
        java.util.Objects.requireNonNull(admin, "admin");
        if (maxConnections < 0) {
            throw new IllegalArgumentException("the connection limit must not be negative, got "
                    + maxConnections + "; " + ConnectionLimit.UNLIMITED + " means no limit");
        }
        if (admin.isEnabled() && admin.transport() == AdminConfig.Transport.TLS
                && (security == null || security.tls() == null)) {
            // Refused at startup, in the spirit of the check SecurityConfig makes: a broker that
            // bound an admin port it could not encrypt would either serve plaintext on a port whose
            // users believe it is encrypted, or fail every request while looking healthy to its
            // monitoring. Both are worse than not starting.
            throw new IllegalArgumentException(
                    "the admin API is configured for TLS but this broker has no TLS configuration. "
                            + "Configure TLS, or set the admin transport to "
                            + AdminConfig.Transport.PLAINTEXT + " or "
                            + AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY);
        }
        if (admin.isEnabled() && admin.port() != 0 && admin.port() == metricsPort) {
            // Caught here rather than at bind time, where it surfaces as "address already in use"
            // from whichever of the two happened to be second.
            throw new IllegalArgumentException("the admin API and the metrics endpoint cannot share "
                    + "port " + metricsPort);
        }
        if (metricsPort != METRICS_DISABLED && (metricsPort < 0 || metricsPort > 65535)) {
            throw new IllegalArgumentException(
                    "metricsPort must be 0..65535 or METRICS_DISABLED, got " + metricsPort);
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be 0..65535, got " + port);
        }
        if (amqpPort < AMQP_DISABLED || amqpPort > 65535) {
            throw new IllegalArgumentException("amqpPort must be " + AMQP_DISABLED
                    + " (off) or 0..65535, got " + amqpPort);
        }
        if (amqpPort > 0 && amqpPort == port) {
            // Both listeners on one port would bind twice and the second would fail at startup; and
            // if it somehow did not, the two protocols would be reading each other's bytes.
            throw new IllegalArgumentException(
                    "the RelayMQ and AMQP listeners cannot share port " + port);
        }
        if (acceptorThreads < 1) {
            throw new IllegalArgumentException("need at least one acceptor thread");
        }
        if (brokerThreads < 1) {
            throw new IllegalArgumentException("need at least one broker thread");
        }
        if (housekeepingPeriod.isNegative() || housekeepingPeriod.isZero()) {
            throw new IllegalArgumentException(
                    "housekeeping period must be positive, got " + housekeepingPeriod);
        }
        if (prunePeriod.isNegative()) {
            throw new IllegalArgumentException(
                    "prune period must not be negative, got " + prunePeriod + "; use ZERO to "
                            + "disable automatic pruning");
        }
        if (maxFrameBytes < 1024) {
            throw new IllegalArgumentException("maxFrameBytes is implausibly small: " + maxFrameBytes);
        }
        if (maxGetWait.isNegative() || maxGetWait.isZero()) {
            throw new IllegalArgumentException("maxGetWait must be positive, got " + maxGetWait);
        }
        java.util.Objects.requireNonNull(security, "security");
        java.util.Objects.requireNonNull(replication, "replication");

        if (replication.isReplicating() && !security.isEnforcing()) {
            // A replica fetches the log, which holds every message on the broker. Letting anyone who
            // can reach the port do that is worse than letting them read a queue, and the same
            // argument as the bind-address check below applies with more force.
            throw new IllegalArgumentException(
                    "refusing to replicate with no authentication and an unrestricted policy: "
                            + "anyone who could reach this broker would be able to fetch its entire "
                            + "log, which holds every message it has carried. Configure a "
                            + "SecurityConfig with an authenticator and a policy.");
        }

        if (!LOOPBACK.equals(bindAddress) && !"localhost".equals(bindAddress)
                && !security.isEnforcing()) {
            // Refused rather than warned. A warning in a log is not a decision anybody made, and
            // the thing being exposed here is every queue on the broker to everyone who can route
            // to the port. Binding wide is fine; binding wide with nothing checking is not.
            throw new IllegalArgumentException(
                    "refusing to bind to " + bindAddress + " with no authentication and an "
                            + "unrestricted policy: anyone who could reach this port would be able "
                            + "to read and write every queue. Configure a SecurityConfig with an "
                            + "authenticator and a policy, or bind to " + LOOPBACK + ".");
        }
    }

    /**
     * Loopback on the default port, with no authentication.
     *
     * <p>Loopback and unauthenticated go together: the one makes the other defensible. Moving this
     * off loopback without configuring security is refused by the constructor.
     */
    public static ServerConfig localhost() {
        return new ServerConfig(LOOPBACK, DEFAULT_PORT, DEFAULT_AMQP_PORT, 1, 0, defaultBrokerThreads(),
                Duration.ofSeconds(5), DEFAULT_PRUNE_PERIOD,
                com.relaymq.protocol.Protocol.MAX_FRAME_BYTES,
                Duration.ofSeconds(30), SecurityConfig.insecureDevelopment(),
                ReplicationConfig.standalone(), METRICS_DISABLED, AdminConfig.disabled(),
                ConnectionLimit.UNLIMITED);
    }

    /** Loopback on an operating-system-chosen port, for tests. */
    public static ServerConfig ephemeral() {
        // Automatic pruning off: a test that wants a prune calls for one, and a background prune
        // firing mid-test would make its log assertions depend on timing.
        return new ServerConfig(LOOPBACK, 0, 0, 1, 2, 2,
                Duration.ofSeconds(1), Duration.ZERO,
                com.relaymq.protocol.Protocol.MAX_FRAME_BYTES,
                Duration.ofSeconds(30), SecurityConfig.insecureDevelopment(),
                ReplicationConfig.standalone(), METRICS_DISABLED, AdminConfig.disabled(),
                ConnectionLimit.UNLIMITED);
    }

    public ServerConfig withPort(int port) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    /**
     * Changes the AMQP port, or turns the listener off with {@link #AMQP_DISABLED}.
     *
     * <p>Zero asks the operating system for a free one, which is what a test wants and what makes
     * two brokers in one JVM possible.
     */
    public ServerConfig withAmqpPort(int amqpPort) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads,
                brokerThreads, housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait,
                security, replication, metricsPort, admin, maxConnections);
    }

    /** Whether an AMQP 1.0 listener is configured at all. */
    public boolean isAmqpEnabled() {
        return amqpPort != AMQP_DISABLED;
    }

    public ServerConfig withSecurity(SecurityConfig security) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    public ServerConfig withBindAddress(String bindAddress) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    /**
     * Binds to every interface. Named so that it reads as a decision at the call site.
     *
     * <p>Refused unless {@link #security()} actually enforces something; see the constructor.
     */
    public ServerConfig exposedOnAllInterfaces() {
        return new ServerConfig(ALL_INTERFACES, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    public ServerConfig withPrunePeriod(Duration prunePeriod) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    /**
     * Changes how many threads run queue manager work.
     *
     * <p>One is a legitimate setting and a useful test: with a single broker thread every connection
     * shares it, so anything that waits by blocking rather than by registering shows up immediately
     * as a broker that answers nobody.
     */
    public ServerConfig withBrokerThreads(int brokerThreads) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    /**
     * Where to serve Prometheus metrics, or {@link #METRICS_DISABLED}.
     *
     * <p>Zero asks the operating system for a free port, which is what a test wants.
     *
     * <h2>Why this endpoint has no authentication</h2>
     *
     * <p>Because every scraper expects none, and an exporter that demanded credentials would simply
     * not be scraped. That is the convention this follows rather than a judgement that the data is
     * harmless: it is not. Queue names, depths, and the identity and lag of every replica are all
     * visible to anyone who can reach the port, which is enough to map the deployment and to see
     * when it is struggling. So the listener is off until asked for, it binds the same address the
     * broker does -- loopback unless that was deliberately changed -- and the README says plainly
     * that putting it on a public interface is the operator's decision, not a default.
     *
     * <p>It also serves no command, reads no body and writes nothing: the worst a request can do is
     * read numbers.
     */
    public ServerConfig withMetricsPort(int metricsPort) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication,
                metricsPort, admin, maxConnections);
    }

    /** Whether a metrics listener is configured at all. */
    public boolean isMetricsEnabled() {
        return metricsPort != METRICS_DISABLED;
    }

    /**
     * Whether and how to serve the administration API.
     *
     * <p>Off by default. Unlike the metrics endpoint this one is authenticated and accepts
     * commands, so what it exposes is governed by the same user file and the same policy as the
     * wire protocol -- see {@link AdminAuthentication}. What the configuration adds on top is a
     * deployment-wide read/write split, so an endpoint can be opened wide enough to watch a broker
     * without being wide enough to change it.
     */
    public ServerConfig withAdmin(AdminConfig admin) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication,
                metricsPort, admin, maxConnections);
    }

    /** Whether an administration endpoint is configured at all. */
    public boolean isAdminEnabled() {
        return admin.isEnabled();
    }

    public ServerConfig withReplication(ReplicationConfig replication) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication, metricsPort, admin, maxConnections);
    }

    /**
     * Limits how many clients may be connected at once, or lifts the limit with
     * {@link ConnectionLimit#UNLIMITED}.
     *
     * <p>No limit unless one is asked for. Any number chosen here would be a guess about somebody
     * else's deployment, and a guess that is too low is an outage on the day traffic grows.
     */
    public ServerConfig withMaxConnections(int maxConnections) {
        return new ServerConfig(bindAddress, port, amqpPort, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, prunePeriod, maxFrameBytes, maxGetWait, security, replication,
                metricsPort, admin, maxConnections);
    }

    public boolean isExposedBeyondLoopback() {
        return !LOOPBACK.equals(bindAddress) && !"localhost".equals(bindAddress);
    }
}
