package com.infymq.server;

import java.time.Duration;

/**
 * How the listener is set up.
 *
 * <h2>Why the default binds to loopback</h2>
 *
 * <p>There is no authentication yet — that is a later milestone — so a listener reachable from the
 * network would accept commands from anyone who could route to it. The default is therefore
 * {@code 127.0.0.1}, and exposing the broker is something an operator has to ask for explicitly
 * rather than something they get by forgetting to configure it.
 *
 * @param bindAddress        interface to listen on
 * @param port               TCP port; 0 asks the operating system for a free one, which tests use
 * @param acceptorThreads    threads accepting connections
 * @param ioThreads          threads doing socket I/O; 0 lets Netty choose from the core count
 * @param brokerThreads      threads running queue manager work, which blocks on fsync
 * @param housekeepingPeriod how often lapsed leases are reclaimed and expired messages dropped
 * @param maxFrameBytes      largest frame accepted from a client
 * @param maxGetWait         longest a consumer's Get may be held open; a client asking for more
 *                           is capped at this, so no client can park a request indefinitely
 */
public record ServerConfig(
        String bindAddress,
        int port,
        int acceptorThreads,
        int ioThreads,
        int brokerThreads,
        Duration housekeepingPeriod,
        int maxFrameBytes,
        Duration maxGetWait) {

    public static final String LOOPBACK = "127.0.0.1";
    public static final String ALL_INTERFACES = "0.0.0.0";
    public static final int DEFAULT_PORT = 7999;

    public ServerConfig {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be 0..65535, got " + port);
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
        if (maxFrameBytes < 1024) {
            throw new IllegalArgumentException("maxFrameBytes is implausibly small: " + maxFrameBytes);
        }
        if (maxGetWait.isNegative() || maxGetWait.isZero()) {
            throw new IllegalArgumentException("maxGetWait must be positive, got " + maxGetWait);
        }
    }

    /** Loopback on the default port. */
    public static ServerConfig localhost() {
        return new ServerConfig(LOOPBACK, DEFAULT_PORT, 1, 0, 4,
                Duration.ofSeconds(5), com.infymq.protocol.Protocol.MAX_FRAME_BYTES,
                Duration.ofSeconds(30));
    }

    /** Loopback on an operating-system-chosen port, for tests. */
    public static ServerConfig ephemeral() {
        return new ServerConfig(LOOPBACK, 0, 1, 2, 2,
                Duration.ofSeconds(1), com.infymq.protocol.Protocol.MAX_FRAME_BYTES,
                Duration.ofSeconds(30));
    }

    public ServerConfig withPort(int port) {
        return new ServerConfig(bindAddress, port, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, maxFrameBytes, maxGetWait);
    }

    /**
     * Binds to every interface. Named so that it reads as a decision at the call site, because
     * until authentication exists this exposes an unauthenticated broker to the network.
     */
    public ServerConfig exposedOnAllInterfaces() {
        return new ServerConfig(ALL_INTERFACES, port, acceptorThreads, ioThreads, brokerThreads,
                housekeepingPeriod, maxFrameBytes, maxGetWait);
    }

    public boolean isExposedBeyondLoopback() {
        return !LOOPBACK.equals(bindAddress) && !"localhost".equals(bindAddress);
    }
}
