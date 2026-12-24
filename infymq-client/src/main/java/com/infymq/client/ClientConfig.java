package com.infymq.client;

import java.time.Duration;
import java.util.Objects;

/**
 * Where the broker is and how patient to be with it.
 *
 * @param host            broker host
 * @param port            broker port
 * @param clientId        a name for this client, which the broker logs; useful when a queue has
 *                        several consumers and one of them is misbehaving
 * @param connectTimeout  how long to wait for the TCP connection and handshake
 * @param requestTimeout  how long to wait for one command to be answered
 * @param reconnectPolicy what to do when the connection drops
 * @param ioThreads       Netty I/O threads; one is plenty for a single connection
 */
public record ClientConfig(
        String host,
        int port,
        String clientId,
        Duration connectTimeout,
        Duration requestTimeout,
        ReconnectPolicy reconnectPolicy,
        int ioThreads) {

    public ClientConfig {
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(clientId, "clientId");
        Objects.requireNonNull(reconnectPolicy, "reconnectPolicy");
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be 1..65535, got " + port);
        }
        if (connectTimeout.isNegative() || connectTimeout.isZero()) {
            throw new IllegalArgumentException("connectTimeout must be positive");
        }
        if (requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new IllegalArgumentException("requestTimeout must be positive");
        }
        if (ioThreads < 1) {
            throw new IllegalArgumentException("need at least one I/O thread");
        }
    }

    /** A client with the usual timeouts and reconnection behaviour. */
    public static ClientConfig of(String host, int port, String clientId) {
        return new ClientConfig(host, port, clientId,
                Duration.ofSeconds(10), Duration.ofSeconds(30),
                ReconnectPolicy.defaultPolicy(), 1);
    }

    public ClientConfig withRequestTimeout(Duration requestTimeout) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads);
    }

    public ClientConfig withReconnectPolicy(ReconnectPolicy reconnectPolicy) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads);
    }

    public ClientConfig withConnectTimeout(Duration connectTimeout) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads);
    }

    @Override
    public String toString() {
        return "ClientConfig[" + host + ":" + port + " as " + clientId + "]";
    }
}
