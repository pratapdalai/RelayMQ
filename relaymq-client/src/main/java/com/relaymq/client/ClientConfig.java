package com.relaymq.client;

import com.relaymq.protocol.Credentials;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Where the broker is and how patient to be with it.
 *
 * <h2>One address, or the brokers of a cluster</h2>
 *
 * <p>With one address the client talks to the broker that is there, whatever it is: a follower too,
 * which is what an administrator asking a particular broker about itself wants. With more than one,
 * from {@link #withFailover(String, int)}, it looks for the broker among them that leads, and looks
 * again when the one it is using goes away, stops leading or stops answering.
 *
 * @param host            broker host; with more than one address, that of the first
 * @param port            broker port; likewise
 * @param clientId        a name for this client, which the broker logs; useful when a queue has
 *                        several consumers and one of them is misbehaving
 * @param connectTimeout  how long to wait for the TCP connection and handshake; with more than one
 *                        address, how long to go on looking for the one that leads
 * @param requestTimeout  how long to wait for one command to be answered; with more than one
 *                        address, also how long a broker may say nothing: after a quarter of this it
 *                        is sent a ping, and after three quarters it is left for another
 * @param reconnectPolicy what to do when the connection drops
 * @param ioThreads       Netty I/O threads; one is plenty for a single connection
 * @param failover        the other brokers of the cluster, in the order to try them after the first;
 *                        empty for a client that stays with the one it was given
 */
public record ClientConfig(
        String host,
        int port,
        String clientId,
        Duration connectTimeout,
        Duration requestTimeout,
        ReconnectPolicy reconnectPolicy,
        int ioThreads,
        Credentials credentials,
        ClientTlsConfig tls,
        List<Address> failover) {

    /** Where one broker listens. */
    public record Address(String host, int port) {

        public Address {
            Objects.requireNonNull(host, "host");
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("port must be 1..65535, got " + port);
            }
        }

        @Override
        public String toString() {
            return host + ":" + port;
        }
    }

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
        Objects.requireNonNull(credentials, "credentials");
        failover = List.copyOf(failover);
        List<Address> all = new ArrayList<>();
        all.add(new Address(host, port));
        for (Address address : failover) {
            if (all.contains(address)) {
                // Most likely a slip for another broker, which would then be missing from the list
                // on the day it was wanted. Tried twice it would also hear a wrong password twice.
                throw new IllegalArgumentException(address + " is in the list of brokers already");
            }
            all.add(address);
        }
    }

    /** A client of one broker. */
    public ClientConfig(String host, int port, String clientId, Duration connectTimeout,
                        Duration requestTimeout, ReconnectPolicy reconnectPolicy, int ioThreads,
                        Credentials credentials, ClientTlsConfig tls) {
        this(host, port, clientId, connectTimeout, requestTimeout, reconnectPolicy, ioThreads,
                credentials, tls, List.of());
    }

    /** A client with the usual timeouts and reconnection behaviour. */
    public static ClientConfig of(String host, int port, String clientId) {
        return new ClientConfig(host, port, clientId,
                Duration.ofSeconds(10), Duration.ofSeconds(30),
                ReconnectPolicy.defaultPolicy(), 1, Credentials.anonymous(), null);
    }

    /**
     * Adds another broker of the same cluster, tried after the ones already here.
     *
     * <p>Call it once for each. The client then uses whichever of them leads: it asks each as it
     * connects, and asks them all again when the connection drops, when a command is answered
     * {@link com.relaymq.protocol.ErrorCode#NOT_LEADER}, or when the broker has said nothing for most
     * of the request timeout, not even to a ping. A command is never sent a second time on
     * the caller's behalf, and what belonged to the old connection is lost as it is by any other
     * reconnection; see {@link SessionLostException}.
     *
     * <p>Every address has to be a broker of one cluster. Brokers that do not replicate to each other
     * all lead, and a client given two of those would put some of its messages on each.
     */
    public ClientConfig withFailover(String host, int port) {
        List<Address> more = new ArrayList<>(failover);
        more.add(new Address(host, port));
        return new ClientConfig(this.host, this.port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads, credentials, tls, more);
    }

    /** Every broker this client may use, in the order it tries them. */
    public List<Address> addresses() {
        List<Address> all = new ArrayList<>();
        all.add(new Address(host, port));
        all.addAll(failover);
        return List.copyOf(all);
    }

    /**
     * Authenticates with a user name and password.
     *
     * <p>The password is copied, and the copy lives as long as this configuration does, because a
     * reconnection has to send it again. A client that reconnects cannot hold credentials only for
     * the length of one handshake.
     */
    public ClientConfig withCredentials(String username, char[] password) {
        return withCredentials(Credentials.password(username, password));
    }

    public ClientConfig withCredentials(Credentials credentials) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads, credentials, tls, failover);
    }

    /** Encrypts the connection. Without this the connection is plaintext. */
    public ClientConfig withTls(ClientTlsConfig tls) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads, credentials, tls, failover);
    }

    public boolean isEncrypted() {
        return tls != null;
    }

    public ClientConfig withRequestTimeout(Duration requestTimeout) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads, credentials, tls, failover);
    }

    public ClientConfig withReconnectPolicy(ReconnectPolicy reconnectPolicy) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads, credentials, tls, failover);
    }

    public ClientConfig withConnectTimeout(Duration connectTimeout) {
        return new ClientConfig(host, port, clientId, connectTimeout, requestTimeout,
                reconnectPolicy, ioThreads, credentials, tls, failover);
    }

    @Override
    public String toString() {
        // The credentials' own toString redacts the password; naming the mechanism is useful and
        // safe, and seeing whether TLS is on is exactly what someone reading this wants to know.
        return "ClientConfig[" + addresses().stream().map(Address::toString)
                .collect(Collectors.joining(", ")) + " as " + clientId
                + ", auth=" + credentials
                + ", tls=" + (tls == null ? "none" : tls) + "]";
    }
}
