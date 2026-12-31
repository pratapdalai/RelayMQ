package com.relaymq.jms;

import com.relaymq.client.ClientConfig;
import com.relaymq.client.ClientTlsConfig;
import com.relaymq.protocol.Credentials;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.QueueConnection;
import jakarta.jms.QueueConnectionFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * The entry point: makes JMS connections to an RelayMQ broker.
 *
 * <pre>{@code
 * ConnectionFactory factory = new RelayMqConnectionFactory("localhost", 7999);
 * try (Connection connection = factory.createConnection()) {
 *     Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
 *     Queue orders = session.createQueue("orders");
 *     session.createProducer(orders).send(session.createTextMessage("hello"));
 *     connection.start();
 *     TextMessage reply = (TextMessage) session.createConsumer(orders).receive(5_000);
 * }
 * }</pre>
 *
 * <p>A factory holds no connection of its own and may be shared between threads.
 */
public final class RelayMqConnectionFactory implements ConnectionFactory, QueueConnectionFactory,
        jakarta.jms.TopicConnectionFactory {

    private final String host;
    private final int port;
    private final String clientId;
    private final Duration requestTimeout;
    private final Credentials credentials;
    private final ClientTlsConfig tls;
    private final List<ClientConfig.Address> failover;

    /**
     * The name this factory's connections give the broker when nobody has chosen one.
     *
     * <p>A label for the broker's log, and deliberately <em>not</em> a JMS client identifier. The
     * two were one field until topics arrived, and that was safe only while nothing depended on the
     * client identifier: with durable subscriptions it would mean every application using a default
     * factory composed the same subscription name and silently shared one subscription, taking each
     * other's messages. So a connection reports no client identifier until one is actually chosen --
     * which is what the specification says, and what makes the rule about needing one for an
     * unshared durable subscription do its job.
     */
    static final String DEFAULT_CONNECTION_LABEL = "relaymq-jms";

    public RelayMqConnectionFactory(String host, int port) {
        this(host, port, DEFAULT_CONNECTION_LABEL, Duration.ofSeconds(30),
                Credentials.anonymous(), null, List.of());
    }

    private RelayMqConnectionFactory(String host, int port, String clientId,
                                    Duration requestTimeout, Credentials credentials,
                                    ClientTlsConfig tls,
                                    List<ClientConfig.Address> failover) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
        this.clientId = Objects.requireNonNull(clientId, "clientId");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        this.credentials = Objects.requireNonNull(credentials, "credentials");
        this.tls = tls;
        this.failover = List.copyOf(failover);
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be 1..65535, got " + port);
        }
    }

    /** The name this factory's connections give the broker, which the broker logs. */
    public RelayMqConnectionFactory withClientId(String clientId) {
        return new RelayMqConnectionFactory(host, port, clientId, requestTimeout, credentials, tls,
                failover);
    }

    /** How long a single broker request may take before it is given up on. */
    public RelayMqConnectionFactory withRequestTimeout(Duration requestTimeout) {
        return new RelayMqConnectionFactory(host, port, clientId, requestTimeout, credentials, tls,
                failover);
    }

    /**
     * Credentials for every connection this factory makes.
     *
     * <p>The usual way to configure a factory that an application looks up and then calls
     * {@code createConnection()} on, rather than passing credentials at each call.
     */
    public RelayMqConnectionFactory withCredentials(String userName, char[] password) {
        return new RelayMqConnectionFactory(host, port, clientId, requestTimeout,
                Credentials.password(userName, password), tls, failover);
    }

    /**
     * Adds another broker of the same cluster, tried after the ones already here.
     *
     * <p>Call it once for each. A connection then uses whichever of them leads and moves when that
     * changes; see {@link ClientConfig#withFailover(String, int)}. The move is not hidden. What a
     * session had open is lost as it is when a broker restarts, the call that met it throws, and
     * nothing is sent a second time.
     */
    public RelayMqConnectionFactory withFailover(String host, int port) {
        // By way of the client's own configuration, so that an address it would refuse is refused
        // here and not at the first connection.
        return new RelayMqConnectionFactory(this.host, this.port, clientId, requestTimeout,
                credentials, tls, config(credentials).withFailover(host, port).failover());
    }

    /**
     * Encrypts every connection this factory makes.
     *
     * <p>Worth setting before {@link #withCredentials}: a broker will refuse a password on an
     * unencrypted connection rather than accept one it has helped leak.
     */
    public RelayMqConnectionFactory withTls(ClientTlsConfig tls) {
        return new RelayMqConnectionFactory(host, port, clientId, requestTimeout, credentials, tls,
                failover);
    }

    @Override
    public Connection createConnection() throws JMSException {
        return open(credentials);
    }

    @Override
    public QueueConnection createQueueConnection() throws JMSException {
        return open(credentials);
    }

    @Override
    public Connection createConnection(String userName, String password) throws JMSException {
        return open(credentialsFrom(userName, password));
    }

    @Override
    public QueueConnection createQueueConnection(String userName, String password)
            throws JMSException {
        return open(credentialsFrom(userName, password));
    }

    @Override
    public jakarta.jms.TopicConnection createTopicConnection() throws JMSException {
        return open(credentials);
    }

    @Override
    public jakarta.jms.TopicConnection createTopicConnection(String userName, String password)
            throws JMSException {
        return open(credentialsFrom(userName, password));
    }

    /**
     * Turns the specification's {@code String} password into credentials.
     *
     * <p>The interface hands over a {@code String}, so the password is already in the string pool
     * before this is called and there is nothing here that can take it back out. The password is
     * copied into a {@code char[]} all the same, so that everything downstream of this point can
     * wipe its own copy; {@link #withCredentials(String, char[])} avoids the problem entirely and is
     * the better way to configure a factory.
     */
    private static Credentials credentialsFrom(String userName, String password) {
        if (userName == null) {
            return Credentials.anonymous();
        }
        char[] characters = password == null ? new char[0] : password.toCharArray();
        try {
            return Credentials.password(userName, characters);
        } finally {
            java.util.Arrays.fill(characters, '\0');
        }
    }

    private ClientConfig config(Credentials withCredentials) {
        ClientConfig config = ClientConfig.of(host, port, clientId)
                .withRequestTimeout(requestTimeout)
                .withCredentials(withCredentials)
                .withTls(tls);
        for (ClientConfig.Address address : failover) {
            config = config.withFailover(address.host(), address.port());
        }
        return config;
    }

    private RelayMqConnection open(Credentials withCredentials) throws JMSException {
        // The JMS client identifier only if one was chosen: see DEFAULT_CONNECTION_LABEL.
        return new RelayMqConnection(config(withCredentials),
                DEFAULT_CONNECTION_LABEL.equals(clientId) ? null : clientId);
    }

    // ----------------------------------------------------------------------------------------
    // The simplified API, which this provider does not implement
    // ----------------------------------------------------------------------------------------

    private static final String NO_CONTEXT =
            "the simplified API hides session and connection lifetimes, including when an "
                    + "acknowledgement is sent; use createConnection() and manage the session "
                    + "yourself, where the acknowledgement points are visible";

    @Override
    public JMSContext createContext() {
        throw JmsSupport.unsupportedAtRuntime("JMSContext", NO_CONTEXT);
    }

    @Override
    public JMSContext createContext(String userName, String password) {
        throw JmsSupport.unsupportedAtRuntime("JMSContext", NO_CONTEXT);
    }

    @Override
    public JMSContext createContext(String userName, String password, int sessionMode) {
        throw JmsSupport.unsupportedAtRuntime("JMSContext", NO_CONTEXT);
    }

    @Override
    public JMSContext createContext(int sessionMode) {
        throw JmsSupport.unsupportedAtRuntime("JMSContext", NO_CONTEXT);
    }

    @Override
    public String toString() {
        return "RelayMqConnectionFactory[" + host + ":" + port
                + failover.stream().map(address -> ", " + address).collect(Collectors.joining())
                + ", clientId=" + clientId
                + ", auth=" + credentials + ", tls=" + (tls == null ? "none" : "on") + "]";
    }
}
