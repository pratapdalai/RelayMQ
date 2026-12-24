package com.infymq.jms;

import com.infymq.client.ClientConfig;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.QueueConnection;
import jakarta.jms.QueueConnectionFactory;

import java.time.Duration;
import java.util.Objects;

/**
 * The entry point: makes JMS connections to an INFYMQ broker.
 *
 * <pre>{@code
 * ConnectionFactory factory = new InfyMqConnectionFactory("localhost", 7999);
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
public final class InfyMqConnectionFactory implements ConnectionFactory, QueueConnectionFactory {

    private final String host;
    private final int port;
    private final String clientId;
    private final Duration requestTimeout;

    public InfyMqConnectionFactory(String host, int port) {
        this(host, port, "infymq-jms", Duration.ofSeconds(30));
    }

    private InfyMqConnectionFactory(String host, int port, String clientId,
                                    Duration requestTimeout) {
        this.host = Objects.requireNonNull(host, "host");
        this.port = port;
        this.clientId = Objects.requireNonNull(clientId, "clientId");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be 1..65535, got " + port);
        }
    }

    /** The name this factory's connections give the broker, which the broker logs. */
    public InfyMqConnectionFactory withClientId(String clientId) {
        return new InfyMqConnectionFactory(host, port, clientId, requestTimeout);
    }

    /** How long a single broker request may take before it is given up on. */
    public InfyMqConnectionFactory withRequestTimeout(Duration requestTimeout) {
        return new InfyMqConnectionFactory(host, port, clientId, requestTimeout);
    }

    @Override
    public Connection createConnection() throws JMSException {
        return open();
    }

    @Override
    public QueueConnection createQueueConnection() throws JMSException {
        return open();
    }

    /**
     * Refused: this broker has no authentication yet.
     *
     * <p>Accepting a user name and password and then not checking them would let an application
     * believe its queues were protected when anyone who can reach the port can read them. Until the
     * broker authenticates, saying so is the only safe answer.
     */
    @Override
    public Connection createConnection(String userName, String password) throws JMSException {
        throw credentialsRefused();
    }

    @Override
    public QueueConnection createQueueConnection(String userName, String password)
            throws JMSException {
        throw credentialsRefused();
    }

    private static jakarta.jms.JMSSecurityException credentialsRefused() {
        return new jakarta.jms.JMSSecurityException(
                "this broker does not authenticate yet, so a user name and password cannot be "
                        + "verified; use createConnection() and restrict access at the network "
                        + "level until authentication is added",
                JmsSupport.CODE_UNSUPPORTED);
    }

    private InfyMqConnection open() throws JMSException {
        ClientConfig config = ClientConfig.of(host, port, clientId)
                .withRequestTimeout(requestTimeout);
        return new InfyMqConnection(config);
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
        return "InfyMqConnectionFactory[" + host + ":" + port + ", clientId=" + clientId + "]";
    }
}
