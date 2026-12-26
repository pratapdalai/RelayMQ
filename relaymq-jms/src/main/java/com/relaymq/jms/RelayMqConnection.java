package com.relaymq.jms;

import com.relaymq.client.ClientConfig;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.QueueStatistics;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionConsumer;
import jakarta.jms.ConnectionMetaData;
import jakarta.jms.Destination;
import jakarta.jms.ExceptionListener;
import jakarta.jms.JMSException;
import jakarta.jms.Queue;
import jakarta.jms.QueueConnection;
import jakarta.jms.QueueSession;
import jakarta.jms.ServerSessionPool;
import jakarta.jms.Session;
import jakarta.jms.Topic;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A JMS connection backed by one RelayMQ client connection.
 *
 * <p>All of this connection's sessions share the single client, which the broker supports: it keeps
 * transactions and leases per connection but distinguishes several open transactions on one. That
 * keeps a JMS application to one socket however many sessions it opens, and it means a broken
 * connection takes every session with it, as the specification expects.
 *
 * <h2>Starting and stopping</h2>
 *
 * <p>A connection begins stopped, so an application can create consumers and set listeners before
 * any message is delivered. {@link #start()} releases delivery; {@link #stop()} holds it again.
 * While stopped, a blocking receive waits rather than returning, and listeners are not called.
 */
final class RelayMqConnection implements Connection, QueueConnection {

    private static final Logger LOG = System.getLogger(RelayMqConnection.class.getName());

    private final RelayMqClient client;
    private final Object lock = new Object();
    private final Object startLock = new Object();
    private final List<RelayMqSession> sessions = new ArrayList<>();

    /** Whether each queue keeps its messages across a restart; fixed when the queue is defined. */
    private final Map<String, Boolean> queuePersistence = new ConcurrentHashMap<>();

    private volatile boolean started;
    private volatile boolean closed;
    private String clientId;
    private boolean clientIdSettable = true;
    private volatile ExceptionListener exceptionListener;

    RelayMqConnection(ClientConfig config) throws JMSException {
        this.clientId = config.clientId();
        this.client = JmsSupport.translating(() -> RelayMqClient.connect(config));
    }

    void ensureOpen() throws JMSException {
        if (closed) {
            throw JmsSupport.illegalState("this connection is closed");
        }
    }

    RelayMqClient client() {
        return client;
    }

    // ----------------------------------------------------------------------------------------
    // Delivery gating
    // ----------------------------------------------------------------------------------------

    boolean isStarted() {
        return started && !closed;
    }

    /** Waits up to {@code millis} for the connection to be started, and reports whether it is. */
    boolean awaitStart(long millis) {
        synchronized (startLock) {
            if (started || closed) {
                return started;
            }
            try {
                startLock.wait(Math.max(1, millis));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            return started && !closed;
        }
    }

    @Override
    public void start() throws JMSException {
        ensureOpen();
        clientIdSettable = false;
        synchronized (startLock) {
            started = true;
            startLock.notifyAll();
        }
    }

    @Override
    public void stop() throws JMSException {
        ensureOpen();
        clientIdSettable = false;
        synchronized (startLock) {
            started = false;
            // Anything waiting re-checks and goes back to waiting; nothing is delivered meanwhile.
            startLock.notifyAll();
        }
    }

    // ----------------------------------------------------------------------------------------
    // Sessions
    // ----------------------------------------------------------------------------------------

    @Override
    public Session createSession(boolean transacted, int acknowledgeMode) throws JMSException {
        return openSession(transacted, acknowledgeMode);
    }

    @Override
    public Session createSession(int sessionMode) throws JMSException {
        return openSession(sessionMode == Session.SESSION_TRANSACTED, sessionMode);
    }

    @Override
    public Session createSession() throws JMSException {
        return openSession(false, Session.AUTO_ACKNOWLEDGE);
    }

    @Override
    public QueueSession createQueueSession(boolean transacted, int acknowledgeMode)
            throws JMSException {
        return openSession(transacted, acknowledgeMode);
    }

    private RelayMqSession openSession(boolean transacted, int acknowledgeMode)
            throws JMSException {
        ensureOpen();
        if (!transacted) {
            switch (acknowledgeMode) {
                case Session.AUTO_ACKNOWLEDGE,
                     Session.CLIENT_ACKNOWLEDGE,
                     Session.DUPS_OK_ACKNOWLEDGE -> { }
                case Session.SESSION_TRANSACTED -> throw new JMSException(
                        "SESSION_TRANSACTED was given as the acknowledge mode of a session that "
                                + "was not created as transacted");
                default -> throw new JMSException(
                        "unknown acknowledge mode " + acknowledgeMode);
            }
        }
        clientIdSettable = false;
        synchronized (lock) {
            RelayMqSession session = new RelayMqSession(this, client, transacted, acknowledgeMode);
            sessions.add(session);
            return session;
        }
    }

    void forget(RelayMqSession session) {
        synchronized (lock) {
            sessions.remove(session);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Queue facts
    // ----------------------------------------------------------------------------------------

    /**
     * Whether the named queue stores its messages durably.
     *
     * <p>Asked of the broker once per connection and remembered, because a queue's persistence is
     * decided when it is defined and does not change. A send must not pay for a second round trip.
     */
    boolean isQueuePersistent(String queue) throws JMSException {
        Boolean known = queuePersistence.get(queue);
        if (known != null) {
            return known;
        }
        QueueStatistics stats = JmsSupport.translating(() -> client.queueStatistics(queue));
        queuePersistence.put(queue, stats.persistent());
        return stats.persistent();
    }

    // ----------------------------------------------------------------------------------------
    // Failure reporting
    // ----------------------------------------------------------------------------------------

    /** Passes a failure that nobody called into to the application's exception listener. */
    void reportFailure(JMSException failure) {
        ExceptionListener current = exceptionListener;
        if (current == null) {
            LOG.log(Level.WARNING, "connection failure with no exception listener set", failure);
            return;
        }
        try {
            current.onException(failure);
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "exception listener itself failed", e);
        }
    }

    @Override
    public ExceptionListener getExceptionListener() throws JMSException {
        ensureOpen();
        return exceptionListener;
    }

    @Override
    public void setExceptionListener(ExceptionListener listener) throws JMSException {
        ensureOpen();
        clientIdSettable = false;
        this.exceptionListener = listener;
    }

    // ----------------------------------------------------------------------------------------
    // Identity and metadata
    // ----------------------------------------------------------------------------------------

    @Override
    public String getClientID() throws JMSException {
        ensureOpen();
        return clientId;
    }

    @Override
    public void setClientID(String clientId) throws JMSException {
        ensureOpen();
        if (!clientIdSettable) {
            throw JmsSupport.illegalState(
                    "the client id can only be set before the connection is used");
        }
        if (clientId == null || clientId.isBlank()) {
            throw new jakarta.jms.InvalidClientIDException("a client id must not be blank");
        }
        this.clientId = clientId;
        clientIdSettable = false;
    }

    @Override
    public ConnectionMetaData getMetaData() throws JMSException {
        ensureOpen();
        return new RelayMqConnectionMetaData();
    }

    // ----------------------------------------------------------------------------------------
    // Lifecycle
    // ----------------------------------------------------------------------------------------

    @Override
    public void close() throws JMSException {
        List<RelayMqSession> openSessions;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            openSessions = List.copyOf(sessions);
        }

        synchronized (startLock) {
            started = false;
            // Release anything parked on start so it sees a closed connection and returns.
            startLock.notifyAll();
        }

        JMSException firstFailure = null;
        for (RelayMqSession session : openSessions) {
            try {
                session.close();
            } catch (JMSException e) {
                firstFailure = firstFailure == null ? e : firstFailure;
            }
        }

        try {
            client.close();
        } catch (RuntimeException e) {
            if (firstFailure == null) {
                firstFailure = JmsSupport.toJmsException("failed to close the broker connection", e);
            }
        }

        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Not supported by this provider
    // ----------------------------------------------------------------------------------------

    private static final String NO_SERVER_SESSIONS =
            "a connection consumer dispatches through an application server's session pool, which "
                    + "is outside what this provider implements; set a listener on a consumer "
                    + "instead";

    @Override
    public ConnectionConsumer createConnectionConsumer(
            Destination destination, String selector, ServerSessionPool pool, int maxMessages)
            throws JMSException {
        throw JmsSupport.unsupported("ConnectionConsumer", NO_SERVER_SESSIONS);
    }

    @Override
    public ConnectionConsumer createConnectionConsumer(
            Queue queue, String selector, ServerSessionPool pool, int maxMessages)
            throws JMSException {
        throw JmsSupport.unsupported("ConnectionConsumer", NO_SERVER_SESSIONS);
    }

    @Override
    public ConnectionConsumer createSharedConnectionConsumer(
            Topic topic, String subscriptionName, String selector,
            ServerSessionPool pool, int maxMessages) throws JMSException {
        throw JmsSupport.unsupported("ConnectionConsumer", NO_SERVER_SESSIONS);
    }

    @Override
    public ConnectionConsumer createDurableConnectionConsumer(
            Topic topic, String subscriptionName, String selector,
            ServerSessionPool pool, int maxMessages) throws JMSException {
        throw JmsSupport.unsupported("ConnectionConsumer", NO_SERVER_SESSIONS);
    }

    @Override
    public ConnectionConsumer createSharedDurableConnectionConsumer(
            Topic topic, String subscriptionName, String selector,
            ServerSessionPool pool, int maxMessages) throws JMSException {
        throw JmsSupport.unsupported("ConnectionConsumer", NO_SERVER_SESSIONS);
    }

    @Override
    public String toString() {
        return "RelayMqConnection[clientId=" + clientId + ", started=" + started
                + ", closed=" + closed + ", sessions=" + sessions.size() + "]";
    }
}
