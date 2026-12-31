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
 *
 * <h2>Closing from a listener</h2>
 *
 * <p>A listener may close the connection it was called by. The message it has is still settled when it
 * returns, as the specification has it, and there has to be a broker to settle it with, so the
 * connection to the broker is given up only then.
 */
final class RelayMqConnection implements Connection, QueueConnection, jakarta.jms.TopicConnection {

    private static final Logger LOG = System.getLogger(RelayMqConnection.class.getName());

    private final RelayMqClient client;
    private final Object lock = new Object();
    private final Object startLock = new Object();
    private final List<RelayMqSession> sessions = new ArrayList<>();

    /** Whether each queue keeps its messages across a restart; fixed when the queue is defined. */
    private final Map<String, Boolean> queuePersistence = new ConcurrentHashMap<>();

    /**
     * The unshared subscriptions this connection has a consumer on.
     *
     * <p>JMS allows one active consumer on an unshared subscription, durable or not, and requires
     * the second to be refused. The check lives on the connection rather than the session because a
     * durable subscription outlives both: two sessions of one connection subscribing under the same
     * name is exactly the case the rule is for.
     *
     * <p>It is not a cluster-wide check and does not pretend to be -- another process can still
     * attach to the same durable subscription, and what it gets is a share of the messages. That is
     * recorded in the README's known limits rather than papered over.
     */
    private final java.util.Set<String> activeUnshared =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    private volatile boolean started;
    private volatile boolean closed;

    /** Whether the broker has been left as well, which closing does last. */
    private volatile boolean disconnected;

    /** Whether closing has done all but leave the broker. Guarded by {@link #lock}. */
    private boolean readyToLeave;

    /**
     * The threads in a listener that has closed this connection and not returned. The broker is left
     * once there are none. Guarded by {@link #lock}.
     */
    private final java.util.Set<Thread> closingFromListeners = new java.util.HashSet<>();

    private String clientId;
    private boolean clientIdSettable = true;
    private volatile ExceptionListener exceptionListener;

    /**
     * @param jmsClientId the JMS client identifier, or null if the application has not chosen one.
     *                    Not the same as the name the connection gives the broker, which is always
     *                    set and is only a label; see
     *                    {@link RelayMqConnectionFactory#DEFAULT_CONNECTION_LABEL}
     */
    RelayMqConnection(ClientConfig config, String jmsClientId) throws JMSException {
        this.clientId = jmsClientId;
        this.client = JmsSupport.translating(() -> RelayMqClient.connect(config));
    }

    void ensureOpen() throws JMSException {
        if (closed) {
            throw JmsSupport.illegalState("this connection is closed");
        }
    }

    /**
     * Refuses only once the broker has been left, for a listener that is still at work while this
     * connection closes around it.
     */
    void ensureConnected() throws JMSException {
        if (disconnected) {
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
    public jakarta.jms.TopicSession createTopicSession(boolean transacted, int acknowledgeMode)
            throws JMSException {
        return openSession(transacted, acknowledgeMode);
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
        } catch (RuntimeException | Error e) {
            // An Error too: this is called from the threads that deliver, and must not end one.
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

    /**
     * Claims an unshared subscription for one consumer, or refuses it.
     *
     * @throws JMSException if this connection already has a consumer on it
     */
    void claimUnshared(String subscription) throws JMSException {
        if (!activeUnshared.add(subscription)) {
            throw JmsSupport.illegalState("this connection already has a consumer on the"
                    + " subscription " + subscription + ", and an unshared subscription may have"
                    + " only one; use createSharedDurableConsumer to share it");
        }
    }

    /** Gives an unshared subscription back when its consumer closes. */
    void releaseUnshared(String subscription) {
        activeUnshared.remove(subscription);
    }

    /**
     * How many of this connection's consumers are on each shared subscription.
     *
     * <p>Counted because a shared non-durable subscription ends when its last consumer goes, and
     * "last" is a question nobody else can answer. A shared durable one is counted too, so that the
     * number is about consumers rather than about durability, but nothing is removed when it reaches
     * zero -- outliving its consumers is what durable means.
     */
    private final Map<String, Integer> sharedConsumers = new ConcurrentHashMap<>();

    /** Records a consumer joining a shared subscription. */
    void joinShared(String subscription) {
        sharedConsumers.merge(subscription, 1, Integer::sum);
    }

    /**
     * Records a consumer leaving a shared subscription.
     *
     * @return true if it was the last one on this connection
     */
    boolean leaveShared(String subscription) {
        Integer left = sharedConsumers.computeIfPresent(subscription,
                (key, count) -> count <= 1 ? null : count - 1);
        return left == null;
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
        RelayMqSession own;
        boolean alreadyClosed;
        synchronized (lock) {
            openSessions = List.copyOf(sessions);
            own = openSessions.stream()
                    .filter(RelayMqSession::isListeningHere).findFirst().orElse(null);
            if (own != null) {
                closingFromListeners.add(Thread.currentThread());
            }
            alreadyClosed = closed;
            closed = true;
        }
        if (alreadyClosed) {
            if (own != null) {
                own.close(); // Whoever was first may be waiting for this listener, or not be there yet.
            }
            return;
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

        synchronized (lock) {
            readyToLeave = true;
        }
        try {
            leaveBrokerIfDone();
        } catch (RuntimeException e) {
            if (firstFailure == null) {
                firstFailure = JmsSupport.toJmsException("failed to close the broker connection", e);
            }
        }

        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    /** Notes that a listener on this thread has returned, and that its message has been settled. */
    void listenerReturned() {
        synchronized (lock) {
            if (!closingFromListeners.remove(Thread.currentThread())) {
                return;
            }
        }
        try {
            leaveBrokerIfDone();
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "failed to close the broker connection", e);
        }
    }

    /** Leaves the broker, unless closing has more to do or a listener that closed has not returned. */
    private void leaveBrokerIfDone() {
        List<RelayMqSession> withListeners;
        synchronized (lock) {
            if (!readyToLeave || !closingFromListeners.isEmpty() || disconnected) {
                return;
            }
            disconnected = true;
            withListeners = List.copyOf(sessions);
        }
        withListeners.forEach(RelayMqSession::connectionLeaving);
        client.close();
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
    public ConnectionConsumer createConnectionConsumer(
            Topic topic, String selector, ServerSessionPool pool, int maxMessages)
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
