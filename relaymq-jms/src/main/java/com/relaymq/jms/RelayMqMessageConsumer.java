package com.relaymq.jms;

import com.relaymq.client.RelayMqMessage;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.Queue;
import jakarta.jms.QueueReceiver;
import jakarta.jms.Session;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Receives messages from one queue, synchronously or through a listener.
 *
 * <h2>How a blocking receive is implemented</h2>
 *
 * <p>A receive parks on the broker, which wakes it the moment a message arrives, so an idle
 * consumer costs one open request rather than a stream of polls. An indefinite
 * {@link #receive()} is made of bounded waits of {@value #POLL_CHUNK_SECONDS} seconds each, so that
 * {@link #close()} can bring a blocked receive back: the broker has no way to cancel a request it
 * has already parked, and waiting forever would leave a closed consumer's thread stuck on it.
 * Closing therefore returns a blocked {@code receive()} within that many seconds at worst, and at
 * once in the common case where a message or a timeout has just come back.
 */
final class RelayMqMessageConsumer implements MessageConsumer, QueueReceiver {

    private static final Logger LOG = System.getLogger(RelayMqMessageConsumer.class.getName());

    /** How long one leg of an indefinite receive parks before it checks whether it should stop. */
    static final int POLL_CHUNK_SECONDS = 5;

    private static final Duration POLL_CHUNK = Duration.ofSeconds(POLL_CHUNK_SECONDS);

    /** How long a receive waits for a stopped connection to start before looking again. */
    private static final Duration START_CHECK = Duration.ofMillis(100);

    private static final AtomicLong THREAD_COUNT = new AtomicLong();

    private final RelayMqSession session;
    private final Destination destination;
    private final String queue;

    /**
     * This consumer's selector, or the empty string for none.
     *
     * <p>Sent with every get rather than registered once. The broker keeps no per-consumer state, so
     * a consumer is nothing but the selector it repeats -- which is also why a dropped connection
     * costs this consumer nothing to re-establish.
     */
    private final String selector;

    private volatile boolean closed;
    private volatile MessageListener listener;
    private volatile Thread deliveryThread;

    RelayMqMessageConsumer(RelayMqSession session, Destination destination, String queue) {
        this(session, destination, queue, null);
    }

    RelayMqMessageConsumer(RelayMqSession session, Destination destination, String queue,
                           String selector) {
        this.session = session;
        this.destination = destination;
        this.queue = queue;
        // Blank counts as absent, not just null. Selector.parse already treats whitespace as no
        // selector, so a consumer created with "   " filters nothing; without this it would still
        // report "   " as its selector, and an application comparing against null would be misled
        // about a consumer that is in fact taking everything.
        this.selector = selector == null || selector.isBlank() ? "" : selector;
    }

    private void ensureOpen() throws JMSException {
        if (closed) {
            throw JmsSupport.illegalState("this consumer is closed");
        }
        session.ensureOpen();
    }

    /** The queue this consumer reads; {@code MessageConsumer} itself does not declare this. */
    public Destination getDestination() {
        return destination;
    }

    @Override
    public Queue getQueue() throws JMSException {
        if (destination instanceof Queue asQueue) {
            return asQueue;
        }
        throw new jakarta.jms.InvalidDestinationException(
                "this consumer's destination is not a queue");
    }

    /**
     * This consumer's selector, or null if it has none.
     *
     * <p>Null rather than an empty string for "none", because that is what the specification says and
     * what an application comparing against null expects.
     */
    @Override
    public String getMessageSelector() {
        return selector.isEmpty() ? null : selector;
    }

    // ----------------------------------------------------------------------------------------
    // Synchronous receive
    // ----------------------------------------------------------------------------------------

    @Override
    public Message receive() throws JMSException {
        return receiveUntil(Long.MAX_VALUE);
    }

    @Override
    public Message receive(long timeoutMillis) throws JMSException {
        if (timeoutMillis < 0) {
            throw new JMSException("a receive timeout must not be negative, got " + timeoutMillis);
        }
        if (timeoutMillis == 0) {
            // The specification defines zero as "block indefinitely".
            return receiveUntil(Long.MAX_VALUE);
        }
        return receiveUntil(addWithoutOverflow(System.currentTimeMillis(), timeoutMillis));
    }

    @Override
    public Message receiveNoWait() throws JMSException {
        ensureOpen();
        requireListenerAbsent();
        if (!session.connection().isStarted()) {
            // A stopped connection delivers nothing, and this form must not wait for one to start.
            return null;
        }
        Optional<RelayMqMessage> wire =
                JmsSupport.translating(() -> session.client().get(queue, selector));
        return wire.isPresent() ? deliver(wire.get()) : null;
    }

    private Message receiveUntil(long deadlineMillis) throws JMSException {
        ensureOpen();
        requireListenerAbsent();

        while (true) {
            if (closed || session.isClosed()) {
                // Closed while blocked: the specification asks for null, not an exception.
                return null;
            }
            long remaining = deadlineMillis == Long.MAX_VALUE
                    ? Long.MAX_VALUE
                    : deadlineMillis - System.currentTimeMillis();
            if (remaining <= 0) {
                return null;
            }

            if (!session.connection().isStarted()) {
                session.connection().awaitStart(Math.min(remaining, START_CHECK.toMillis()));
                continue;
            }

            long slice = Math.min(remaining, POLL_CHUNK.toMillis());
            Optional<RelayMqMessage> wire = JmsSupport.translating(
                    () -> session.client().receive(queue, Duration.ofMillis(slice), selector));
            if (wire.isPresent()) {
                return deliver(wire.get());
            }
        }
    }

    /** Guards against a deadline so far ahead that adding the timeout would wrap. */
    private static long addWithoutOverflow(long base, long delta) {
        long sum = base + delta;
        return sum < base ? Long.MAX_VALUE : sum;
    }

    private void requireListenerAbsent() throws JMSException {
        if (listener != null) {
            throw JmsSupport.illegalState(
                    "this consumer has a message listener, so messages are delivered to it; a "
                            + "synchronous receive would take them away from the listener");
        }
    }

    /**
     * Hands a broker message to the application, applying the session's acknowledge mode.
     *
     * <p>For the automatic modes the acknowledgement goes out before this returns, so a caller that
     * receives a message has already consumed it as far as the broker is concerned.
     */
    private Message deliver(RelayMqMessage wire) throws JMSException {
        AbstractJmsMessage message = WireMessages.fromWire(wire);
        message.setAcknowledger(session::acknowledgeAll);
        session.onDelivered(wire);
        if (isAutomatic()) {
            session.acknowledgeOne(wire);
        }
        return message;
    }

    private boolean isAutomatic() {
        int mode = session.getAcknowledgeMode();
        return mode == Session.AUTO_ACKNOWLEDGE || mode == Session.DUPS_OK_ACKNOWLEDGE;
    }

    // ----------------------------------------------------------------------------------------
    // Asynchronous delivery
    // ----------------------------------------------------------------------------------------

    @Override
    public MessageListener getMessageListener() {
        return listener;
    }

    @Override
    public synchronized void setMessageListener(MessageListener listener) throws JMSException {
        ensureOpen();
        this.listener = listener;
        if (listener != null && deliveryThread == null) {
            Thread thread = new Thread(this::deliveryLoop,
                    "relaymq-jms-delivery-" + queue + "-" + THREAD_COUNT.incrementAndGet());
            thread.setDaemon(true);
            deliveryThread = thread;
            thread.start();
        }
    }

    /**
     * Fetches and dispatches messages for as long as a listener is set.
     *
     * <p>The acknowledgement in an automatic mode happens after {@code onMessage} returns normally,
     * not before it is called: a listener that throws has not processed the message, and the broker
     * should redeliver it rather than be told it was handled.
     */
    private void deliveryLoop() {
        while (!closed && !session.isClosed()) {
            MessageListener current = listener;
            if (current == null) {
                break;
            }
            try {
                if (!session.connection().isStarted()) {
                    session.connection().awaitStart(START_CHECK.toMillis());
                    continue;
                }
                Optional<RelayMqMessage> wire = JmsSupport.translating(() ->
                        session.client().receive(queue, POLL_CHUNK));
                if (wire.isEmpty()) {
                    continue;
                }
                dispatch(current, wire.get());
            } catch (JMSException e) {
                if (closed || session.isClosed()) {
                    break;
                }
                session.connection().reportFailure(e);
                // Do not spin on a broker that keeps refusing; let it settle first.
                if (!sleepBriefly()) {
                    break;
                }
            } catch (RuntimeException e) {
                LOG.log(Level.ERROR, "delivery thread for queue {0} failed unexpectedly", queue, e);
                break;
            }
        }
        deliveryThread = null;
    }

    private void dispatch(MessageListener current, RelayMqMessage wire) throws JMSException {
        AbstractJmsMessage message = WireMessages.fromWire(wire);
        message.setAcknowledger(session::acknowledgeAll);
        session.onDelivered(wire);
        try {
            current.onMessage(message);
        } catch (RuntimeException e) {
            // The listener did not handle it, so leave the lease to lapse and be redelivered. Told
            // to the session as well, so that closing the session does not release a message a
            // listener has already reported failing at.
            session.onListenerFailure(wire);
            LOG.log(Level.WARNING,
                    "message listener for queue {0} threw; message {1} will be redelivered",
                    queue, wire.id(), e);
            return;
        }
        if (isAutomatic()) {
            session.acknowledgeOne(wire);
        }
    }

    private boolean sleepBriefly() {
        try {
            Thread.sleep(START_CHECK.toMillis());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // ----------------------------------------------------------------------------------------
    // Lifecycle
    // ----------------------------------------------------------------------------------------

    @Override
    public void close() throws JMSException {
        if (closed) {
            return;
        }
        closed = true;
        listener = null;

        Thread thread = deliveryThread;
        if (thread != null && thread != Thread.currentThread()) {
            // Wait for the loop to finish its current leg so no message is delivered after close.
            try {
                thread.join(Duration.ofSeconds(POLL_CHUNK_SECONDS + 1L).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        session.forget(this);
    }

    boolean isClosed() {
        return closed;
    }

    @Override
    public String toString() {
        return "RelayMqMessageConsumer[queue=" + queue + ", listener=" + (listener != null)
                + ", closed=" + closed + "]";
    }
}
