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
import jakarta.jms.Topic;
import jakarta.jms.TopicSubscriber;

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
final class RelayMqMessageConsumer implements MessageConsumer, QueueReceiver, TopicSubscriber {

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

    /**
     * The subscription this consumer reads, or null when it reads a queue directly.
     *
     * <p>Two things turn on it. A subscription's selector was already spent when the publication was
     * routed, so a get must not repeat it -- repeating would be harmless but would make every
     * delivery walk a queue that holds nothing but matches. And a non-durable subscription is this
     * consumer's alone, so closing the consumer removes it.
     */
    private final String subscription;

    private final boolean durableSubscription;

    /**
     * The unshared claim to give back when this consumer closes, or null if it shares.
     *
     * <p>Held rather than recomputed so that closing releases exactly what creating claimed, even if
     * the composition rule ever changes.
     */
    private final String unsharedClaim;

    private volatile boolean closed;
    private volatile MessageListener listener;
    private volatile Thread deliveryThread;

    RelayMqMessageConsumer(RelayMqSession session, Destination destination, String queue) {
        this(session, destination, queue, null);
    }

    RelayMqMessageConsumer(RelayMqSession session, Destination destination, String queue,
                           String selector) {
        this(session, destination, queue, selector, null, false);
    }

    RelayMqMessageConsumer(RelayMqSession session, Destination destination, String queue,
                           String selector, String subscription, boolean durableSubscription) {
        this(session, destination, queue, selector, subscription, durableSubscription, null);
    }

    RelayMqMessageConsumer(RelayMqSession session, Destination destination, String queue,
                           String selector, String subscription, boolean durableSubscription,
                           String unsharedClaim) {
        this.session = session;
        this.destination = destination;
        this.queue = queue;
        // Blank counts as absent, not just null. Selector.parse already treats whitespace as no
        // selector, so a consumer created with "   " filters nothing; without this it would still
        // report "   " as its selector, and an application comparing against null would be misled
        // about a consumer that is in fact taking everything.
        this.selector = selector == null || selector.isBlank() ? "" : selector;
        this.subscription = subscription;
        this.durableSubscription = durableSubscription;
        this.unsharedClaim = unsharedClaim;
    }

    /** The subscription this consumer reads, or null when it reads a queue. */
    String subscriptionName() {
        return subscription;
    }

    /**
     * The selector to send with a get, which is not always the one this consumer reports.
     *
     * <p>Empty for a subscription: the broker applied it when it routed the publication, so the
     * messages on the subscription's queue are already the ones this consumer asked for.
     * {@link #getMessageSelector()} still answers with the real one, because that is what the
     * application asked for and what it expects to be told.
     */
    private String selectorForGet() {
        return subscription == null ? selector : "";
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

    @Override
    public Topic getTopic() throws JMSException {
        if (destination instanceof Topic asTopic) {
            return asTopic;
        }
        throw new jakarta.jms.InvalidDestinationException(
                "this consumer's destination is not a topic");
    }

    /**
     * Whether this subscriber suppresses its own connection's publications.
     *
     * <p>Always false. {@code noLocal} is not supported -- see {@link RelayMqSession} for why -- and
     * saying so is better than a method that cannot be called: a subscriber created without asking
     * for it is entitled to ask what it got, and what it got is false.
     */
    @Override
    public boolean getNoLocal() {
        return false;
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
        return receiveUntil(JmsSupport.addWithoutOverflow(System.currentTimeMillis(), timeoutMillis));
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
                JmsSupport.translating(() -> session.client().get(queue, selectorForGet()));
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
                    () -> session.client().receive(queue, Duration.ofMillis(slice),
                            selectorForGet()));
            if (wire.isPresent()) {
                return deliver(wire.get());
            }
        }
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
     *
     * <p>Nothing that goes wrong with one message ends this thread, whatever it is. There would be
     * nobody to hear of it: the consumer would look as it did, and be given nothing again.
     */
    private void deliveryLoop() {
        try {
            deliverUntilStopped();
        } finally {
            deliveryThread = null;
        }
    }

    private void deliverUntilStopped() {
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
                // With the selector. Without it an asynchronous consumer took every message on
                // the queue and handed it to a listener that had asked for a subset -- the one
                // delivery path that ignored the selector it was created with.
                Optional<RelayMqMessage> wire = JmsSupport.translating(() ->
                        session.client().receive(queue, POLL_CHUNK, selectorForGet()));
                if (wire.isEmpty()) {
                    continue;
                }
                if (closed || !session.beginListening(wire.get())) {
                    // It came in the last leg, after the close. Whoever closed is owed that nothing is
                    // delivered from then on, and whoever else reads the queue is owed the message.
                    JmsSupport.translating(() -> session.client().release(wire.get()));
                    break;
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
            } catch (RuntimeException | Error e) {
                if (closed || session.isClosed()) {
                    break;
                }
                LOG.log(Level.ERROR, "delivery for queue " + queue + " failed unexpectedly", e);
                session.connection().reportFailure(JmsSupport.toJmsException(
                        "delivery for queue " + queue + " failed unexpectedly: " + e, e));
                if (!sleepBriefly()) {
                    break;
                }
            }
        }
    }

    private void dispatch(MessageListener current, RelayMqMessage wire) throws JMSException {
        JMSException lost = null;
        boolean handled = false;
        try {
            AbstractJmsMessage message = WireMessages.fromWire(wire);
            message.setAcknowledger(session::acknowledgeAll);
            lost = session.onDelivered(wire);
            handled = handledBy(current, message, wire);
        } finally {
            // The thread is this provider's. Left interrupted by the listener, it would fail at
            // whatever it waits for next: the acknowledgement of this message, or the next one.
            Thread.interrupted();
            session.endListening(wire, handled);
        }
        if (lost != null) {
            // Only now, because an exception listener may well roll back or close, and that should not
            // take the message out from under the listener that was about to be given it.
            session.connection().reportFailure(lost);
        }
    }

    /**
     * Calls the listener, and says whether it returned.
     *
     * <p>If it did not, it did not handle the message, and the session leaves the lease to lapse and
     * the message to be redelivered. An {@code Error} is no different in that. It is told to the
     * exception listener besides, because it is seldom about the message.
     */
    private boolean handledBy(MessageListener current, Message message, RelayMqMessage wire) {
        try {
            current.onMessage(message);
            return true;
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "message listener for queue " + queue + " threw; message "
                    + wire.id() + " will be redelivered", e);
        } catch (Error e) {
            LOG.log(Level.ERROR, "message listener for queue " + queue + " threw; message "
                    + wire.id() + " will be redelivered", e);
            session.connection().reportFailure(JmsSupport.toJmsException(
                    "the message listener for queue " + queue + " threw " + e, e));
        }
        return false;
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
        if (subscription != null) {
            boolean last;
            if (unsharedClaim != null) {
                session.connection().releaseUnshared(unsharedClaim);
                last = true;
            } else {
                last = session.connection().leaveShared(subscription);
            }
            if (last && !durableSubscription) {
                // A non-durable subscription lives as long as its consumers do, so the last one out
                // ends it. Failures are logged rather than thrown: the consumer is closed either
                // way, and a close that throws leaves an application unable to tell whether to
                // try again.
                try {
                    JmsSupport.translating(() -> session.client().unsubscribe(subscription));
                } catch (JMSException e) {
                    LOG.log(Level.DEBUG, "could not remove the non-durable subscription "
                            + subscription, e);
                }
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
