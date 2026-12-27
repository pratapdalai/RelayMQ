package com.relaymq.jms;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.selector.SelectorException;
import jakarta.jms.InvalidSelectorException;

import com.relaymq.client.ClientTransaction;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.RelayMqMessage;
import jakarta.jms.BytesMessage;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.MessageProducer;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.QueueReceiver;
import jakarta.jms.QueueSender;
import jakarta.jms.QueueSession;
import jakarta.jms.Session;
import jakarta.jms.StreamMessage;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TopicSubscriber;

import java.io.Serializable;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;

/**
 * A JMS session over one RelayMQ connection.
 *
 * <h2>How acknowledgement maps onto the broker</h2>
 *
 * <p>RelayMQ leases a message to a consumer and expects an acknowledgement before the lease lapses,
 * so every JMS acknowledge mode becomes some policy for when to send that acknowledgement:
 *
 * <ul>
 *   <li>{@code AUTO_ACKNOWLEDGE} and {@code DUPS_OK_ACKNOWLEDGE} acknowledge as the message is
 *       handed to the application: on return from {@code receive}, or after {@code onMessage}
 *       returns normally. If {@code onMessage} throws, the message is not acknowledged and the
 *       broker redelivers it once the lease lapses, which is what the specification asks for.
 *   <li>{@code CLIENT_ACKNOWLEDGE} holds the leases until {@link Message#acknowledge()}, which
 *       acknowledges every message this session has delivered so far.
 *   <li>A transacted session registers each delivered message's acknowledgement with the open
 *       broker transaction as it is delivered, so {@link #commit()} makes the consumption durable
 *       and {@link #rollback()} returns the messages for redelivery.
 * </ul>
 *
 * <p>In every mode the lease is the limit: an application that holds a message past the queue's
 * visibility timeout will see it redelivered, and its late acknowledgement refused. That is the
 * broker's contract, not something this provider can paper over.
 *
 * <h2>What closing gives back</h2>
 *
 * <p>{@link #close()} releases whatever a non-transacted session still held: the messages go back
 * on their queues immediately rather than waiting out a visibility timeout, and neither of their
 * counts moves. A session closing is not a consumer reporting that a message is bad, and a
 * consumer pool that scales down should not spend its messages' tolerance for poison on the way
 * out. Two deliveries are deliberately left out of that:
 *
 * <ul>
 *   <li>A transacted session's, because the rollback above has already returned the same messages
 *       and has said why -- a rollback is a failure report, and advances the backout count.
 *   <li>One a listener threw on, which is the clearest failure report the JMS API has. Those are
 *       left to their leases, as they always have been, so that closing cannot quietly withdraw a
 *       failure the application has already reported.
 * </ul>
 *
 * <h2>Threading</h2>
 *
 * <p>The specification restricts a session to one thread at a time, and this class does not lift
 * that restriction; it guards its own state so that concurrent misuse fails cleanly rather than
 * corrupting the acknowledgement bookkeeping.
 */
final class RelayMqSession implements Session, QueueSession {

    private static final Logger LOG = System.getLogger(RelayMqSession.class.getName());

    private final RelayMqConnection connection;
    private final RelayMqClient client;
    private final boolean transacted;
    private final int acknowledgeMode;

    private final Object lock = new Object();
    private final List<RelayMqMessage> delivered = new ArrayList<>();

    /**
     * Delivered messages a listener threw on, which {@link #close()} must not release.
     *
     * <p>A listener that throws is the clearest failure report the JMS API has, and the broker's
     * backout count is what bounds it. Those messages are left to their leases exactly as before,
     * so closing the session cannot turn a reported failure into a message nobody said anything
     * about. Kept beside {@code delivered} rather than removed from it, because
     * {@code Message.acknowledge()} on a CLIENT_ACKNOWLEDGE session acknowledges everything the
     * session delivered, and the specification does not carve out the ones a listener failed on.
     */
    private final List<RelayMqMessage> listenerFailures = new ArrayList<>();
    private final List<RelayMqMessageProducer> producers = new ArrayList<>();
    private final List<RelayMqMessageConsumer> consumers = new ArrayList<>();

    private ClientTransaction transaction;
    private boolean closed;

    RelayMqSession(RelayMqConnection connection, RelayMqClient client,
                  boolean transacted, int acknowledgeMode) {
        this.connection = connection;
        this.client = client;
        this.transacted = transacted;
        this.acknowledgeMode = transacted ? Session.SESSION_TRANSACTED : acknowledgeMode;
    }

    RelayMqConnection connection() {
        return connection;
    }

    RelayMqClient client() {
        return client;
    }

    void ensureOpen() throws JMSException {
        if (closed) {
            throw JmsSupport.illegalState("this session is closed");
        }
        connection.ensureOpen();
    }

    // ----------------------------------------------------------------------------------------
    // Transactions
    // ----------------------------------------------------------------------------------------

    @Override
    public boolean getTransacted() {
        return transacted;
    }

    @Override
    public int getAcknowledgeMode() {
        return acknowledgeMode;
    }

    /** The open broker transaction, started on first use so an idle session holds none. */
    ClientTransaction currentTransaction() throws JMSException {
        synchronized (lock) {
            ensureOpen();
            if (transaction == null) {
                transaction = JmsSupport.translating(client::beginTransaction);
            }
            return transaction;
        }
    }

    @Override
    public void commit() throws JMSException {
        synchronized (lock) {
            ensureOpen();
            requireTransacted("commit");
            if (transaction == null) {
                // Nothing was sent or consumed; an empty commit is still a valid one.
                return;
            }
            ClientTransaction open = transaction;
            transaction = null;
            delivered.clear();
            listenerFailures.clear();
            JmsSupport.translating(open::commit);
        }
    }

    @Override
    public void rollback() throws JMSException {
        synchronized (lock) {
            ensureOpen();
            requireTransacted("rollback");
            if (transaction == null) {
                return;
            }
            ClientTransaction open = transaction;
            transaction = null;
            delivered.clear();
            JmsSupport.translating(open::rollback);
        }
    }

    private void requireTransacted(String operation) throws JMSException {
        if (!transacted) {
            throw JmsSupport.illegalState(
                    "cannot " + operation + " a session that was not created as transacted");
        }
    }

    // ----------------------------------------------------------------------------------------
    // Acknowledgement bookkeeping
    // ----------------------------------------------------------------------------------------

    /**
     * Records a freshly delivered message and applies this session's acknowledge mode to it.
     *
     * <p>Called by a consumer with the message it is about to hand over. For an automatic mode the
     * acknowledgement goes out here, before the application sees the message, because the
     * specification treats a successful {@code receive} as the point of consumption.
     */
    void onDelivered(RelayMqMessage wire) throws JMSException {
        synchronized (lock) {
            switch (acknowledgeMode) {
                case Session.SESSION_TRANSACTED -> {
                    ClientTransaction open = currentTransaction();
                    delivered.add(wire);
                    JmsSupport.translating(() -> open.acknowledge(wire));
                }
                case Session.CLIENT_ACKNOWLEDGE -> delivered.add(wire);
                default -> delivered.add(wire);
            }
        }
    }

    /**
     * Notes that a listener threw on a message, so closing does not release it.
     *
     * <p>Nothing is sent to the broker: the lease is left to lapse, which is what this provider has
     * always done with a listener failure and what paces the retries of a message that keeps
     * failing.
     */
    void onListenerFailure(RelayMqMessage wire) {
        synchronized (lock) {
            listenerFailures.add(wire);
        }
    }

    /** Acknowledges one message, for the automatic modes. */
    void acknowledgeOne(RelayMqMessage wire) throws JMSException {
        synchronized (lock) {
            if (!delivered.remove(wire)) {
                return;
            }
        }
        JmsSupport.translating(() -> client.acknowledge(wire));
    }

    /**
     * Acknowledges every message delivered on this session so far.
     *
     * <p>This is what {@link Message#acknowledge()} does under {@code CLIENT_ACKNOWLEDGE}.
     */
    void acknowledgeAll() throws JMSException {
        List<RelayMqMessage> pending;
        synchronized (lock) {
            ensureOpen();
            if (transacted) {
                // The specification says acknowledge() is ignored on a transacted session.
                return;
            }
            pending = List.copyOf(delivered);
            delivered.clear();
        }
        for (RelayMqMessage wire : pending) {
            JmsSupport.translating(() -> client.acknowledge(wire));
        }
    }

    @Override
    public void recover() throws JMSException {
        List<RelayMqMessage> pending;
        synchronized (lock) {
            ensureOpen();
            if (transacted) {
                throw JmsSupport.illegalState(
                        "recover() is not valid on a transacted session; use rollback()");
            }
            pending = List.copyOf(delivered);
            delivered.clear();
        }
        // Handing each lease back makes the broker redeliver at once, rather than after it lapses.
        for (RelayMqMessage wire : pending) {
            JmsSupport.translating(() -> client.negativeAcknowledge(wire));
        }
    }

    // ----------------------------------------------------------------------------------------
    // Producers and consumers
    // ----------------------------------------------------------------------------------------

    @Override
    public MessageProducer createProducer(Destination destination) throws JMSException {
        synchronized (lock) {
            ensureOpen();
            RelayMqMessageProducer producer = new RelayMqMessageProducer(this, destination);
            producers.add(producer);
            return producer;
        }
    }

    @Override
    public MessageConsumer createConsumer(Destination destination) throws JMSException {
        return createConsumer(destination, null, false);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String selector)
            throws JMSException {
        return createConsumer(destination, selector, false);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String selector, boolean noLocal)
            throws JMSException {
        // Parsed here, where the mistake was made. The specification requires this call to fail on a
        // malformed selector, and a consumer that instead received nothing for ever would be a far
        // harder thing to diagnose. The broker parses it again on arrival regardless.
        try {
            Selector.parse(selector);
        } catch (SelectorException e) {
            throw new InvalidSelectorException(e.getMessage());
        }
        synchronized (lock) {
            ensureOpen();
            String queue = JmsSupport.queueNameOf(destination);
            RelayMqMessageConsumer consumer =
                    new RelayMqMessageConsumer(this, destination, queue, selector);
            consumers.add(consumer);
            return consumer;
        }
    }

    @Override
    public QueueReceiver createReceiver(Queue queue) throws JMSException {
        return (QueueReceiver) createConsumer(queue, null, false);
    }

    @Override
    public QueueReceiver createReceiver(Queue queue, String selector) throws JMSException {
        return (QueueReceiver) createConsumer(queue, selector, false);
    }

    @Override
    public QueueSender createSender(Queue queue) throws JMSException {
        return (QueueSender) createProducer(queue);
    }

    void forget(RelayMqMessageProducer producer) {
        synchronized (lock) {
            producers.remove(producer);
        }
    }

    void forget(RelayMqMessageConsumer consumer) {
        synchronized (lock) {
            consumers.remove(consumer);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Destinations and messages
    // ----------------------------------------------------------------------------------------

    @Override
    public Queue createQueue(String queueName) throws JMSException {
        ensureOpen();
        return new RelayMqQueue(queueName);
    }

    @Override
    public BytesMessage createBytesMessage() throws JMSException {
        ensureOpen();
        return new RelayMqBytesMessage();
    }

    @Override
    public TextMessage createTextMessage() throws JMSException {
        ensureOpen();
        return new RelayMqTextMessage();
    }

    @Override
    public TextMessage createTextMessage(String text) throws JMSException {
        ensureOpen();
        return new RelayMqTextMessage(text);
    }

    /**
     * A message with headers and properties but no body.
     *
     * <p>It travels as a text message with no text, so a consumer receives it as an empty
     * {@code TextMessage} rather than as the bare {@code Message} that was created.
     */
    @Override
    public Message createMessage() throws JMSException {
        ensureOpen();
        return new RelayMqTextMessage();
    }

    // ----------------------------------------------------------------------------------------
    // Lifecycle
    // ----------------------------------------------------------------------------------------

    @Override
    public void close() throws JMSException {
        List<RelayMqMessageConsumer> openConsumers;
        List<RelayMqMessageProducer> openProducers;
        ClientTransaction open;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            openConsumers = List.copyOf(consumers);
            openProducers = List.copyOf(producers);
            open = transaction;
            transaction = null;
        }

        // Consumers first: a blocked receive must come back before anything else is torn down.
        JMSException firstFailure = null;
        for (RelayMqMessageConsumer consumer : openConsumers) {
            try {
                consumer.close();
            } catch (JMSException e) {
                firstFailure = firstFailure == null ? e : firstFailure;
            }
        }
        for (RelayMqMessageProducer producer : openProducers) {
            producer.close();
        }

        if (open != null && !open.isResolved()) {
            // An unresolved transaction is rolled back, as closing a session must not commit.
            try {
                open.rollback();
            } catch (RuntimeException e) {
                // The connection may already be gone, in which case the broker rolls it back for us.
            }
        }

        // Whatever the application still held, handed back without a word against it. Releasing
        // rather than leaving the leases to lapse makes the messages available to another consumer
        // at once instead of a visibility timeout later, and costs them neither count: a session
        // closing is not a consumer reporting that a message is bad.
        //
        // A transacted session is left out, and that matters for more than tidiness. Its rollback
        // just above has already returned the same messages and has said why, so a release could
        // only arrive after they are back on the queue -- by which time another consumer may hold
        // one, and the broker checks that a message is in flight rather than whose flight it is in.
        // Releasing then would take a message away from a consumer that is working on it.
        List<RelayMqMessage> toRelease;
        synchronized (lock) {
            toRelease = transacted ? List.of() : List.copyOf(delivered);
            toRelease = toRelease.stream().filter(wire -> !listenerFailures.contains(wire)).toList();
            delivered.clear();
            listenerFailures.clear();
        }
        for (RelayMqMessage wire : toRelease) {
            try {
                client.release(wire);
            } catch (RuntimeException e) {
                // The connection may already be gone, in which case the broker returns the message
                // for us. Closing must not fail over work the broker will redo either way.
                LOG.log(Level.DEBUG, "releasing message {0} on close failed", wire.id(), e);
            }
        }
        connection.forget(this);

        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    boolean isClosed() {
        return closed;
    }

    // ----------------------------------------------------------------------------------------
    // Not supported by this provider
    // ----------------------------------------------------------------------------------------

    private static final String NO_TOPICS =
            "this broker stores point-to-point queues only; there is no topic store, no "
                    + "subscription state and no fan-out, so a topic cannot be emulated without "
                    + "losing the delivery guarantees the API promises";

    @Override
    public MapMessage createMapMessage() throws JMSException {
        throw JmsSupport.unsupported("MapMessage",
                "the wire format carries a body as bytes and properties as strings; use a "
                        + "BytesMessage, or put the entries in message properties");
    }

    @Override
    public ObjectMessage createObjectMessage() throws JMSException {
        throw JmsSupport.unsupported("ObjectMessage", OBJECT_MESSAGE_REASON);
    }

    @Override
    public ObjectMessage createObjectMessage(Serializable object) throws JMSException {
        throw JmsSupport.unsupported("ObjectMessage", OBJECT_MESSAGE_REASON);
    }

    private static final String OBJECT_MESSAGE_REASON =
            "it would require Java deserialisation of whatever a sender put on a queue, which is a "
                    + "remote code execution path; serialise to a BytesMessage instead";

    @Override
    public StreamMessage createStreamMessage() throws JMSException {
        throw JmsSupport.unsupported("StreamMessage",
                "use a BytesMessage, which this provider supports in full");
    }

    @Override
    public Topic createTopic(String topicName) throws JMSException {
        throw JmsSupport.unsupported("topics", NO_TOPICS);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(Topic topic, String name) throws JMSException {
        throw JmsSupport.unsupported("durable subscriptions", NO_TOPICS);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(
            Topic topic, String name, String selector, boolean noLocal) throws JMSException {
        throw JmsSupport.unsupported("durable subscriptions", NO_TOPICS);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String name) throws JMSException {
        throw JmsSupport.unsupported("shared subscriptions", NO_TOPICS);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String name, String selector)
            throws JMSException {
        throw JmsSupport.unsupported("shared subscriptions", NO_TOPICS);
    }

    @Override
    public MessageConsumer createDurableConsumer(Topic topic, String name) throws JMSException {
        throw JmsSupport.unsupported("durable subscriptions", NO_TOPICS);
    }

    @Override
    public MessageConsumer createDurableConsumer(
            Topic topic, String name, String selector, boolean noLocal) throws JMSException {
        throw JmsSupport.unsupported("durable subscriptions", NO_TOPICS);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name)
            throws JMSException {
        throw JmsSupport.unsupported("shared durable subscriptions", NO_TOPICS);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name, String selector)
            throws JMSException {
        throw JmsSupport.unsupported("shared durable subscriptions", NO_TOPICS);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue) throws JMSException {
        throw JmsSupport.unsupported("QueueBrowser", BROWSER_REASON);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue, String selector) throws JMSException {
        throw JmsSupport.unsupported("QueueBrowser", BROWSER_REASON);
    }

    private static final String BROWSER_REASON =
            "the protocol has no command that reads a message without leasing it, so browsing "
                    + "would take messages away from real consumers";

    @Override
    public TemporaryQueue createTemporaryQueue() throws JMSException {
        throw JmsSupport.unsupported("temporary queues",
                "the broker has no notion of a queue whose life is tied to a connection; define a "
                        + "queue and delete it when you are done with it");
    }

    @Override
    public TemporaryTopic createTemporaryTopic() throws JMSException {
        throw JmsSupport.unsupported("temporary topics", NO_TOPICS);
    }

    @Override
    public void unsubscribe(String name) throws JMSException {
        throw JmsSupport.unsupported("durable subscriptions", NO_TOPICS);
    }

    @Override
    public MessageListener getMessageListener() throws JMSException {
        // A session-wide listener belongs to the application-server facilities this provider
        // does not implement; there is nothing to return rather than an error.
        return null;
    }

    @Override
    public void setMessageListener(MessageListener listener) throws JMSException {
        throw JmsSupport.unsupported("a session message listener",
                "this is part of the application server facilities; set the listener on a "
                        + "consumer instead");
    }

    @Override
    public void run() {
        throw new UnsupportedOperationException(
                "Session.run() is part of the application server facilities, which this provider "
                        + "does not implement");
    }

    @Override
    public String toString() {
        return "RelayMqSession[transacted=" + transacted + ", ackMode=" + acknowledgeMode
                + ", closed=" + closed + "]";
    }
}
