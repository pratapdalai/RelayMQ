package com.relaymq.jms;

import com.relaymq.client.PutOptions;
import jakarta.jms.BytesMessage;
import jakarta.jms.CompletionListener;
import jakarta.jms.DeliveryMode;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.QueueSender;
import jakarta.jms.TextMessage;

import java.time.Duration;
import java.util.Enumeration;

/**
 * Sends messages to one queue, or to a queue named at each send.
 *
 * <h2>Delivery mode</h2>
 *
 * <p>JMS lets a sender choose persistence per message; RelayMQ decides it per queue, when the queue
 * is defined. The two are reconciled honestly rather than quietly:
 *
 * <ul>
 *   <li>{@code NON_PERSISTENT} to a persistent queue is accepted. The message is stored more
 *       durably than asked for, which the specification permits and no application can be harmed by.
 *   <li>{@code PERSISTENT} to a non-persistent queue is refused. Accepting it would mean losing
 *       messages on a broker restart that the sender was told would survive one, which is the
 *       single failure a queue manager must not have.
 * </ul>
 */
final class RelayMqMessageProducer implements MessageProducer, QueueSender,
        jakarta.jms.TopicPublisher {

    private final RelayMqSession session;
    private final Destination destination;
    private final String fixedQueue;

    private boolean disableMessageId;
    private boolean disableTimestamp;
    private int deliveryMode = DeliveryMode.PERSISTENT;
    private int priority = Message.DEFAULT_PRIORITY;
    private long timeToLive = Message.DEFAULT_TIME_TO_LIVE;
    private boolean closed;

    RelayMqMessageProducer(RelayMqSession session, Destination destination) throws JMSException {
        this.session = session;
        this.destination = destination;
        // A producer with no destination names one at each send; both forms are legal.
        this.fixedQueue = destination == null ? null : JmsSupport.destinationNameOf(destination);
    }

    private void ensureOpen() throws JMSException {
        if (closed) {
            throw JmsSupport.illegalState("this producer is closed");
        }
        session.ensureOpen();
    }

    // ----------------------------------------------------------------------------------------
    // Sending
    // ----------------------------------------------------------------------------------------

    @Override
    public void send(Message message) throws JMSException {
        send(destination, message, deliveryMode, priority, timeToLive);
    }

    @Override
    public void send(Message message, int deliveryMode, int priority, long timeToLive)
            throws JMSException {
        send(destination, message, deliveryMode, priority, timeToLive);
    }

    @Override
    public void send(Destination target, Message message) throws JMSException {
        send(target, message, deliveryMode, priority, timeToLive);
    }

    @Override
    public jakarta.jms.Topic getTopic() throws JMSException {
        ensureOpen();
        return destination instanceof jakarta.jms.Topic topic ? topic : null;
    }

    @Override
    public void publish(Message message) throws JMSException {
        send(message);
    }

    @Override
    public void publish(Message message, int deliveryMode, int priority, long timeToLive)
            throws JMSException {
        send(message, deliveryMode, priority, timeToLive);
    }

    @Override
    public void publish(jakarta.jms.Topic topic, Message message) throws JMSException {
        send(topic, message);
    }

    @Override
    public void publish(jakarta.jms.Topic topic, Message message, int deliveryMode, int priority,
                        long timeToLive) throws JMSException {
        send(topic, message, deliveryMode, priority, timeToLive);
    }

    @Override
    public void send(Queue queue, Message message) throws JMSException {
        send((Destination) queue, message);
    }

    @Override
    public void send(Queue queue, Message message, int deliveryMode, int priority, long timeToLive)
            throws JMSException {
        send((Destination) queue, message, deliveryMode, priority, timeToLive);
    }

    @Override
    public void send(Destination target, Message message,
                     int deliveryMode, int priority, long timeToLive) throws JMSException {
        ensureOpen();
        if (message == null) {
            throw new jakarta.jms.MessageFormatException("cannot send a null message");
        }
        if (target == null) {
            throw new jakarta.jms.InvalidDestinationException(
                    "this producer has no destination, so each send must name one");
        }
        if (fixedQueue != null && !fixedQueue.equals(JmsSupport.destinationNameOf(target))) {
            throw new JMSException(
                    "this producer was created for '" + fixedQueue
                            + "' and cannot send to '" + JmsSupport.destinationNameOf(target) + "'");
        }
        if (priority < PutOptions.MIN_PRIORITY || priority > PutOptions.MAX_PRIORITY) {
            throw new JMSException("priority must be 0..9, got " + priority);
        }
        if (timeToLive < 0) {
            throw new JMSException("time to live must not be negative, got " + timeToLive);
        }

        boolean publishing = target instanceof jakarta.jms.Topic;
        String queue = JmsSupport.destinationNameOf(target);
        if (!publishing) {
            requireDurableEnough(queue, deliveryMode);
        }

        AbstractJmsMessage outgoing = coerce(message);
        long now = System.currentTimeMillis();

        // The specification makes these the provider's to set, and to set on the caller's message.
        outgoing.setJMSDestination(target);
        outgoing.setJMSDeliveryMode(deliveryMode);
        outgoing.setJMSPriority(priority);
        outgoing.setJMSTimestamp(disableTimestamp ? 0L : now);
        // No later than there is. The broker stops at the same moment; see Deadline there.
        outgoing.setJMSExpiration(timeToLive == 0 ? 0L
                : timeToLive > Long.MAX_VALUE - now ? Long.MAX_VALUE : now + timeToLive);

        PutOptions base = PutOptions.defaults()
                .withPriority(priority)
                .withProperties(outgoing.wireProperties());
        PutOptions options = timeToLive > 0
                ? base.withTimeToLive(Duration.ofMillis(timeToLive))
                : base;

        byte[] body = outgoing.wireBody();
        String messageId;
        if (publishing) {
            if (session.getTransacted()) {
                var transaction = session.currentTransaction();
                JmsSupport.translating(() -> transaction.publish(queue, body, options));
            } else {
                PutOptions sending = options;
                JmsSupport.translating(() -> session.client().publish(queue, body, sending));
            }
            // A publication becomes one message per subscription, each with its own broker id, so
            // there is no single stored id to report. The specification requires the sent message to
            // carry a unique id all the same, so the provider assigns one. A subscriber therefore
            // sees its own copy's id rather than this one, which is the only coherent answer when
            // one send becomes five stored messages -- and is why applications correlate on
            // JMSCorrelationID.
            messageId = WireMessages.publicationId();
        } else {
            long id = session.getTransacted()
                    ? putInTransaction(queue, body, options)
                    : JmsSupport.translating(() -> session.client().put(queue, body, options));
            messageId = WireMessages.messageId(id);
        }
        outgoing.setJMSMessageID(messageId);
        if (outgoing != message) {
            // A foreign message was copied, so give the caller back the headers we assigned.
            message.setJMSDestination(target);
            message.setJMSDeliveryMode(deliveryMode);
            message.setJMSPriority(priority);
            message.setJMSTimestamp(outgoing.getJMSTimestamp());
            message.setJMSExpiration(outgoing.getJMSExpiration());
            message.setJMSMessageID(messageId);
        }
    }

    private long putInTransaction(String queue, byte[] body, PutOptions options)
            throws JMSException {
        var transaction = session.currentTransaction();
        return JmsSupport.translating(() -> transaction.put(queue, body, options));
    }

    /**
     * Refuses a persistent send to a queue that will not keep the message across a restart.
     *
     * <p>The answer is cached per connection: a queue's persistence is fixed when it is defined, so
     * asking the broker once is enough and a send does not pay for a second round trip.
     */
    private void requireDurableEnough(String queue, int deliveryMode) throws JMSException {
        if (deliveryMode != DeliveryMode.PERSISTENT) {
            return;
        }
        if (!session.connection().isQueuePersistent(queue)) {
            throw new JMSException(
                    "queue '" + queue + "' was defined as non-persistent, so a PERSISTENT send "
                            + "cannot be honoured; define the queue as persistent, or send "
                            + "NON_PERSISTENT if losing these messages on a restart is acceptable",
                    JmsSupport.CODE_DURABILITY);
        }
    }

    /**
     * Returns the message as one this provider can put on the wire.
     *
     * <p>A message this provider made is used as it is. A message from another provider is copied,
     * which the specification requires a provider to support, as long as its body is one of the two
     * kinds this provider carries.
     */
    private AbstractJmsMessage coerce(Message message) throws JMSException {
        if (message instanceof AbstractJmsMessage mine) {
            return mine;
        }
        AbstractJmsMessage copy = copyBody(message);
        copy.setJMSCorrelationID(message.getJMSCorrelationID());
        copy.setJMSReplyTo(message.getJMSReplyTo());
        copy.setJMSType(message.getJMSType());
        Enumeration<?> names = message.getPropertyNames();
        while (names.hasMoreElements()) {
            String name = (String) names.nextElement();
            copy.setObjectProperty(name, message.getObjectProperty(name));
        }
        return copy;
    }

    private AbstractJmsMessage copyBody(Message message) throws JMSException {
        switch (message) {
            case TextMessage text -> {
                return new RelayMqTextMessage(text.getText());
            }
            case BytesMessage bytes -> {
                bytes.reset();
                byte[] body = new byte[(int) bytes.getBodyLength()];
                bytes.readBytes(body);
                RelayMqBytesMessage copy = new RelayMqBytesMessage();
                copy.writeBytes(body);
                return copy;
            }
            default -> throw JmsSupport.unsupported(
                    "sending a " + message.getClass().getName() + " from another provider",
                    "this provider carries text and byte bodies; convert the message to a "
                            + "TextMessage or BytesMessage first");
        }
    }

    // ----------------------------------------------------------------------------------------
    // Settings
    // ----------------------------------------------------------------------------------------

    @Override
    public Destination getDestination() {
        return destination;
    }

    @Override
    public Queue getQueue() throws JMSException {
        if (destination == null) {
            return null;
        }
        if (destination instanceof Queue queue) {
            return queue;
        }
        throw new jakarta.jms.InvalidDestinationException(
                "this producer's destination is not a queue");
    }

    /**
     * Noted, but not acted on: the broker assigns every message an id, which is what makes a
     * message addressable in its log, so there is nothing to disable.
     */
    @Override
    public void setDisableMessageID(boolean value) {
        this.disableMessageId = value;
    }

    @Override
    public boolean getDisableMessageID() {
        return disableMessageId;
    }

    @Override
    public void setDisableMessageTimestamp(boolean value) {
        this.disableTimestamp = value;
    }

    @Override
    public boolean getDisableMessageTimestamp() {
        return disableTimestamp;
    }

    @Override
    public void setDeliveryMode(int deliveryMode) throws JMSException {
        if (deliveryMode != DeliveryMode.PERSISTENT && deliveryMode != DeliveryMode.NON_PERSISTENT) {
            throw new JMSException("delivery mode must be PERSISTENT or NON_PERSISTENT, got "
                    + deliveryMode);
        }
        this.deliveryMode = deliveryMode;
    }

    @Override
    public int getDeliveryMode() {
        return deliveryMode;
    }

    @Override
    public void setPriority(int priority) throws JMSException {
        if (priority < PutOptions.MIN_PRIORITY || priority > PutOptions.MAX_PRIORITY) {
            throw new JMSException("priority must be 0..9, got " + priority);
        }
        this.priority = priority;
    }

    @Override
    public int getPriority() {
        return priority;
    }

    @Override
    public void setTimeToLive(long timeToLive) throws JMSException {
        if (timeToLive < 0) {
            throw new JMSException("time to live must not be negative, got " + timeToLive);
        }
        this.timeToLive = timeToLive;
    }

    @Override
    public long getTimeToLive() {
        return timeToLive;
    }

    @Override
    public void setDeliveryDelay(long deliveryDelay) throws JMSException {
        if (deliveryDelay != 0) {
            throw JmsSupport.unsupported("delivery delay",
                    "the broker makes a message available as soon as it is logged and has no "
                            + "scheduled delivery; hold the send instead");
        }
    }

    @Override
    public long getDeliveryDelay() {
        return 0;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        session.forget(this);
    }

    // ----------------------------------------------------------------------------------------
    // Not supported by this provider
    // ----------------------------------------------------------------------------------------

    private static final String NO_ASYNC_SEND =
            "an asynchronous send has to report its outcome on a provider thread after the call "
                    + "returns; this provider sends on the caller's thread and reports the outcome "
                    + "by returning or throwing, so use the synchronous send";

    @Override
    public void send(Message message, CompletionListener listener) throws JMSException {
        throw JmsSupport.unsupported("asynchronous send", NO_ASYNC_SEND);
    }

    @Override
    public void send(Message message, int deliveryMode, int priority, long timeToLive,
                     CompletionListener listener) throws JMSException {
        throw JmsSupport.unsupported("asynchronous send", NO_ASYNC_SEND);
    }

    @Override
    public void send(Destination target, Message message, CompletionListener listener)
            throws JMSException {
        throw JmsSupport.unsupported("asynchronous send", NO_ASYNC_SEND);
    }

    @Override
    public void send(Destination target, Message message, int deliveryMode, int priority,
                     long timeToLive, CompletionListener listener) throws JMSException {
        throw JmsSupport.unsupported("asynchronous send", NO_ASYNC_SEND);
    }

    @Override
    public String toString() {
        return "RelayMqMessageProducer[queue=" + fixedQueue + ", mode=" + deliveryMode
                + ", priority=" + priority + ", ttl=" + timeToLive + "]";
    }
}
