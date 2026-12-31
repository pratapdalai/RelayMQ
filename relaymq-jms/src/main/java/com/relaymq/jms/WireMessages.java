package com.relaymq.jms;

import com.relaymq.api.topic.TopicFilter;
import com.relaymq.client.RelayMqMessage;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;

import java.time.Instant;

/** Translation between a broker message and a JMS message. */
final class WireMessages {

    /** The prefix the specification requires of every message id. */
    static final String ID_PREFIX = "ID:";

    private WireMessages() {
    }

    static String messageId(long brokerId) {
        return ID_PREFIX + brokerId;
    }

    /**
     * An id for a message that was published rather than put.
     *
     * <p>A publication becomes one stored message per subscription, each with a broker id of its
     * own, so there is no stored id to borrow. The specification still requires the sent message to
     * carry a unique id, and this is it: unique, and visibly not a broker id, so nobody tries to
     * look the message up by it.
     */
    static String publicationId() {
        return ID_PREFIX + "pub-" + java.util.UUID.randomUUID();
    }

    /**
     * Rebuilds a JMS message from one the broker delivered.
     *
     * <p>The body type marker decides the class, so a {@code TextMessage} that was sent arrives as a
     * {@code TextMessage}. A message from something other than this provider carries no marker; it
     * becomes a {@code BytesMessage}, which is the reading that loses nothing.
     *
     * <p>Nothing a message carries may make this fail. Its properties are whatever somebody allowed to
     * put to the queue chose to write, and the one it would fail is the consumer.
     */
    static AbstractJmsMessage fromWire(RelayMqMessage wire) throws JMSException {
        String bodyType = wire.propertyText(AbstractJmsMessage.PROPERTY_BODY_TYPE)
                .orElse(AbstractJmsMessage.BODY_TYPE_BYTES);

        AbstractJmsMessage message;
        if (AbstractJmsMessage.BODY_TYPE_TEXT.equals(bodyType)) {
            RelayMqTextMessage text = new RelayMqTextMessage();
            text.readWireBody(wire.body());
            message = text;
        } else {
            RelayMqBytesMessage bytes = new RelayMqBytesMessage();
            bytes.readWireBody(wire.body());
            message = bytes;
        }

        message.readWireProperties(wire.properties());
        message.setJMSMessageID(messageId(wire.id()));
        message.setJMSDestination(destinationOf(wire));
        message.setJMSPriority(wire.priority());
        message.setJMSTimestamp(wire.enqueueTime().toEpochMilli());
        message.setJMSExpiration(wire.expiryTime().map(Instant::toEpochMilli).orElse(0L));
        message.setJMSRedelivered(wire.isRedelivered());
        message.markReadOnly();
        return message;
    }

    /**
     * Where a delivered message says it came from.
     *
     * <p>A message delivered through a subscription came from a <em>topic</em>, and the queue it was
     * taken off is the subscription's backing store -- an implementation detail the application has
     * no business seeing, and useless to it besides: a subscriber to {@code orders/#} needs to know
     * which topic the message was actually published to, and the queue name would tell it only its
     * own subscription's name. The broker records the topic on each copy for exactly this.
     *
     * <p>Falls back to the queue when the property is not there, which is any message that was put
     * rather than published, or names no topic, which only a sender can have written.
     */
    private static Destination destinationOf(RelayMqMessage wire) {
        return wire.propertyText(TOPIC_PROPERTY)
                .filter(TopicFilter::isValid)
                .<Destination>map(RelayMqTopic::new)
                .orElseGet(() -> new RelayMqQueue(wire.queue()));
    }

    /** The property the broker records the published topic under; see Subscription. */
    private static final String TOPIC_PROPERTY = "RELAYMQ_Topic";
}
