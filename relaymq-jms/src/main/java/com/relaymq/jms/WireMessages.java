package com.relaymq.jms;

import com.relaymq.client.RelayMqMessage;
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
     * Rebuilds a JMS message from one the broker delivered.
     *
     * <p>The body type marker decides the class, so a {@code TextMessage} that was sent arrives as a
     * {@code TextMessage}. A message from something other than this provider carries no marker; it
     * becomes a {@code BytesMessage}, which is the reading that loses nothing.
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
        message.setJMSDestination(new RelayMqQueue(wire.queue()));
        message.setJMSPriority(wire.priority());
        message.setJMSTimestamp(wire.enqueueTime().toEpochMilli());
        message.setJMSExpiration(wire.expiryTime().map(Instant::toEpochMilli).orElse(0L));
        message.setJMSRedelivered(wire.isRedelivered());
        message.markReadOnly();
        return message;
    }
}
