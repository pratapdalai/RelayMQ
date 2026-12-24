package com.infymq.jms;

import com.infymq.client.InfyMqMessage;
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
    static AbstractJmsMessage fromWire(InfyMqMessage wire) throws JMSException {
        String bodyType = wire.property(AbstractJmsMessage.PROPERTY_BODY_TYPE)
                .orElse(AbstractJmsMessage.BODY_TYPE_BYTES);

        AbstractJmsMessage message;
        if (AbstractJmsMessage.BODY_TYPE_TEXT.equals(bodyType)) {
            InfyMqTextMessage text = new InfyMqTextMessage();
            text.readWireBody(wire.body());
            message = text;
        } else {
            InfyMqBytesMessage bytes = new InfyMqBytesMessage();
            bytes.readWireBody(wire.body());
            message = bytes;
        }

        message.readWireProperties(wire.properties());
        message.setJMSMessageID(messageId(wire.id()));
        message.setJMSDestination(new InfyMqQueue(wire.queue()));
        message.setJMSPriority(wire.priority());
        message.setJMSTimestamp(wire.enqueueTime().toEpochMilli());
        message.setJMSExpiration(wire.expiryTime().map(Instant::toEpochMilli).orElse(0L));
        message.setJMSRedelivered(wire.isRedelivered());
        message.markReadOnly();
        return message;
    }
}
