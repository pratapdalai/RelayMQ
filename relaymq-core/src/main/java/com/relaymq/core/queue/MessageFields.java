package com.relaymq.core.queue;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.selector.PropertyResolver;

import java.util.Objects;

/**
 * A stored message, as a selector reads it.
 *
 * <p>A selector names properties, and it may also name the message header fields the specification
 * lists. Most of those the broker keeps itself rather than as properties -- a message's priority is a
 * column, not a property -- so an identifier is answered from the message first and from its
 * properties only if it is not one of them.
 *
 * <h2>Which header fields are here, and which are not</h2>
 *
 * <p>The six below are broker state. {@code JMSCorrelationID} and {@code JMSType} are deliberately
 * absent: the JMS layer stores those as properties under exactly those names, so they resolve as
 * ordinary properties with nothing special needed. Adding them here as well would be a second answer
 * to the same question.
 *
 * <p>{@code JMSDeliveryMode} is answered from {@link Message#persistent()} rather than from the
 * property the JMS layer also writes. The broker's own flag is the authority -- it is what actually
 * decides whether the message was logged -- and this way a message from a native or AMQP producer
 * answers {@code JMSDeliveryMode = 'PERSISTENT'} too, instead of only one from a JMS producer.
 *
 * <h2>A message that has not got an id yet</h2>
 *
 * <p>A topic subscription's selector is evaluated when a publication is routed, which is before any
 * copy of it has been given an id -- and there is no single id to give it, because a publication to
 * five subscriptions becomes five messages with five ids. So {@link Message#UNASSIGNED_ID} resolves
 * {@code JMSMessageID} as <em>absent</em>, which makes a comparison on it unknown and selects
 * nothing, rather than answering with an id that is not any message's.
 */
public record MessageFields(Message message) implements PropertyResolver {

    /** The prefix JMS requires of every message id. */
    public static final String MESSAGE_ID_PREFIX = "ID:";

    public static final String PRIORITY = "JMSPriority";
    public static final String TIMESTAMP = "JMSTimestamp";
    public static final String EXPIRATION = "JMSExpiration";
    public static final String DELIVERY_MODE = "JMSDeliveryMode";
    public static final String REDELIVERED = "JMSRedelivered";
    public static final String MESSAGE_ID = "JMSMessageID";

    public static final String PERSISTENT = "PERSISTENT";
    public static final String NON_PERSISTENT = "NON_PERSISTENT";

    public MessageFields {
        Objects.requireNonNull(message, "message");
    }

    public static MessageFields of(Message message) {
        return new MessageFields(message);
    }

    @Override
    public PropertyValue resolve(String identifier) {
        return switch (identifier) {
            case PRIORITY -> PropertyValue.of((int) message.priority());
            case TIMESTAMP -> PropertyValue.of(message.enqueueTime());
            // Zero for a message that never expires, which is both this broker's sentinel and what
            // JMSExpiration means when there is no expiry, so the two agree without translation.
            case EXPIRATION -> PropertyValue.of(message.expiryTime());
            case DELIVERY_MODE -> PropertyValue.of(message.persistent() ? PERSISTENT : NON_PERSISTENT);
            case REDELIVERED -> PropertyValue.of(message.isRedelivered());
            // Absent, not "ID:0": see the class javadoc. Routing a publication asks this of a
            // message that has no id yet, and an id nothing has is worse than no answer.
            case MESSAGE_ID -> message.id() == Message.UNASSIGNED_ID
                    ? null
                    : PropertyValue.of(MESSAGE_ID_PREFIX + message.id());
            default -> message.properties().get(identifier);
        };
    }
}
