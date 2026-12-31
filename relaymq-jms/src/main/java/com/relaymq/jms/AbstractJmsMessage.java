package com.relaymq.jms;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.topic.TopicFilter;

import jakarta.jms.Destination;
import jakarta.jms.InvalidDestinationException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageFormatException;
import jakarta.jms.MessageNotWriteableException;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The JMS headers and properties every message has, over RelayMQ's property map.
 *
 * <h2>Typed properties</h2>
 *
 * <p>A JMS property's type is RelayMQ's property type: {@code setIntProperty} stores an
 * {@link com.relaymq.api.PropertyValue.IntValue} and it is an int all the way to the log. Reading
 * follows the conversion table in the Jakarta Messaging specification — an {@code int} reads back as
 * an {@code int}, a {@code long}, a {@code float}, a {@code double} or a {@code String}, and not as
 * a {@code boolean} or a {@code short}.
 *
 * <p>Properties were text here until message selectors arrived, converted on the way in and parsed
 * on the way out. That was invisible to a client reading its own messages back and wrong the moment
 * the broker had to read them: a selector is evaluated against the stored value, and the
 * specification requires {@code setStringProperty("n", "2")} with selector {@code n > 1} to be
 * false. With the type dropped, that message was indistinguishable from one carrying an int.
 *
 * <h2>Write state</h2>
 *
 * <p>A received message is read-only, as the specification requires, until {@link #clearBody} is
 * called. Enforcing that catches the common mistake of modifying a consumed message and expecting
 * the change to mean something.
 */
abstract class AbstractJmsMessage implements Message {

    /** Marks which JMS body type a message carries, so a consumer can rebuild the right class. */
    static final String PROPERTY_BODY_TYPE = "RELAYMQ_JMS_BodyType";
    static final String BODY_TYPE_TEXT = "text";
    static final String BODY_TYPE_BYTES = "bytes";

    /**
     * The topic to reply to, when it is a topic.
     *
     * <p>Not {@code JMSReplyTo} with a mark beside it. Every release up to 0.3.4 reads that property as
     * the name of a queue and would not know the mark, so it would send its answer to whatever queue
     * had the topic's name. Under a name of its own it finds no reply-to, as it always has.
     */
    static final String PROPERTY_REPLY_TO_TOPIC = "RELAYMQ_JMS_ReplyToTopic";

    private static final String HEADER_CORRELATION_ID = "JMSCorrelationID";
    private static final String HEADER_REPLY_TO = "JMSReplyTo";
    private static final String HEADER_TYPE = "JMSType";
    private static final String HEADER_DELIVERY_MODE = "JMSDeliveryMode";

    /** Lets a consumed message acknowledge itself, which is what CLIENT_ACKNOWLEDGE needs. */
    @FunctionalInterface
    interface Acknowledger {
        void acknowledge() throws JMSException;
    }

    private final Map<String, PropertyValue> properties = new LinkedHashMap<>();

    private String messageId;
    private long timestamp;
    private String correlationId;
    private Destination replyTo;
    private Destination destination;
    private int deliveryMode = DEFAULT_DELIVERY_MODE;
    private boolean redelivered;
    private String type;
    private long expiration;
    private long deliveryTime;
    private int priority = DEFAULT_PRIORITY;

    private boolean readOnlyProperties;
    private boolean readOnlyBody;
    private Acknowledger acknowledger = () -> { };

    // ----------------------------------------------------------------------------------------
    // Headers
    // ----------------------------------------------------------------------------------------

    @Override
    public String getJMSMessageID() {
        return messageId;
    }

    @Override
    public void setJMSMessageID(String id) {
        this.messageId = id;
    }

    @Override
    public long getJMSTimestamp() {
        return timestamp;
    }

    @Override
    public void setJMSTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public byte[] getJMSCorrelationIDAsBytes() {
        return correlationId == null ? null : correlationId.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void setJMSCorrelationIDAsBytes(byte[] value) {
        this.correlationId = value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    @Override
    public void setJMSCorrelationID(String correlationId) {
        this.correlationId = correlationId;
    }

    @Override
    public String getJMSCorrelationID() {
        return correlationId;
    }

    @Override
    public Destination getJMSReplyTo() {
        return replyTo;
    }

    @Override
    public void setJMSReplyTo(Destination replyTo) {
        this.replyTo = replyTo;
    }

    @Override
    public Destination getJMSDestination() {
        return destination;
    }

    @Override
    public void setJMSDestination(Destination destination) {
        this.destination = destination;
    }

    @Override
    public int getJMSDeliveryMode() {
        return deliveryMode;
    }

    @Override
    public void setJMSDeliveryMode(int deliveryMode) {
        this.deliveryMode = deliveryMode;
    }

    @Override
    public boolean getJMSRedelivered() {
        return redelivered;
    }

    @Override
    public void setJMSRedelivered(boolean redelivered) {
        this.redelivered = redelivered;
    }

    @Override
    public String getJMSType() {
        return type;
    }

    @Override
    public void setJMSType(String type) {
        this.type = type;
    }

    @Override
    public long getJMSExpiration() {
        return expiration;
    }

    @Override
    public void setJMSExpiration(long expiration) {
        this.expiration = expiration;
    }

    @Override
    public long getJMSDeliveryTime() {
        return deliveryTime;
    }

    @Override
    public void setJMSDeliveryTime(long deliveryTime) {
        this.deliveryTime = deliveryTime;
    }

    @Override
    public int getJMSPriority() {
        return priority;
    }

    @Override
    public void setJMSPriority(int priority) {
        this.priority = priority;
    }

    // ----------------------------------------------------------------------------------------
    // Properties
    // ----------------------------------------------------------------------------------------

    @Override
    public void clearProperties() {
        properties.clear();
        readOnlyProperties = false;
    }

    @Override
    public boolean propertyExists(String name) {
        return properties.containsKey(name);
    }

    @Override
    public boolean getBooleanProperty(String name) {
        PropertyValue value = properties.get(name);
        // An absent property reads as Boolean.valueOf(null), which the specification says is false.
        return switch (value) {
            case null -> false;
            case PropertyValue.BooleanValue v -> v.value();
            case PropertyValue.StringValue v -> Boolean.parseBoolean(v.value());
            default -> false;
        };
    }

    @Override
    public byte getByteProperty(String name) throws JMSException {
        PropertyValue value = requireProperty(name);
        if (value instanceof PropertyValue.ByteValue v) {
            return v.value();
        }
        return (byte) parseNumber(name, value, Byte.MIN_VALUE, Byte.MAX_VALUE);
    }

    @Override
    public short getShortProperty(String name) throws JMSException {
        PropertyValue value = requireProperty(name);
        return switch (value) {
            case PropertyValue.ByteValue v -> v.value();
            case PropertyValue.ShortValue v -> v.value();
            default -> (short) parseNumber(name, value, Short.MIN_VALUE, Short.MAX_VALUE);
        };
    }

    @Override
    public int getIntProperty(String name) throws JMSException {
        PropertyValue value = requireProperty(name);
        return switch (value) {
            case PropertyValue.ByteValue v -> v.value();
            case PropertyValue.ShortValue v -> v.value();
            case PropertyValue.IntValue v -> v.value();
            default -> (int) parseNumber(name, value, Integer.MIN_VALUE, Integer.MAX_VALUE);
        };
    }

    @Override
    public long getLongProperty(String name) throws JMSException {
        PropertyValue value = requireProperty(name);
        return switch (value) {
            case PropertyValue.ByteValue v -> v.value();
            case PropertyValue.ShortValue v -> v.value();
            case PropertyValue.IntValue v -> v.value();
            case PropertyValue.LongValue v -> v.value();
            default -> parseNumber(name, value, Long.MIN_VALUE, Long.MAX_VALUE);
        };
    }

    @Override
    public float getFloatProperty(String name) throws JMSException {
        PropertyValue value = requireProperty(name);
        if (value instanceof PropertyValue.FloatValue v) {
            return v.value();
        }
        String text = requireText(name, value, "a float");
        try {
            return Float.parseFloat(text);
        } catch (NumberFormatException e) {
            throw new MessageFormatException("property " + name + " is not a float: " + text);
        }
    }

    @Override
    public double getDoubleProperty(String name) throws JMSException {
        PropertyValue value = requireProperty(name);
        return switch (value) {
            case PropertyValue.FloatValue v -> v.value();
            case PropertyValue.DoubleValue v -> v.value();
            default -> {
                String text = requireText(name, value, "a double");
                try {
                    yield Double.parseDouble(text);
                } catch (NumberFormatException e) {
                    throw new MessageFormatException(
                            "property " + name + " is not a double: " + text);
                }
            }
        };
    }

    @Override
    public String getStringProperty(String name) {
        PropertyValue value = properties.get(name);
        // Every type converts to String, which is the one row of the table with no exceptions.
        return value == null ? null : value.text();
    }

    @Override
    public Object getObjectProperty(String name) {
        PropertyValue value = properties.get(name);
        return value == null ? null : value.boxed();
    }

    @Override
    public Enumeration<?> getPropertyNames() {
        return Collections.enumeration(Map.copyOf(properties).keySet());
    }

    @Override
    public void setBooleanProperty(String name, boolean value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setByteProperty(String name, byte value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setShortProperty(String name, short value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setIntProperty(String name, int value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setLongProperty(String name, long value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setFloatProperty(String name, float value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setDoubleProperty(String name, double value) throws JMSException {
        setProperty(name, PropertyValue.of(value));
    }

    @Override
    public void setStringProperty(String name, String value) throws JMSException {
        setProperty(name, value == null ? null : PropertyValue.of(value));
    }

    @Override
    public void setObjectProperty(String name, Object value) throws JMSException {
        if (value == null) {
            setProperty(name, null);
            return;
        }
        try {
            setProperty(name, PropertyValue.ofObject(value));
        } catch (IllegalArgumentException e) {
            throw new MessageFormatException(e.getMessage());
        }
    }

    /** Stores one property, or removes it when the value is null, as the specification requires. */
    private void setProperty(String name, PropertyValue value) throws JMSException {
        if (readOnlyProperties) {
            throw new MessageNotWriteableException(
                    "this message was received, so its properties are read-only until clearProperties()");
        }
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("a property name is required");
        }
        if (value == null) {
            properties.remove(name);
        } else {
            properties.put(name, value);
        }
    }

    private PropertyValue requireProperty(String name) throws JMSException {
        PropertyValue value = properties.get(name);
        if (value == null) {
            throw new MessageFormatException("no property named " + name);
        }
        return value;
    }

    /**
     * The text of a property that must be read as text, because the conversion asked for is one the
     * specification allows only from a string.
     *
     * <p>This is where a type mismatch is refused. {@code getIntProperty} on a property set with
     * {@code setLongProperty} comes through here and fails, which is the behaviour a client depends
     * on to know what it was sent -- and what was impossible while the broker stored only text.
     */
    private String requireText(String name, PropertyValue value, String wanted) throws JMSException {
        if (value instanceof PropertyValue.StringValue text) {
            return text.value();
        }
        throw new MessageFormatException("property " + name + " is " + value.type()
                + " and cannot be read as " + wanted);
    }

    private long parseNumber(String name, PropertyValue value, long min, long max)
            throws JMSException {
        String text = requireText(name, value, "an integer");
        long parsed;
        try {
            parsed = Long.parseLong(text.trim());
        } catch (NumberFormatException e) {
            throw new MessageFormatException("property " + name + " is not an integer: " + text);
        }
        if (parsed < min || parsed > max) {
            throw new MessageFormatException("property " + name + " is " + parsed
                    + ", outside the range " + min + ".." + max);
        }
        return parsed;
    }

    // ----------------------------------------------------------------------------------------
    // Acknowledgement and body
    // ----------------------------------------------------------------------------------------

    @Override
    public void acknowledge() throws JMSException {
        acknowledger.acknowledge();
    }

    void setAcknowledger(Acknowledger acknowledger) {
        this.acknowledger = acknowledger;
    }

    @Override
    public abstract void clearBody() throws JMSException;

    @Override
    public <T> T getBody(Class<T> type) throws JMSException {
        if (!isBodyAssignableTo(type)) {
            throw new MessageFormatException("this message's body is not a " + type.getName());
        }
        return type.cast(bodyAsObject());
    }

    abstract Object bodyAsObject() throws JMSException;

    // ----------------------------------------------------------------------------------------
    // Internal plumbing between the message and the session
    // ----------------------------------------------------------------------------------------

    /**
     * The properties as RelayMQ carries them, body-type marker included.
     *
     * @throws InvalidDestinationException if the reply-to is nothing a receiver could reply to
     */
    Map<String, PropertyValue> wireProperties() throws JMSException {
        Map<String, PropertyValue> wire = new LinkedHashMap<>(properties);
        wire.put(PROPERTY_BODY_TYPE, PropertyValue.of(bodyType()));
        wire.put(HEADER_DELIVERY_MODE, PropertyValue.of(deliveryMode));
        if (correlationId != null) {
            wire.put(HEADER_CORRELATION_ID, PropertyValue.of(correlationId));
        }
        if (type != null) {
            wire.put(HEADER_TYPE, PropertyValue.of(type));
        }
        putReplyTo(wire);
        return wire;
    }

    /**
     * Refuses what the receiver would have to ignore. A request whose reply-to was dropped on the way
     * is one its sender waits for an answer to, and nobody can tell it why none comes.
     */
    private void putReplyTo(Map<String, PropertyValue> wire) throws JMSException {
        switch (replyTo) {
            case null -> { }
            case jakarta.jms.Queue queue -> {
                String name = queue.getQueueName();
                if (name == null || name.isBlank()) {
                    throw unusableReplyTo("it is a queue without a name");
                }
                wire.put(HEADER_REPLY_TO, PropertyValue.of(name));
            }
            case jakarta.jms.Topic topic -> {
                String name = topic.getTopicName();
                if (!namesOneTopic(name)) {
                    throw unusableReplyTo("'" + name + "' does not name one topic");
                }
                wire.put(PROPERTY_REPLY_TO_TOPIC, PropertyValue.of(name));
            }
            default -> throw unusableReplyTo(
                    replyTo.getClass().getName() + " is neither a queue nor a topic");
        }
    }

    /**
     * Whether a reply could be published to this. A {@code Topic} may also be what a consumer asks
     * for, and nothing can be published to a wildcard.
     */
    private static boolean namesOneTopic(String name) {
        return TopicFilter.isValid(name) && TopicFilter.parse(name).isExact();
    }

    private static InvalidDestinationException unusableReplyTo(String why) {
        return new InvalidDestinationException(
                "this message's JMSReplyTo cannot be sent: " + why, JmsSupport.CODE_UNSUPPORTED);
    }

    /** Restores headers that travelled as properties, and hides them from the application. */
    void readWireProperties(Map<String, PropertyValue> wire) {
        properties.clear();
        properties.putAll(wire);
        properties.remove(PROPERTY_BODY_TYPE);

        // These travelled as properties and are read as text whatever type they arrived as, because
        // a sender that is not this provider may have sent the delivery mode as a string. Taking the
        // text costs nothing and keeps such a message readable.
        String carriedDeliveryMode = removeText(HEADER_DELIVERY_MODE);
        if (carriedDeliveryMode != null) {
            try {
                deliveryMode = Integer.parseInt(carriedDeliveryMode);
            } catch (NumberFormatException e) {
                // A sender that is not this provider; leave the default rather than fail.
            }
        }

        String carriedCorrelationId = removeText(HEADER_CORRELATION_ID);
        if (carriedCorrelationId != null) {
            correlationId = carriedCorrelationId;
        }
        String carriedType = removeText(HEADER_TYPE);
        if (carriedType != null) {
            type = carriedType;
        }
        // Anybody who may put to the queue can write these two, and a client that is not this one need
        // not have checked them. What names nothing is left out: a message without a reply-to can still
        // be read, and one that cannot be read stops whoever is reading the queue.
        String carriedReplyTo = removeText(HEADER_REPLY_TO);
        String carriedReplyToTopic = removeText(PROPERTY_REPLY_TO_TOPIC);
        if (carriedReplyTo != null && !carriedReplyTo.isBlank()) {
            replyTo = new RelayMqQueue(carriedReplyTo);
        } else if (carriedReplyToTopic != null && namesOneTopic(carriedReplyToTopic)) {
            replyTo = new RelayMqTopic(carriedReplyToTopic);
        }
    }

    /** Takes a carried header out of the property map and reads it as text. */
    private String removeText(String name) {
        PropertyValue value = properties.remove(name);
        return value == null ? null : value.text();
    }

    abstract String bodyType();

    /** The body as RelayMQ carries it. */
    abstract byte[] wireBody() throws JMSException;

    void markReadOnly() {
        readOnlyProperties = true;
        readOnlyBody = true;
    }

    boolean isBodyReadOnly() {
        return readOnlyBody;
    }

    void markBodyWritable() {
        readOnlyBody = false;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[id=" + messageId + ", destination=" + destination
                + ", priority=" + priority + ", redelivered=" + redelivered + "]";
    }
}
