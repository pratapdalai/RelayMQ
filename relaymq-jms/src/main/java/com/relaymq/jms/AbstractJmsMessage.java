package com.relaymq.jms;

import jakarta.jms.Destination;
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
 * The JMS headers and properties every message has, over RelayMQ's string property map.
 *
 * <h2>Typed properties on an untyped wire</h2>
 *
 * <p>JMS properties are typed; RelayMQ carries {@code Map<String, String>}. Values are therefore
 * stored as text and converted on the way out, following the conversion table in the Jakarta
 * Messaging specification — a property written as an {@code int} reads back as an {@code int}, a
 * {@code long}, or a {@code String}, and not as a {@code boolean}.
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

    private static final String HEADER_CORRELATION_ID = "JMSCorrelationID";
    private static final String HEADER_REPLY_TO = "JMSReplyTo";
    private static final String HEADER_TYPE = "JMSType";
    private static final String HEADER_DELIVERY_MODE = "JMSDeliveryMode";

    /** Lets a consumed message acknowledge itself, which is what CLIENT_ACKNOWLEDGE needs. */
    @FunctionalInterface
    interface Acknowledger {
        void acknowledge() throws JMSException;
    }

    private final Map<String, String> properties = new LinkedHashMap<>();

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
        return Boolean.parseBoolean(properties.get(name));
    }

    @Override
    public byte getByteProperty(String name) throws JMSException {
        return (byte) parseNumber(name, Byte.MIN_VALUE, Byte.MAX_VALUE);
    }

    @Override
    public short getShortProperty(String name) throws JMSException {
        return (short) parseNumber(name, Short.MIN_VALUE, Short.MAX_VALUE);
    }

    @Override
    public int getIntProperty(String name) throws JMSException {
        return (int) parseNumber(name, Integer.MIN_VALUE, Integer.MAX_VALUE);
    }

    @Override
    public long getLongProperty(String name) throws JMSException {
        return parseNumber(name, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    @Override
    public float getFloatProperty(String name) throws JMSException {
        String value = requireProperty(name);
        try {
            return Float.parseFloat(value);
        } catch (NumberFormatException e) {
            throw new MessageFormatException("property " + name + " is not a float: " + value);
        }
    }

    @Override
    public double getDoubleProperty(String name) throws JMSException {
        String value = requireProperty(name);
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new MessageFormatException("property " + name + " is not a double: " + value);
        }
    }

    @Override
    public String getStringProperty(String name) {
        return properties.get(name);
    }

    @Override
    public Object getObjectProperty(String name) {
        return properties.get(name);
    }

    @Override
    public Enumeration<?> getPropertyNames() {
        return Collections.enumeration(Map.copyOf(properties).keySet());
    }

    @Override
    public void setBooleanProperty(String name, boolean value) throws JMSException {
        setStringProperty(name, Boolean.toString(value));
    }

    @Override
    public void setByteProperty(String name, byte value) throws JMSException {
        setStringProperty(name, Byte.toString(value));
    }

    @Override
    public void setShortProperty(String name, short value) throws JMSException {
        setStringProperty(name, Short.toString(value));
    }

    @Override
    public void setIntProperty(String name, int value) throws JMSException {
        setStringProperty(name, Integer.toString(value));
    }

    @Override
    public void setLongProperty(String name, long value) throws JMSException {
        setStringProperty(name, Long.toString(value));
    }

    @Override
    public void setFloatProperty(String name, float value) throws JMSException {
        setStringProperty(name, Float.toString(value));
    }

    @Override
    public void setDoubleProperty(String name, double value) throws JMSException {
        setStringProperty(name, Double.toString(value));
    }

    @Override
    public void setStringProperty(String name, String value) throws JMSException {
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

    @Override
    public void setObjectProperty(String name, Object value) throws JMSException {
        if (value == null) {
            setStringProperty(name, null);
            return;
        }
        if (value instanceof Boolean || value instanceof Number || value instanceof String) {
            setStringProperty(name, value.toString());
            return;
        }
        throw new MessageFormatException("RelayMQ carries properties as text, so "
                + value.getClass().getName() + " cannot be a property value; use a String, a Number "
                + "or a Boolean");
    }

    private String requireProperty(String name) throws JMSException {
        String value = properties.get(name);
        if (value == null) {
            throw new MessageFormatException("no property named " + name);
        }
        return value;
    }

    private long parseNumber(String name, long min, long max) throws JMSException {
        String value = requireProperty(name);
        long parsed;
        try {
            parsed = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new MessageFormatException("property " + name + " is not an integer: " + value);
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

    /** The properties as RelayMQ carries them, body-type marker included. */
    Map<String, String> wireProperties() {
        Map<String, String> wire = new LinkedHashMap<>(properties);
        wire.put(PROPERTY_BODY_TYPE, bodyType());
        wire.put(HEADER_DELIVERY_MODE, Integer.toString(deliveryMode));
        if (correlationId != null) {
            wire.put(HEADER_CORRELATION_ID, correlationId);
        }
        if (type != null) {
            wire.put(HEADER_TYPE, type);
        }
        if (replyTo instanceof jakarta.jms.Queue queue) {
            try {
                wire.put(HEADER_REPLY_TO, queue.getQueueName());
            } catch (JMSException e) {
                // A destination that cannot name itself is not one this provider made.
                throw new IllegalArgumentException("reply-to destination has no queue name", e);
            }
        }
        return wire;
    }

    /** Restores headers that travelled as properties, and hides them from the application. */
    void readWireProperties(Map<String, String> wire) {
        properties.clear();
        properties.putAll(wire);
        properties.remove(PROPERTY_BODY_TYPE);

        String carriedDeliveryMode = properties.remove(HEADER_DELIVERY_MODE);
        if (carriedDeliveryMode != null) {
            try {
                deliveryMode = Integer.parseInt(carriedDeliveryMode);
            } catch (NumberFormatException e) {
                // A sender that is not this provider; leave the default rather than fail.
            }
        }

        String carriedCorrelationId = properties.remove(HEADER_CORRELATION_ID);
        if (carriedCorrelationId != null) {
            correlationId = carriedCorrelationId;
        }
        String carriedType = properties.remove(HEADER_TYPE);
        if (carriedType != null) {
            type = carriedType;
        }
        String carriedReplyTo = properties.remove(HEADER_REPLY_TO);
        if (carriedReplyTo != null) {
            replyTo = new RelayMqQueue(carriedReplyTo);
        }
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
