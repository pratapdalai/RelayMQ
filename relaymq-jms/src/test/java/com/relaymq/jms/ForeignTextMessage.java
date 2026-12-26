package com.relaymq.jms;

import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.TextMessage;

import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A {@code TextMessage} that this provider did not make.
 *
 * <p>The specification requires a provider to accept a message from another provider by copying it,
 * so there has to be a message that is genuinely foreign to test that with. Everything this
 * provider does not read when it copies a message throws, so the test fails loudly if the copy
 * starts depending on something a real foreign message might not supply.
 */
final class ForeignTextMessage implements TextMessage {

    private final Map<String, Object> properties = new LinkedHashMap<>();
    private String text;
    private String messageId;
    private String correlationId;
    private String type;
    private Destination replyTo;
    private Destination destination;
    private int deliveryMode;
    private int priority;
    private long timestamp;
    private long expiration;

    ForeignTextMessage(String text) {
        this.text = text;
    }

    @Override
    public void setText(String text) {
        this.text = text;
    }

    @Override
    public String getText() {
        return text;
    }

    @Override
    public Enumeration<String> getPropertyNames() {
        return Collections.enumeration(properties.keySet());
    }

    @Override
    public Object getObjectProperty(String name) {
        return properties.get(name);
    }

    @Override
    public void setStringProperty(String name, String value) {
        properties.put(name, value);
    }

    @Override
    public String getJMSMessageID() {
        return messageId;
    }

    @Override
    public void setJMSMessageID(String id) {
        this.messageId = id;
    }

    @Override
    public String getJMSCorrelationID() {
        return correlationId;
    }

    @Override
    public void setJMSCorrelationID(String correlationId) {
        this.correlationId = correlationId;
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
    public int getJMSPriority() {
        return priority;
    }

    @Override
    public void setJMSPriority(int priority) {
        this.priority = priority;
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
    public long getJMSExpiration() {
        return expiration;
    }

    @Override
    public void setJMSExpiration(long expiration) {
        this.expiration = expiration;
    }

    // ----------------------------------------------------------------------------------------
    // Nothing below is read when a message is copied; if that changes, the test should say so.
    // ----------------------------------------------------------------------------------------

    private static UnsupportedOperationException notNeeded() {
        return new UnsupportedOperationException(
                "a foreign message is only expected to be read for its body, headers and "
                        + "properties when it is copied");
    }

    @Override
    public byte[] getJMSCorrelationIDAsBytes() {
        throw notNeeded();
    }

    @Override
    public void setJMSCorrelationIDAsBytes(byte[] value) {
        throw notNeeded();
    }

    @Override
    public boolean getJMSRedelivered() {
        return false;
    }

    @Override
    public void setJMSRedelivered(boolean redelivered) {
        throw notNeeded();
    }

    @Override
    public long getJMSDeliveryTime() {
        return 0;
    }

    @Override
    public void setJMSDeliveryTime(long deliveryTime) {
        throw notNeeded();
    }

    @Override
    public boolean propertyExists(String name) {
        return properties.containsKey(name);
    }

    @Override
    public boolean getBooleanProperty(String name) {
        throw notNeeded();
    }

    @Override
    public byte getByteProperty(String name) {
        throw notNeeded();
    }

    @Override
    public short getShortProperty(String name) {
        throw notNeeded();
    }

    @Override
    public int getIntProperty(String name) {
        throw notNeeded();
    }

    @Override
    public long getLongProperty(String name) {
        throw notNeeded();
    }

    @Override
    public float getFloatProperty(String name) {
        throw notNeeded();
    }

    @Override
    public double getDoubleProperty(String name) {
        throw notNeeded();
    }

    @Override
    public String getStringProperty(String name) {
        Object value = properties.get(name);
        return value == null ? null : value.toString();
    }

    @Override
    public void setBooleanProperty(String name, boolean value) {
        throw notNeeded();
    }

    @Override
    public void setByteProperty(String name, byte value) {
        throw notNeeded();
    }

    @Override
    public void setShortProperty(String name, short value) {
        throw notNeeded();
    }

    @Override
    public void setIntProperty(String name, int value) {
        throw notNeeded();
    }

    @Override
    public void setLongProperty(String name, long value) {
        throw notNeeded();
    }

    @Override
    public void setFloatProperty(String name, float value) {
        throw notNeeded();
    }

    @Override
    public void setDoubleProperty(String name, double value) {
        throw notNeeded();
    }

    @Override
    public void setObjectProperty(String name, Object value) {
        properties.put(name, value);
    }

    @Override
    public void clearProperties() {
        properties.clear();
    }

    @Override
    public void acknowledge() throws JMSException {
        throw notNeeded();
    }

    @Override
    public void clearBody() {
        text = null;
    }

    @Override
    public <T> T getBody(Class<T> type) {
        throw notNeeded();
    }

    @Override
    @SuppressWarnings("rawtypes")
    public boolean isBodyAssignableTo(Class type) {
        return type.isAssignableFrom(String.class);
    }
}
