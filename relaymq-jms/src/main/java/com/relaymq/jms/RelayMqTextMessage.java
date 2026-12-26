package com.relaymq.jms;

import jakarta.jms.JMSException;
import jakarta.jms.MessageNotWriteableException;
import jakarta.jms.TextMessage;

import java.nio.charset.StandardCharsets;

/** A message whose body is a string, carried as UTF-8. */
public final class RelayMqTextMessage extends AbstractJmsMessage implements TextMessage {

    private String text;

    RelayMqTextMessage() {
    }

    RelayMqTextMessage(String text) {
        this.text = text;
    }

    @Override
    public void setText(String text) throws JMSException {
        if (isBodyReadOnly()) {
            throw new MessageNotWriteableException(
                    "this message was received, so its body is read-only until clearBody()");
        }
        this.text = text;
    }

    @Override
    public String getText() {
        return text;
    }

    @Override
    public void clearBody() {
        text = null;
        markBodyWritable();
    }

    @Override
    @SuppressWarnings("rawtypes")
    public boolean isBodyAssignableTo(Class type) {
        return text == null || type.isAssignableFrom(String.class);
    }

    @Override
    Object bodyAsObject() {
        return text;
    }

    @Override
    String bodyType() {
        return BODY_TYPE_TEXT;
    }

    @Override
    byte[] wireBody() {
        return text == null ? new byte[0] : text.getBytes(StandardCharsets.UTF_8);
    }

    void readWireBody(byte[] body) {
        this.text = new String(body, StandardCharsets.UTF_8);
    }
}
