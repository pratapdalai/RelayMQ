package com.relaymq.jms;

import jakarta.jms.BytesMessage;
import jakarta.jms.JMSException;
import jakarta.jms.MessageEOFException;
import jakarta.jms.MessageNotReadableException;
import jakarta.jms.MessageNotWriteableException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;

/**
 * A message whose body is a stream of primitives.
 *
 * <h2>Write mode and read mode</h2>
 *
 * <p>A {@code BytesMessage} is in exactly one of two modes, as the specification requires. A new one
 * is writable and cannot be read; {@link #reset} makes it readable and no longer writable; a
 * received one arrives readable. Mixing the two is a programming error the specification asks
 * providers to report, so attempting it raises {@link MessageNotReadableException} or
 * {@link MessageNotWriteableException} rather than returning something arbitrary.
 */
public final class RelayMqBytesMessage extends AbstractJmsMessage implements BytesMessage {

    private ByteArrayOutputStream writeBuffer;
    private DataOutputStream writer;
    private byte[] readBuffer;
    private DataInputStream reader;

    RelayMqBytesMessage() {
        startWriting();
    }

    private void startWriting() {
        writeBuffer = new ByteArrayOutputStream();
        writer = new DataOutputStream(writeBuffer);
        readBuffer = null;
        reader = null;
    }

    private DataOutputStream requireWritable() throws JMSException {
        if (writer == null) {
            throw new MessageNotWriteableException(
                    "this message is in read mode; call clearBody() to write to it again");
        }
        return writer;
    }

    private DataInputStream requireReadable() throws JMSException {
        if (reader == null) {
            throw new MessageNotReadableException(
                    "this message is in write mode; call reset() before reading it");
        }
        return reader;
    }

    /** Turns an IO failure on an in-memory buffer into a JMS exception; it should not happen. */
    private static JMSException ioFailure(IOException e) {
        return JmsSupport.toJmsException("failed to access the message body", e);
    }

    private static JMSException endOfBody(EOFException e) {
        MessageEOFException failure = new MessageEOFException("the message body ended");
        failure.initCause(e);
        return failure;
    }

    @Override
    public long getBodyLength() throws JMSException {
        requireReadable();
        return readBuffer.length;
    }

    @Override
    public void reset() {
        if (writer != null) {
            readBuffer = writeBuffer.toByteArray();
        } else if (readBuffer == null) {
            readBuffer = new byte[0];
        }
        writer = null;
        writeBuffer = null;
        reader = new DataInputStream(new ByteArrayInputStream(readBuffer));
    }

    @Override
    public void clearBody() {
        startWriting();
        markBodyWritable();
    }

    // ----------------------------------------------------------------------------------------
    // Reading
    // ----------------------------------------------------------------------------------------

    @Override
    public boolean readBoolean() throws JMSException {
        try {
            return requireReadable().readBoolean();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public byte readByte() throws JMSException {
        try {
            return requireReadable().readByte();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public int readUnsignedByte() throws JMSException {
        try {
            return requireReadable().readUnsignedByte();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public short readShort() throws JMSException {
        try {
            return requireReadable().readShort();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public int readUnsignedShort() throws JMSException {
        try {
            return requireReadable().readUnsignedShort();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public char readChar() throws JMSException {
        try {
            return requireReadable().readChar();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public int readInt() throws JMSException {
        try {
            return requireReadable().readInt();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public long readLong() throws JMSException {
        try {
            return requireReadable().readLong();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public float readFloat() throws JMSException {
        try {
            return requireReadable().readFloat();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public double readDouble() throws JMSException {
        try {
            return requireReadable().readDouble();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public String readUTF() throws JMSException {
        try {
            return requireReadable().readUTF();
        } catch (EOFException e) {
            throw endOfBody(e);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public int readBytes(byte[] value) throws JMSException {
        return readBytes(value, value.length);
    }

    @Override
    public int readBytes(byte[] value, int length) throws JMSException {
        if (length < 0 || length > value.length) {
            throw new IndexOutOfBoundsException(
                    "length " + length + " does not fit an array of " + value.length);
        }
        try {
            int read = requireReadable().read(value, 0, length);
            // The specification asks for -1 at the end of the body, not 0.
            return read;
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Writing
    // ----------------------------------------------------------------------------------------

    @Override
    public void writeBoolean(boolean value) throws JMSException {
        try {
            requireWritable().writeBoolean(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeByte(byte value) throws JMSException {
        try {
            requireWritable().writeByte(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeShort(short value) throws JMSException {
        try {
            requireWritable().writeShort(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeChar(char value) throws JMSException {
        try {
            requireWritable().writeChar(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeInt(int value) throws JMSException {
        try {
            requireWritable().writeInt(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeLong(long value) throws JMSException {
        try {
            requireWritable().writeLong(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeFloat(float value) throws JMSException {
        try {
            requireWritable().writeFloat(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeDouble(double value) throws JMSException {
        try {
            requireWritable().writeDouble(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeUTF(String value) throws JMSException {
        try {
            requireWritable().writeUTF(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeBytes(byte[] value) throws JMSException {
        try {
            requireWritable().write(value);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeBytes(byte[] value, int offset, int length) throws JMSException {
        try {
            requireWritable().write(value, offset, length);
        } catch (IOException e) {
            throw ioFailure(e);
        }
    }

    @Override
    public void writeObject(Object value) throws JMSException {
        switch (value) {
            case null -> throw new jakarta.jms.MessageFormatException(
                    "a BytesMessage cannot carry a null value");
            case Boolean v -> writeBoolean(v);
            case Byte v -> writeByte(v);
            case Short v -> writeShort(v);
            case Character v -> writeChar(v);
            case Integer v -> writeInt(v);
            case Long v -> writeLong(v);
            case Float v -> writeFloat(v);
            case Double v -> writeDouble(v);
            case String v -> writeUTF(v);
            case byte[] v -> writeBytes(v);
            default -> throw new jakarta.jms.MessageFormatException(
                    "a BytesMessage cannot carry a " + value.getClass().getName());
        }
    }

    // ----------------------------------------------------------------------------------------

    @Override
    @SuppressWarnings("rawtypes")
    public boolean isBodyAssignableTo(Class type) {
        return type.isAssignableFrom(byte[].class);
    }

    @Override
    Object bodyAsObject() throws JMSException {
        return currentBytes();
    }

    @Override
    String bodyType() {
        return BODY_TYPE_BYTES;
    }

    @Override
    byte[] wireBody() {
        return currentBytes();
    }

    private byte[] currentBytes() {
        if (writeBuffer != null) {
            return writeBuffer.toByteArray();
        }
        return readBuffer == null ? new byte[0] : readBuffer.clone();
    }

    void readWireBody(byte[] body) {
        writer = null;
        writeBuffer = null;
        readBuffer = body;
        reader = new DataInputStream(new ByteArrayInputStream(readBuffer));
    }
}
