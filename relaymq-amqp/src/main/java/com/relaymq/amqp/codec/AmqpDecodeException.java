package com.relaymq.amqp.codec;

/**
 * A peer sent bytes that are not AMQP, or that claim more than they contain.
 *
 * <p>Unchecked, because every call site in a decoder would otherwise declare it and none of them can
 * do anything but give up. The connection handler turns it into a {@code close} carrying
 * {@code amqp:decode-error} and then drops the connection, since framing is lost after a decode
 * failure and nothing following it can be trusted to be a frame boundary.
 */
public class AmqpDecodeException extends RuntimeException {

    public AmqpDecodeException(String message) {
        super(message);
    }

    public AmqpDecodeException(String message, Throwable cause) {
        super(message, cause);
    }
}
