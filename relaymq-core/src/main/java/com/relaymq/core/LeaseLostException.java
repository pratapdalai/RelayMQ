package com.relaymq.core;

/**
 * A transaction cannot be prepared, because somebody else has a message it acknowledged.
 *
 * <p>Its lease ran out while the transaction was open, and the message was given to another consumer.
 * A type of its own because there is one thing left to do about it, which is to roll the transaction
 * back, and because a client is told so as it is told of any other lease that has lapsed.
 */
public class LeaseLostException extends IllegalStateException {

    public LeaseLostException(String message) {
        super(message);
    }
}
