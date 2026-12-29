package com.relaymq.core;

/**
 * Thrown when a message is refused because, with everything that goes with it, it is too large.
 *
 * <p>An {@link IllegalArgumentException}, and not one of the limits in {@link ResourceLimitException}:
 * no consumer and no freed disk will make room for it, and sending it again later gets the same
 * answer.
 */
public final class MessageTooLargeException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    public MessageTooLargeException(String message) {
        super(message);
    }
}
