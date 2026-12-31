package com.relaymq.core;

/**
 * Thrown when a subscription cannot be made because a queue has the name its own would have, and what
 * is on that queue was not sent to it.
 *
 * <p>Told apart from the other thing {@link IllegalStateException} says here, which is that there is a
 * subscription of that name already. A subscriber coming back takes that one for good news, and this one
 * will be the same however often it comes back, until somebody has done what the message says.
 */
public final class QueueInTheWayException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    public QueueInTheWayException(String message) {
        super(message);
    }
}
