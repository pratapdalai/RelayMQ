package com.relaymq.client;

/**
 * The connection to the broker failed, or there was none to use.
 *
 * <h2>What a caller cannot conclude from this</h2>
 *
 * <p>If this is thrown from a {@code put}, the message may or may not have been stored. The
 * connection broke somewhere between sending the command and reading the answer, and nothing on the
 * client can tell which side of the broker's {@code fsync} that happened.
 *
 * <p>So a blind retry risks a duplicate, and giving up risks losing the message. There is no third
 * option without an idempotency key the broker can deduplicate on, which the protocol does not yet
 * carry. Until it does, a producer that cannot tolerate either outcome should use a transaction:
 * a commit that was not acknowledged was not applied.
 */
public class ConnectionException extends RelayMqException {

    public ConnectionException(String message) {
        super(message);
    }

    public ConnectionException(String message, Throwable cause) {
        super(message, cause);
    }
}
