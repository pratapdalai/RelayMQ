package com.relaymq.client;

/**
 * Something went wrong talking to a broker.
 *
 * <h2>Why these are unchecked</h2>
 *
 * <p>JMS made these checked, and the result in practice is a great deal of code that catches and
 * swallows. They are unchecked here because the common failures — the broker is down, the queue
 * does not exist — are usually not recoverable at the call site, and because an unchecked exception
 * composes with streams, lambdas and {@link java.util.concurrent.CompletableFuture} without a
 * wrapper at every boundary.
 *
 * <p>The subtypes exist so that a caller who <em>does</em> want to tell the cases apart can, without
 * reading exception messages: {@link BrokerException} for a refusal the broker reasoned about,
 * {@link ConnectionException} for the transport, {@link RequestTimeoutException} for silence, and
 * {@link SessionLostException} for work invalidated by a reconnection.
 */
public class RelayMqException extends RuntimeException {

    public RelayMqException(String message) {
        super(message);
    }

    public RelayMqException(String message, Throwable cause) {
        super(message, cause);
    }
}
