package com.relaymq.client;

/**
 * The broker did not answer in time.
 *
 * <p>Carries the same ambiguity as {@link ConnectionException}: the request may have been applied
 * and the answer lost, or it may never have been processed. A timeout is not evidence that nothing
 * happened.
 */
public class RequestTimeoutException extends RelayMqException {

    public RequestTimeoutException(String message) {
        super(message);
    }
}
