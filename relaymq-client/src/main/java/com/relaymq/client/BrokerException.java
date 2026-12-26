package com.relaymq.client;

import com.relaymq.protocol.ErrorCode;

/**
 * The broker understood the request and refused it.
 *
 * <p>Carries the wire {@link ErrorCode} so a caller can branch on the reason rather than parse the
 * message text, which is for logs and may change. A refusal is not a transport failure: the request
 * reached the broker and was answered, so retrying the same request unchanged will normally be
 * refused again.
 */
public class BrokerException extends RelayMqException {

    private final ErrorCode errorCode;

    public BrokerException(ErrorCode errorCode, String message) {
        super(errorCode + ": " + message);
        this.errorCode = errorCode;
    }

    public ErrorCode errorCode() {
        return errorCode;
    }

    /** Whether the queue named in the request does not exist. */
    public boolean isUnknownQueue() {
        return errorCode == ErrorCode.UNKNOWN_QUEUE;
    }

    /**
     * Whether the lease had already lapsed, so the message has gone back for redelivery and the
     * work this client just finished will be done again by somebody else.
     */
    public boolean isLeaseLapsed() {
        return errorCode == ErrorCode.LEASE_LAPSED;
    }

    /**
     * Whether the broker could not make the change durable.
     *
     * <p>The one refusal that is worth retrying: the request did not take effect, and the
     * underlying problem may be transient.
     */
    public boolean isStorageFailure() {
        return errorCode == ErrorCode.STORAGE_FAILURE;
    }
}
