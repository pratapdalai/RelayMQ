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

    /**
     * Whether the broker refused because it had reached a limit its operator set: the queue was
     * full, the disk was below its floor, or it already had as many connections as it allows.
     *
     * <p>Nothing was wrong with the request, and nothing took effect. The same request succeeds once
     * a consumer has made room or somebody has disconnected, so this is worth retrying -- after a
     * pause, since retrying at once is what a producer with a full queue in front of it does least
     * usefully.
     */
    public boolean isResourceLimit() {
        return errorCode == ErrorCode.QUEUE_FULL
                || errorCode == ErrorCode.STORAGE_LOW
                || errorCode == ErrorCode.TOO_MANY_CONNECTIONS;
    }
}
