package com.relaymq.protocol;

/**
 * Thrown when bytes on the wire are not a frame this protocol version can describe.
 *
 * <p>Carries an {@link ErrorCode} so the server can answer a malformed request with something the
 * client can act on, rather than closing the connection and leaving it guessing.
 */
public class ProtocolException extends RuntimeException {

    private final ErrorCode code;

    public ProtocolException(ErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public ProtocolException(String message) {
        this(ErrorCode.PROTOCOL_ERROR, message);
    }

    public ErrorCode code() {
        return code;
    }
}
