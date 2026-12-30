package com.relaymq.server.replication;

import com.relaymq.protocol.ErrorCode;

import java.io.IOException;

/**
 * Another broker answered this one's handshake with a refusal.
 *
 * <p>An {@link IOException}, because to the loop that was connecting it is one more peer that could
 * not be used just now. A type of its own because it is worth telling somebody about: a peer that is
 * down comes back by itself, and one that refuses this broker goes on refusing it until a person
 * changes something.
 */
final class HandshakeRefusedException extends IOException {

    private static final long serialVersionUID = 1L;

    private final ErrorCode code;

    HandshakeRefusedException(ErrorCode code, String message) {
        super("refused the handshake: " + code + ": " + message);
        this.code = code;
    }

    /**
     * What to go by in telling whether this has been said before, which its text is not always.
     *
     * <p>A wrong password is refused as one, and between times for having been wrong too often, with
     * the seconds counting down. To somebody reading a log that is one thing going wrong. The other
     * way round it is not: told only to wait, they have yet to hear that the password is wrong.
     *
     * @param before the reason there was last time, or null
     */
    String reason(String before) {
        return switch (code) {
            case AUTHENTICATION_FAILED -> code.name();
            case TOO_MANY_ATTEMPTS -> ErrorCode.AUTHENTICATION_FAILED.name().equals(before)
                    ? before : code.name();
            default -> getMessage();
        };
    }
}
