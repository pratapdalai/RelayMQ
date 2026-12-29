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

    ErrorCode code() {
        return code;
    }
}
