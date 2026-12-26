package com.relaymq.server.security;

/**
 * The credentials were not accepted.
 *
 * <p>Checked, so that a call site cannot forget that authentication can fail and treat a missing
 * principal as an authenticated one.
 *
 * <p>Carries two messages. {@link #getMessage()} is for the broker's own log and says what actually
 * happened; {@link #clientMessage()} is what the client is told, and says as little as possible, so
 * that the difference between an unknown user and a wrong password stays inside the broker.
 */
public class AuthenticationException extends Exception {

    private static final String CLIENT_MESSAGE = "authentication failed";

    public AuthenticationException(String auditMessage) {
        super(auditMessage);
    }

    public AuthenticationException(String auditMessage, Throwable cause) {
        super(auditMessage, cause);
    }

    /** What the client is told: never more than this. */
    public String clientMessage() {
        return CLIENT_MESSAGE;
    }
}
