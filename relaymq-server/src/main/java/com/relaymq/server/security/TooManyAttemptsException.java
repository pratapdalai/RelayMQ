package com.relaymq.server.security;

import java.time.Duration;

/**
 * A password was not looked at, because too many wrong ones came before it.
 *
 * <p>Not a statement about the password: the right one is answered the same way, since a caller who
 * could tell the two apart would not have been stopped from guessing. So unlike every other failed
 * authentication this one is worth trying again, and says when.
 */
public final class TooManyAttemptsException extends AuthenticationException {

    private final String told;
    private final long seconds;

    TooManyAttemptsException(String what, Duration wait) {
        super(what);
        // Up, so that a client which waits exactly as long as it was told is not a moment early.
        this.seconds = Math.max(1, (wait.toMillis() + 999) / 1000);
        this.told = what + "; try again in " + seconds + (seconds == 1 ? " second" : " seconds");
    }

    /** How long until a password will be looked at again, in whole seconds and never none. */
    public long retryAfterSeconds() {
        return seconds;
    }

    /** Says more than the usual refusal, and nothing about whether the user exists. */
    @Override
    public String clientMessage() {
        return told;
    }
}
