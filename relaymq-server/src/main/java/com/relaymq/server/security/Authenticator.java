package com.relaymq.server.security;

import com.relaymq.protocol.Credentials;

/** Turns credentials into a principal, or refuses them. */
@FunctionalInterface
public interface Authenticator {

    /**
     * @return who the credentials belong to
     * @throws AuthenticationException if they are not accepted, for any reason. The reason is for
     *                                the broker's log; the client is told only that it failed.
     */
    Principal authenticate(Credentials credentials) throws AuthenticationException;

    /** Whether a connection must authenticate. Anonymous access makes authorization pointless. */
    default boolean requiresCredentials() {
        return true;
    }

    /** Whether there is a user store behind this that {@link #reload()} can re-read. */
    default boolean isReloadable() {
        return false;
    }

    /**
     * Re-reads the user store.
     *
     * <p>So that revoking an account does not require a restart. Refused rather than silently doing
     * nothing when there is no store to re-read, because an operator who ran a reload and was told
     * it succeeded would believe a revocation had taken effect.
     *
     * @return how many users are now known
     */
    default int reload() throws java.io.IOException {
        throw new IllegalStateException("there is no user store to reload: " + this);
    }

    /**
     * Which revision of the user store is in force, incremented by every successful
     * {@link #reload()}.
     *
     * <p>Exists so that something which remembers the result of an authentication can tell whether
     * that result is still the truth. Without it the only safe cache is no cache: a principal
     * verified a moment ago may since have had its account removed, and the whole point of
     * {@link #reload()} is that removing it takes effect immediately rather than at the next
     * restart.
     *
     * <p>A counter rather than a timestamp, because two reloads within the same clock tick are two
     * different user stores and a cache must notice both. It never goes backwards and it is never
     * compared between authenticators -- only with an earlier reading of the same one.
     */
    default long generation() {
        return 0;
    }

    /**
     * Whether somebody this let in earlier would still be let in as the same user, with the same
     * password and to the same roles.
     *
     * <p>Asked of the connections that are open after a {@link #reload()}. A connection is
     * authenticated once and may stay up for months, so without this an account that was taken away
     * went on working for as long as its owner did not hang up.
     *
     * @param principal what {@link #authenticate} returned, itself and not a copy of it
     */
    default boolean isCurrent(Principal principal) {
        return true;
    }

    /**
     * Accepts every connection as {@link Principal#anonymous()}.
     *
     * <p>For development and for the tests. A password sent to a broker configured this way is
     * <em>refused</em>, not ignored: a client that offers a credential has been configured to
     * expect it to be checked, and accepting one that nothing verifies is how an application comes
     * to believe its queues are protected when they are not.
     */
    static Authenticator allowAnonymous() {
        return new Authenticator() {
            @Override
            public Principal authenticate(Credentials credentials) throws AuthenticationException {
                if (credentials instanceof Credentials.Password password) {
                    throw new AuthenticationException(
                            "user '" + password.username() + "' offered a password to a broker that "
                                    + "has no user store, so nothing could check it") {
                        @Override
                        public String clientMessage() {
                            return "this broker is configured without a user store and cannot "
                                    + "verify a password; it would have to accept one unchecked";
                        }
                    };
                }
                return Principal.anonymous();
            }

            @Override
            public boolean requiresCredentials() {
                return false;
            }

            @Override
            public String toString() {
                return "Authenticator.allowAnonymous()";
            }
        };
    }
}
