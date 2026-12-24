package com.infymq.server.security;

import com.infymq.protocol.Credentials;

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
