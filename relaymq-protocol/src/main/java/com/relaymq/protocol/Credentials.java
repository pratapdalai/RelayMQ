package com.relaymq.protocol;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Objects;

/**
 * What a client offers when it connects, so the broker can decide who it is.
 *
 * <p>The mechanism is part of the protocol rather than something layered underneath it, so that a
 * broker can refuse a mechanism it will not honour instead of accepting credentials it never checks.
 * An application that is told nothing assumes it got what it asked for.
 */
public sealed interface Credentials permits Credentials.Anonymous, Credentials.Password {

    /** Mechanism codes, as they appear on the wire. */
    byte MECHANISM_ANONYMOUS = 0;
    byte MECHANISM_PASSWORD = 1;

    byte mechanism();

    static Credentials anonymous() {
        return Anonymous.INSTANCE;
    }

    static Credentials password(String username, char[] password) {
        return new Password(username, password);
    }

    /** No credentials. Accepted only by a broker that has been configured to allow it. */
    record Anonymous() implements Credentials {

        static final Anonymous INSTANCE = new Anonymous();

        @Override
        public byte mechanism() {
            return MECHANISM_ANONYMOUS;
        }

        @Override
        public String toString() {
            return "Anonymous";
        }
    }

    /**
     * A user name and password.
     *
     * <p>Not a record, for two reasons that matter more than the boilerplate saved. The password is
     * held as a {@code char[]} so it can be {@linkplain #clear() wiped} rather than left in the
     * string pool for the life of the process; and {@link #toString()} is written by hand so that a
     * password cannot reach a log through a command's own {@code toString}, which is the way
     * passwords usually get written to disk.
     */
    final class Password implements Credentials {

        private final String username;
        private final char[] password;

        public Password(String username, char[] password) {
            this.username = Objects.requireNonNull(username, "username");
            this.password = Objects.requireNonNull(password, "password").clone();
            if (username.isBlank()) {
                throw new IllegalArgumentException("a user name must not be blank");
            }
        }

        public String username() {
            return username;
        }

        /** A copy, so the caller clearing theirs does not empty this one. */
        public char[] password() {
            return password.clone();
        }

        /** Overwrites the password in place, once it is no longer needed. */
        public void clear() {
            Arrays.fill(password, '\0');
        }

        @Override
        public byte mechanism() {
            return MECHANISM_PASSWORD;
        }

        /** The password as UTF-8 bytes, for the wire. The caller must wipe what it is given. */
        public byte[] passwordBytes() {
            ByteBuffer encoded = StandardCharsets.UTF_8.encode(CharBuffer.wrap(password));
            byte[] bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            if (encoded.hasArray()) {
                Arrays.fill(encoded.array(), (byte) 0);
            }
            return bytes;
        }

        /** Rebuilds from the wire. The bytes given are wiped. */
        public static Password fromBytes(String username, byte[] passwordBytes) {
            CharBuffer decoded = StandardCharsets.UTF_8.decode(ByteBuffer.wrap(passwordBytes));
            char[] chars = new char[decoded.remaining()];
            decoded.get(chars);
            Arrays.fill(passwordBytes, (byte) 0);
            if (decoded.hasArray()) {
                Arrays.fill(decoded.array(), '\0');
            }
            Password credentials = new Password(username, chars);
            Arrays.fill(chars, '\0');
            return credentials;
        }

        /**
         * Compares in constant time with respect to the password, so that equality itself cannot be
         * used to learn one character at a time what a password is.
         */
        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof Password that)) {
                return false;
            }
            boolean sameUser = username.equals(that.username);
            boolean samePassword = MessageDigest.isEqual(
                    new String(password).getBytes(StandardCharsets.UTF_8),
                    new String(that.password).getBytes(StandardCharsets.UTF_8));
            return sameUser && samePassword;
        }

        @Override
        public int hashCode() {
            // Deliberately the user name only: a hash of the password would be a weak digest of it
            // sitting in whatever collection this ends up in.
            return username.hashCode();
        }

        /** Never includes the password. This is the method that keeps it out of the logs. */
        @Override
        public String toString() {
            return "Password[username=" + username + ", password=(redacted)]";
        }
    }
}
