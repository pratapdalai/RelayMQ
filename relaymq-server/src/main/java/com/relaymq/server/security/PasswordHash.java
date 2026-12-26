package com.relaymq.server.security;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.util.Arrays;
import java.util.Base64;

/**
 * Password verification, as PBKDF2-HMAC-SHA256.
 *
 * <h2>Why a slow hash, and why this one</h2>
 *
 * <p>A password file is a file, and files get copied. Everything here assumes the file will one day
 * be in the wrong hands, so the only question is how long each guess costs the person holding it. A
 * plain SHA-256 of a password costs a guess about a microsecond; this costs about a tenth of a
 * second, which is the whole point and is also why the iteration count is stored per entry rather
 * than fixed in code — raising it later must not invalidate the entries already written.
 *
 * <p>PBKDF2 rather than scrypt or Argon2 because it is in the JDK. Argon2 is the better algorithm
 * and would mean a dependency with its own native code; that trade is worth revisiting, and the
 * encoded form names its algorithm precisely so another can be added beside it.
 *
 * <h2>Encoded form</h2>
 *
 * <pre>{@code pbkdf2-sha256$<iterations>$<salt base64>$<hash base64>}</pre>
 *
 * <p>Self-describing, so a stored hash carries the parameters it was made with. A file written
 * today still verifies after the defaults here change.
 */
public final class PasswordHash {

    public static final String ALGORITHM_LABEL = "pbkdf2-sha256";

    private static final String PBKDF2 = "PBKDF2WithHmacSHA256";

    /**
     * OWASP's current floor for PBKDF2-HMAC-SHA256. Deliberately expensive: it is the cost of every
     * guess somebody makes against a stolen file, and it is paid once per connection here.
     */
    public static final int DEFAULT_ITERATIONS = 210_000;

    private static final int SALT_BYTES = 16;
    private static final int KEY_BITS = 256;

    /** Below this, an entry is weak enough that honouring it would undo the point of the file. */
    private static final int MINIMUM_ITERATIONS = 10_000;

    private static final SecureRandom RANDOM = new SecureRandom();

    private PasswordHash() {
    }

    /** Hashes a password with a fresh random salt and the current default cost. */
    public static String hash(char[] password) {
        return hash(password, DEFAULT_ITERATIONS);
    }

    public static String hash(char[] password, int iterations) {
        if (iterations < MINIMUM_ITERATIONS) {
            throw new IllegalArgumentException(
                    "refusing to hash with " + iterations + " iterations; the minimum is "
                            + MINIMUM_ITERATIONS);
        }
        byte[] salt = new byte[SALT_BYTES];
        RANDOM.nextBytes(salt);
        byte[] derived = derive(password, salt, iterations);
        try {
            return ALGORITHM_LABEL + "$" + iterations
                    + "$" + Base64.getEncoder().encodeToString(salt)
                    + "$" + Base64.getEncoder().encodeToString(derived);
        } finally {
            Arrays.fill(derived, (byte) 0);
        }
    }

    /**
     * Whether the password matches the encoded hash.
     *
     * <p>Returns false for a malformed entry rather than throwing, so that one bad line in a
     * password file cannot be told apart from a wrong password by watching how the broker answers.
     * The malformed entry is reported when the file is read, which is where it can actually be
     * fixed.
     */
    public static boolean verify(char[] password, String encoded) {
        Parsed parsed;
        try {
            parsed = parse(encoded);
        } catch (IllegalArgumentException e) {
            return false;
        }
        byte[] derived = derive(password, parsed.salt(), parsed.iterations());
        try {
            // Constant time in the length of the hash: a comparison that stopped at the first
            // differing byte would let a guess be refined one byte at a time.
            return MessageDigest.isEqual(derived, parsed.hash());
        } finally {
            Arrays.fill(derived, (byte) 0);
        }
    }

    /** Checks an entry's shape when a file is loaded, so a bad line is reported where it is fixable. */
    public static void requireValid(String encoded) {
        parse(encoded);
    }

    private record Parsed(int iterations, byte[] salt, byte[] hash) {
    }

    private static Parsed parse(String encoded) {
        String[] parts = encoded.split("\\$");
        if (parts.length != 4 || !ALGORITHM_LABEL.equals(parts[0])) {
            throw new IllegalArgumentException(
                    "expected " + ALGORITHM_LABEL + "$iterations$salt$hash");
        }
        int iterations;
        try {
            iterations = Integer.parseInt(parts[1]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("iteration count is not a number: " + parts[1]);
        }
        if (iterations < MINIMUM_ITERATIONS) {
            throw new IllegalArgumentException(
                    "iteration count " + iterations + " is below the minimum " + MINIMUM_ITERATIONS
                            + "; rehash this password rather than lower the floor");
        }
        try {
            byte[] salt = Base64.getDecoder().decode(parts[2]);
            byte[] hash = Base64.getDecoder().decode(parts[3]);
            if (salt.length == 0 || hash.length == 0) {
                throw new IllegalArgumentException("salt and hash must not be empty");
            }
            return new Parsed(iterations, salt, hash);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("salt or hash is not valid base64: " + e.getMessage());
        }
    }

    private static byte[] derive(char[] password, byte[] salt, int iterations) {
        PBEKeySpec spec = new PBEKeySpec(password, salt, iterations, KEY_BITS);
        try {
            return SecretKeyFactory.getInstance(PBKDF2).generateSecret(spec).getEncoded();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(PBKDF2 + " is required and this JVM does not have it", e);
        } catch (InvalidKeySpecException e) {
            throw new IllegalStateException("could not derive a key from the password", e);
        } finally {
            // Clears the copy PBEKeySpec made, not the caller's array.
            spec.clearPassword();
        }
    }
}
