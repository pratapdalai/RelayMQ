package com.relaymq.server.security;

import com.relaymq.protocol.Credentials;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;

/**
 * Tells whether a user name and password have been seen before, without keeping them.
 *
 * <p>An HMAC under a key made fresh for each instance and never written down, rather than a digest: a
 * heap full of digests of real credentials is a wordlist attack waiting for a core dump.
 */
public final class CredentialDigest {

    private static final String HMAC = "HmacSHA256";

    private final SecretKeySpec key;

    public CredentialDigest() {
        byte[] random = new byte[32];
        new SecureRandom().nextBytes(random);
        this.key = new SecretKeySpec(random, HMAC);
        Arrays.fill(random, (byte) 0);
    }

    /**
     * A key for one credential that cannot be turned back into it.
     *
     * <p>The user name is length-prefixed rather than joined to the password with a separator, which
     * would be unambiguous only for as long as no user name may contain it. A key that let two
     * credentials collide would let one user's verification answer for another user's request, and it
     * is not a property to hold by coincidence.
     */
    public String of(Credentials.Password offered) {
        byte[] passwordBytes = offered.passwordBytes();
        try {
            Mac mac = Mac.getInstance(HMAC);
            mac.init(key);
            byte[] name = offered.username().getBytes(StandardCharsets.UTF_8);
            mac.update(new byte[] {
                    (byte) (name.length >>> 24), (byte) (name.length >>> 16),
                    (byte) (name.length >>> 8), (byte) name.length});
            mac.update(name);
            mac.update(passwordBytes);
            return Base64.getEncoder().encodeToString(mac.doFinal());
        } catch (GeneralSecurityException e) {
            // HmacSHA256 is required of every Java platform, so this cannot happen on a working JVM;
            // it is not downgraded to remembering nothing because a security primitive that has gone
            // missing is not a condition to carry on quietly through.
            throw new IllegalStateException("this JVM cannot compute " + HMAC, e);
        } finally {
            Arrays.fill(passwordBytes, (byte) 0);
        }
    }
}
