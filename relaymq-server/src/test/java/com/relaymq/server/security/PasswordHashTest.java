package com.relaymq.server.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The password hash.
 *
 * <p>Everything here assumes the file will eventually be read by the wrong person, so the tests are
 * about what that person can do with it: whether two users with the same password look the same,
 * whether the cost can be quietly lowered, and whether a damaged entry can be made to verify.
 *
 * <p>The iteration count is deliberately low in these tests. The default costs about a tenth of a
 * second per verification, which is the point in production and would be thirty wasted seconds here.
 */
class PasswordHashTest {

    private static final int FAST = 10_000;

    @Test
    @DisplayName("the right password verifies and a wrong one does not")
    void verifiesTheRightPassword() {
        String encoded = PasswordHash.hash("correct horse".toCharArray(), FAST);

        assertTrue(PasswordHash.verify("correct horse".toCharArray(), encoded));
        assertFalse(PasswordHash.verify("correct hors".toCharArray(), encoded));
        assertFalse(PasswordHash.verify("correct horse ".toCharArray(), encoded));
        assertFalse(PasswordHash.verify("Correct horse".toCharArray(), encoded));
        assertFalse(PasswordHash.verify("".toCharArray(), encoded));
    }

    @Test
    @DisplayName("the same password hashes differently every time")
    void saltMakesEveryHashUnique() {
        String first = PasswordHash.hash("same password".toCharArray(), FAST);
        String second = PasswordHash.hash("same password".toCharArray(), FAST);

        // Two users who chose the same password must not be visibly the same in the file, or a
        // single cracked entry would reveal every account that shares it.
        assertNotEquals(first, second);
        assertTrue(PasswordHash.verify("same password".toCharArray(), first));
        assertTrue(PasswordHash.verify("same password".toCharArray(), second));
    }

    @Test
    @DisplayName("the encoded form carries its own parameters")
    void encodingIsSelfDescribing() {
        String encoded = PasswordHash.hash("a password".toCharArray(), FAST);
        String[] parts = encoded.split("\\$");

        assertEquals(4, parts.length, encoded);
        assertEquals(PasswordHash.ALGORITHM_LABEL, parts[0]);
        assertEquals(String.valueOf(FAST), parts[1]);
        assertFalse(encoded.contains("a password"), "the password itself must not be in there");
    }

    @Test
    @DisplayName("an entry still verifies after the default cost changes")
    void storedIterationCountIsHonoured() {
        // Written at one cost, verified by a build whose default is the much higher one. If verify
        // used the current default instead of the stored count, this would fail — and so would
        // every user in an existing file the day the default was raised.
        String encoded = PasswordHash.hash("unchanged".toCharArray(), FAST);
        assertNotEquals(FAST, PasswordHash.DEFAULT_ITERATIONS);
        assertTrue(PasswordHash.verify("unchanged".toCharArray(), encoded));
    }

    @Test
    @DisplayName("a cost below the floor is refused rather than honoured")
    void refusesWeakIterationCounts() {
        assertThrows(IllegalArgumentException.class,
                () -> PasswordHash.hash("password".toCharArray(), 1));
        assertThrows(IllegalArgumentException.class,
                () -> PasswordHash.hash("password".toCharArray(), 9_999));

        // And an entry that claims a low cost is not trusted either: lowering the number in the file
        // would otherwise make every guess against it cheap.
        String weak = PasswordHash.ALGORITHM_LABEL + "$1$c2FsdA==$aGFzaA==";
        assertFalse(PasswordHash.verify("password".toCharArray(), weak));
        assertThrows(IllegalArgumentException.class, () -> PasswordHash.requireValid(weak));
    }

    @Test
    @DisplayName("a malformed entry fails closed and quietly")
    void malformedEntriesFailClosed() {
        for (String broken : new String[]{
                "",
                "not-a-hash",
                "pbkdf2-sha256$210000$onlythree",
                "pbkdf2-sha256$210000$c2FsdA==$aGFzaA==$extra",
                "scrypt$210000$c2FsdA==$aGFzaA==",
                "pbkdf2-sha256$notanumber$c2FsdA==$aGFzaA==",
                "pbkdf2-sha256$210000$not base64!$aGFzaA==",
                "pbkdf2-sha256$210000$$aGFzaA=="}) {
            // False, not an exception: a bad line must not be distinguishable from a wrong password
            // by watching how the broker answers. It is reported when the file is loaded instead.
            assertFalse(PasswordHash.verify("password".toCharArray(), broken),
                    "should not verify: '" + broken + "'");
            assertThrows(IllegalArgumentException.class, () -> PasswordHash.requireValid(broken),
                    "should be rejected at load time: '" + broken + "'");
        }
    }

    @Test
    @DisplayName("a tampered hash does not verify")
    void tamperingBreaksVerification() {
        String encoded = PasswordHash.hash("a password".toCharArray(), FAST);
        String[] parts = encoded.split("\\$");

        String swappedSalt = parts[0] + "$" + parts[1] + "$" + "AAAAAAAAAAAAAAAAAAAAAA==$" + parts[3];
        assertFalse(PasswordHash.verify("a password".toCharArray(), swappedSalt));

        String truncatedHash = parts[0] + "$" + parts[1] + "$" + parts[2] + "$"
                + parts[3].substring(0, parts[3].length() - 4) + "AAA=";
        assertFalse(PasswordHash.verify("a password".toCharArray(), truncatedHash));
    }

    @Test
    @DisplayName("a long passphrase and non-ASCII characters are handled")
    void handlesRealPasswords() {
        char[] passphrase = "a quite long passphrase with spaces, ümlauts and 日本語".toCharArray();
        String encoded = PasswordHash.hash(passphrase.clone(), FAST);
        assertTrue(PasswordHash.verify(passphrase.clone(), encoded));
    }
}
