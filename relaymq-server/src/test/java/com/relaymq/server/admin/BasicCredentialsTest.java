package com.relaymq.server.admin;

import com.relaymq.protocol.Credentials;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Reading an Authorization header, including every way one can be wrong. */
class BasicCredentialsTest {

    private static String basic(String userPass) {
        return "Basic " + Base64.getEncoder().encodeToString(
                userPass.getBytes(StandardCharsets.UTF_8));
    }

    private static Credentials.Password credentialIn(String header) {
        return assertInstanceOf(BasicCredentials.Parsed.Credential.class,
                BasicCredentials.parse(header)).password();
    }

    private static String reasonFor(String header) {
        return assertInstanceOf(BasicCredentials.Parsed.Malformed.class,
                BasicCredentials.parse(header)).reason();
    }

    @Test
    @DisplayName("a well-formed header yields the user name and password")
    void readsACredential() {
        Credentials.Password password = credentialIn(basic("alice:alice-password"));
        assertEquals("alice", password.username());
        assertEquals("alice-password", new String(password.password()));
        assertEquals(Credentials.MECHANISM_PASSWORD, password.mechanism());
    }

    @Test
    @DisplayName("no header at all is not a refusal, it is a request that has not authenticated")
    void aMissingHeaderIsNone() {
        assertInstanceOf(BasicCredentials.Parsed.None.class, BasicCredentials.parse(null));
        assertInstanceOf(BasicCredentials.Parsed.None.class, BasicCredentials.parse(""));
        assertInstanceOf(BasicCredentials.Parsed.None.class, BasicCredentials.parse("   "));
    }

    @Test
    @DisplayName("another scheme is treated as no credentials, so the answer is a challenge")
    void anotherSchemeIsNone() {
        // Not Malformed: a client offering a Bearer token has sent a syntactically fine header for a
        // scheme this broker does not implement, and what it needs back is the name of the one that
        // is implemented.
        assertInstanceOf(BasicCredentials.Parsed.None.class,
                BasicCredentials.parse("Bearer abcdef"));
        assertInstanceOf(BasicCredentials.Parsed.None.class,
                BasicCredentials.parse("Digest username=\"alice\""));
    }

    @Test
    @DisplayName("the scheme is matched without regard to case")
    void theSchemeIsCaseInsensitive() {
        assertEquals("alice", credentialIn("basic "
                + Base64.getEncoder().encodeToString("alice:p".getBytes(StandardCharsets.UTF_8)))
                .username());
        assertEquals("alice", credentialIn("BASIC "
                + Base64.getEncoder().encodeToString("alice:p".getBytes(StandardCharsets.UTF_8)))
                .username());
    }

    @Test
    @DisplayName("a password may contain colons, and keeps all of them")
    void thePasswordKeepsItsColons() {
        // The split is on the first colon because RFC 7617 forbids one in a user name and permits
        // one in a password. Splitting on the last would silently truncate such a password and the
        // user would be told it was wrong.
        Credentials.Password password = credentialIn(basic("alice:a:b:c"));
        assertEquals("alice", password.username());
        assertEquals("a:b:c", new String(password.password()));
    }

    @Test
    @DisplayName("an empty password is read, not rejected; whether it is right is not this layer's")
    void anEmptyPasswordIsRead() {
        Credentials.Password password = credentialIn(basic("alice:"));
        assertEquals("alice", password.username());
        assertEquals(0, password.password().length);
    }

    @Test
    @DisplayName("a non-ASCII user name and password survive as UTF-8")
    void utf8SurvivesTheRoundTrip() {
        Credentials.Password password = credentialIn(basic("zoë:pa55wörd-日本"));
        assertEquals("zoë", password.username());
        assertEquals("pa55wörd-日本", new String(password.password()));
    }

    @Test
    @DisplayName("a header with no token is malformed")
    void aHeaderWithNoTokenIsMalformed() {
        assertTrue(reasonFor("Basic").contains("scheme and a token"));
    }

    @Test
    @DisplayName("a token that is not base64 is malformed, never quietly repaired")
    void badBase64IsMalformed() {
        // A lenient decoder would drop the characters it did not recognise and hand on a different
        // password, and the user would be told their password was wrong when their client's encoding
        // was what was wrong.
        //
        // The whole reason, and not merely the word "base64": the no-colon message below also
        // contains that word, so a looser assertion here passes for either and stops distinguishing
        // a token that could not be decoded from one that decoded to the wrong thing.
        assertEquals("the Basic credential is not valid base64",
                reasonFor("Basic not~valid~base64!"));
    }

    @Test
    @DisplayName("whitespace inside the token is refused, not skipped over")
    void embeddedWhitespaceIsRefused() {
        // Strict decoding, which is what makes the test above mean anything. Java's MIME decoder
        // would ignore the newline, decode this to alice:secret and let it through -- so two
        // different headers would be one credential, and a token with a stray character in it would
        // authenticate as though it had been sent correctly. RFC 7617's token68 has no room for
        // whitespace, so there is nothing to be lenient about.
        String token = Base64.getEncoder()
                .encodeToString("alice:secret".getBytes(StandardCharsets.UTF_8));
        String withNewline = token.substring(0, 4) + "\n" + token.substring(4);

        assertEquals("the Basic credential is not valid base64",
                reasonFor("Basic " + withNewline));
    }

    @Test
    @DisplayName("a credential with no colon is malformed")
    void noColonIsMalformed() {
        assertEquals("a Basic credential must be 'user:password' before base64 encoding",
                reasonFor(basic("alice-and-her-password")));
    }

    @Test
    @DisplayName("an empty user name is malformed rather than passed on to be refused")
    void anEmptyUserNameIsMalformed() {
        // Credentials.Password refuses a blank name with an unchecked exception. Catching it here
        // keeps that from leaving the endpoint as a 500 for what is a client's mistake.
        assertTrue(reasonFor(basic(":password")).contains("user name"));
    }

    @Test
    @DisplayName("a parsed password can be wiped, which it could not be if it were a String")
    void thePasswordNeverBecomesAString() {
        // The property this pins down is wipeability. BasicCredentials finds the colon in the
        // decoded bytes and hands the tail to Credentials.Password.fromBytes, so the password is
        // never materialised as a String -- and the observable consequence of that choice is that
        // clear() actually empties it, which is what is asserted here.
        Credentials.Password password = credentialIn(basic("alice:secret"));
        password.clear();
        assertEquals("\0\0\0\0\0\0", new String(password.password()));
    }
}
