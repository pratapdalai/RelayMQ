package com.relaymq.server.admin;

import com.relaymq.protocol.Credentials;
import com.relaymq.server.Session;
import com.relaymq.server.TestClock;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Authenticator;
import com.relaymq.server.security.TlsConfig;
import com.relaymq.server.security.LoginLimit;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The HTTP gate: who gets in, who is challenged, and what a verification is allowed to be reused
 * for.
 */
class AdminAuthenticationTest {

    private static final String ALICE_PASSWORD = "alice-password";

    @TempDir
    Path tempDir;

    /**
     * An authenticator that knows one user and counts how often it was asked.
     *
     * <p>Counting is the point. Several of these tests are about whether a password was checked at
     * all -- a cache hit, a refusal that must come before any derivation -- and the only way to
     * assert that is to count the checks rather than to time them.
     */
    private static final class CountingAuthenticator implements Authenticator {

        /**
         * Two users, deliberately with names of the same length and the same password.
         *
         * <p>That is not an odd choice of fixture: it is the one shape in which a cache key built
         * from the password and the user name's length -- but not the name itself -- collides.
         */
        private static final Map<String, String> USERS = Map.of(
                "alice", ALICE_PASSWORD,
                "carol", ALICE_PASSWORD);

        private final AtomicInteger checks = new AtomicInteger();
        private final AtomicLong generation = new AtomicLong();
        private final Set<String> removed = ConcurrentHashMap.newKeySet();

        @Override
        public Principal authenticate(Credentials credentials) throws AuthenticationException {
            checks.incrementAndGet();
            if (!(credentials instanceof Credentials.Password offered)) {
                throw new AuthenticationException("no credentials were offered");
            }
            String expected = removed.contains(offered.username())
                    ? null
                    : USERS.get(offered.username());
            if (expected != null && expected.equals(new String(offered.password()))) {
                return new Principal(offered.username(), Set.of("admin"));
            }
            throw new AuthenticationException(expected == null
                    ? "no such user '" + offered.username() + "'"
                    : "wrong password for user '" + offered.username() + "'");
        }

        @Override
        public boolean isReloadable() {
            return true;
        }

        @Override
        public long generation() {
            return generation.get();
        }

        /** What a reload of the user file does, as far as anything watching can tell. */
        void reloadWithoutAlice() {
            removed.add("alice");
            generation.incrementAndGet();
        }

        int checks() {
            return checks.get();
        }
    }

    private static SecurityConfig enforcing(Authenticator authenticator) {
        // allowingPasswordsOverPlaintext because SecurityConfig refuses to exist with credentials,
        // no TLS and no such acknowledgement; the tests that care about that rule set it off again.
        return new SecurityConfig(authenticator, AccessPolicy.allowEverything(), null, true);
    }

    /**
     * A TLS configuration for the broker's wire port.
     *
     * <p>Empty files on purpose. {@link TlsConfig} checks only that they are readable when a
     * {@link SecurityConfig} is built, and nothing in these tests performs a handshake: what is
     * needed is a configuration that <em>says</em> the wire is encrypted, so that the admin
     * endpoint can be asked whether it believed that on its own behalf.
     */
    private TlsConfig wireTls() throws IOException {
        Path chain = Files.createFile(tempDir.resolve("chain.pem"));
        Path key = Files.createFile(tempDir.resolve("key.pem"));
        return TlsConfig.of(chain, key);
    }

    private static Session session() {
        return new Session(false, "10.0.0.7:51000");
    }

    private static String basic(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString(
                (user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("a password somebody proved a moment ago does not tell a guesser which one it was")
    void whatIsRememberedAnswersNoGuesses() {
        // From another address, and through the memory of verifications, which looks nothing up.
        TestClock still = TestClock.startingAt(1_000_000);
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()).withLoginLimit(new LoginLimit(5, still)), true,
                AdminAuthentication.DEFAULT_CACHE_DURATION, still);
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
        Session guesser = new Session(false, "/10.0.0.8:51000");
        for (int i = 0; i < 5; i++) {
            assertEquals(401, refused(auth.authenticate(basic("alice", "guess-" + i), guesser)).status());
        }

        AdminAuthentication.Outcome.Refused right =
                refused(auth.authenticate(basic("alice", ALICE_PASSWORD), guesser));

        assertEquals(429, right.status());
        assertEquals(1, right.retryAfterSeconds());
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
    }

    @Test
    @DisplayName("a page that goes on asking does not give a guesser beside it a fresh start each time")
    void whatIsRememberedForgivesNothing() {
        TestClock still = TestClock.startingAt(1_000_000);
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()).withLoginLimit(new LoginLimit(5, still)), true,
                AdminAuthentication.DEFAULT_CACHE_DURATION, still);
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));

        for (int i = 0; i < 5; i++) {
            assertEquals(401, refused(auth.authenticate(basic("alice", "guess-" + i), session())).status());
            if (i < 4) {
                allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
            }
        }

        assertEquals(429, refused(auth.authenticate(basic("alice", "guess"), session())).status());

        // Nor does it hold up the page's own next request, once the wait is over.
        still.advance(Duration.ofSeconds(1));
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
    }

    private static Principal allowed(AdminAuthentication.Outcome outcome) {
        return assertInstanceOf(AdminAuthentication.Outcome.Allowed.class, outcome).principal();
    }

    private static AdminAuthentication.Outcome.Refused refused(
            AdminAuthentication.Outcome outcome) {
        return assertInstanceOf(AdminAuthentication.Outcome.Refused.class, outcome);
    }

    @Test
    @DisplayName("the right password authenticates, with the roles the user store gave it")
    void aGoodPasswordGetsIn() {
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()), true);
        Session session = session();

        Principal principal = allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session));

        assertEquals("alice", principal.name());
        assertEquals(Set.of("admin"), principal.roles());
        // Marked, not merely returned: the caller gets a session the command handler will accept
        // rather than a principal it still has to remember to install.
        assertTrue(session.isConnected());
        assertEquals("alice", session.principal().name());
    }

    @Test
    @DisplayName("a request with no credentials is challenged, not forbidden")
    void noCredentialsIsChallenged() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(enforcing(authenticator), true);

        AdminAuthentication.Outcome.Refused refusal = refused(auth.authenticate(null, session()));

        // 401 and a challenge, because the request has not said who it is. A 403 would tell a
        // browser there was no point asking for a password, and it would never prompt.
        assertEquals(401, refusal.status());
        assertTrue(refusal.challenge());
        // Answered by the broker itself, without troubling the user store at all. A request that
        // sent no credentials has nothing to check, and consulting the store for one would be work
        // done on behalf of anybody who can reach the port.
        assertEquals(0, authenticator.checks());
        assertTrue(refusal.message().contains("requires a user name and password"));
        // And it says something different from "those credentials are wrong". That difference is
        // safe to give away -- a client knows what it did not send -- and it is what tells a client
        // author a missing configuration from a mistyped password.
        assertNotEquals(refusal.message(),
                refused(auth.authenticate(basic("alice", "not-her-password"), session()))
                        .message());
    }

    @Test
    @DisplayName("a wrong password is refused in the same words as an unknown user")
    void aWrongPasswordIsRefusedGenerically() {
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()), true);

        AdminAuthentication.Outcome.Refused wrongPassword =
                refused(auth.authenticate(basic("alice", "not-her-password"), session()));
        AdminAuthentication.Outcome.Refused unknownUser =
                refused(auth.authenticate(basic("mallory", "guess"), session()));

        assertEquals(401, wrongPassword.status());
        assertEquals(401, unknownUser.status());
        // Identical, so a browser cannot be used to enumerate the user file. The specific reason
        // went to the audit log instead.
        assertEquals(wrongPassword.message(), unknownUser.message());
        assertFalse(wrongPassword.message().contains("alice"));
    }

    @Test
    @DisplayName("a password on an unencrypted endpoint is refused before it is checked")
    void aPasswordOverPlaintextIsRefusedUnchecked() throws Exception {
        // TLS on the wire port, plain HTTP on the admin port. That is not a contrived combination:
        // it is what anyone gets who configures TLS for their clients and then opens an admin port,
        // and it is the whole reason this class is told whether *it* is encrypted rather than
        // reading SecurityConfig.isEncrypted(), which would answer for the wire listener and
        // declare a plaintext console protected.
        CountingAuthenticator authenticator = new CountingAuthenticator();
        SecurityConfig security = new SecurityConfig(authenticator, AccessPolicy.allowEverything(),
                wireTls(), false);
        assertTrue(security.isEncrypted());
        AdminAuthentication auth = new AdminAuthentication(security, false);

        AdminAuthentication.Outcome.Refused refusal =
                refused(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));

        assertEquals(403, refusal.status());
        // No challenge: the credential is not in question, the channel is, and asking the user to
        // retype a password would change nothing.
        assertFalse(refusal.challenge());
        assertTrue(refusal.message().contains("TLS"));
        // The heart of it. Verifying a password that has already crossed the network in the clear
        // would confirm to whoever read it that it is the right one.
        assertEquals(0, authenticator.checks());
    }

    @Test
    @DisplayName("the same endpoint accepts a plaintext password once an operator has said so")
    void plaintextIsAllowedWhenAcknowledged() {
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()), false);

        assertEquals("alice",
                allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session())).name());
    }

    @Test
    @DisplayName("a broker with no user store admits an unauthenticated request as anonymous")
    void anonymousBrokerAdmitsNobodyInParticular() {
        AdminAuthentication auth = new AdminAuthentication(
                SecurityConfig.insecureDevelopment(), false);
        Session session = session();

        Principal principal = allowed(auth.authenticate(null, session));

        assertTrue(principal.isAnonymous());
        assertEquals("anonymous", session.principal().name());
    }

    @Test
    @DisplayName("a broker with no user store refuses a password rather than ignoring it")
    void anonymousBrokerRefusesAPassword() {
        AdminAuthentication auth = new AdminAuthentication(
                SecurityConfig.insecureDevelopment().allowingPasswordsOverPlaintext(), false);

        AdminAuthentication.Outcome.Refused refusal =
                refused(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));

        assertEquals(401, refusal.status());
        // The authenticator's own words, not a generic failure: somebody has configured a password
        // against a broker that has nothing to check it with, and that is worth saying out loud.
        assertTrue(refusal.message().contains("cannot verify"));
    }

    @Test
    @DisplayName("an unreadable Authorization header is a client error, not a challenge")
    void aMalformedHeaderIsFourHundred() {
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()), true);

        AdminAuthentication.Outcome.Refused refusal =
                refused(auth.authenticate("Basic !!!not-base64!!!", session()));

        assertEquals(400, refusal.status());
        // No challenge: a client that cannot encode a header will not fix it by being asked again.
        assertFalse(refusal.challenge());
    }

    @Test
    @DisplayName("a scheme this broker does not implement is challenged with the one it does")
    void anotherSchemeIsChallenged() {
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(new CountingAuthenticator()), true);

        AdminAuthentication.Outcome.Refused refusal =
                refused(auth.authenticate("Bearer some.jwt.here", session()));

        assertEquals(401, refusal.status());
        assertTrue(refusal.challenge());
        assertTrue(AdminAuthentication.CHALLENGE.startsWith("Basic "));
    }

    @Test
    @DisplayName("a verified password is not derived again on the next request")
    void aVerifiedPasswordIsRemembered() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(enforcing(authenticator), true);

        for (int i = 0; i < 5; i++) {
            assertEquals("alice",
                    allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session())).name());
        }

        // One derivation for five requests. Basic re-sends the password every time, and at the
        // iteration count a password file is worth having, re-deriving it per request would make
        // this the slowest thing in the broker by three orders of magnitude.
        assertEquals(1, authenticator.checks());
        assertEquals(1, auth.rememberedCount());
    }

    @Test
    @DisplayName("reloading the user file stops a remembered verification counting at once")
    void aReloadInvalidatesWhatWasRemembered() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(enforcing(authenticator), true);
        assertEquals("alice",
                allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session())).name());

        authenticator.reloadWithoutAlice();

        // Not after the cache duration: immediately. An operator who revokes an account and reloads
        // has been told the revocation is in force, and a cache that gave the old password another
        // half-minute would be making that a lie -- through the very command run to prevent it.
        assertEquals(401, refused(auth.authenticate(basic("alice", ALICE_PASSWORD), session()))
                .status());
        assertEquals(2, authenticator.checks());
    }

    @Test
    @DisplayName("a remembered verification expires")
    void whatIsRememberedExpires() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        TestClock clock = TestClock.startingAt(1_700_000_000_000L);
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(authenticator), true, Duration.ofSeconds(30), clock);

        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
        clock.advance(Duration.ofSeconds(29));
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
        assertEquals(1, authenticator.checks());

        clock.advance(Duration.ofSeconds(2));
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));

        assertEquals(2, authenticator.checks());
    }

    @Test
    @DisplayName("a refusal is never remembered, so guessing stays expensive")
    void refusalsAreNotRemembered() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(enforcing(authenticator), true);

        for (int i = 0; i < 4; i++) {
            refused(auth.authenticate(basic("alice", "not-her-password"), session()));
        }

        // Four guesses, four derivations. Remembering a refusal would make every guess after the
        // first one free, and the cost of a wrong password is the only defence a password file has.
        assertEquals(4, authenticator.checks());
        assertEquals(0, auth.rememberedCount());
    }

    @Test
    @DisplayName("two users with one password between them do not share a remembered verification")
    void theUserNameIsPartOfWhatIsRemembered() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(enforcing(authenticator), true);

        assertEquals("alice",
                allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session())).name());

        // Were the user name left out of the key, these two would collide -- the names are the same
        // length and the password is the same -- and carol would be admitted as alice, holding
        // alice's roles. One account standing in for another is the worst thing a credential cache
        // can do, and nothing else in these tests would have noticed it.
        assertEquals("carol",
                allowed(auth.authenticate(basic("carol", ALICE_PASSWORD), session())).name());
        assertEquals(2, authenticator.checks());
    }

    @Test
    @DisplayName("a different password for the same user is checked, not served from memory")
    void thePasswordIsPartOfWhatIsRemembered() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(enforcing(authenticator), true);
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));

        // Were the user name the whole key, this would be admitted on the strength of the earlier
        // request and any password at all would work for a user who had logged in once.
        assertEquals(401,
                refused(auth.authenticate(basic("alice", "not-her-password"), session())).status());
        assertEquals(2, authenticator.checks());
    }

    @Test
    @DisplayName("a zero cache duration remembers nothing")
    void cachingCanBeTurnedOff() {
        CountingAuthenticator authenticator = new CountingAuthenticator();
        AdminAuthentication auth = new AdminAuthentication(
                enforcing(authenticator), true, Duration.ZERO, TestClock.startingAt(0));

        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));
        allowed(auth.authenticate(basic("alice", ALICE_PASSWORD), session()));

        assertEquals(2, authenticator.checks());
        assertEquals(0, auth.rememberedCount());
    }

    @Test
    @DisplayName("a stream of distinct credentials cannot grow the table without limit")
    void whatIsRememberedIsBounded() {
        // Every one of these authenticates, so every one would be remembered. The table is a saving
        // and not a record of anything, so emptying it when it gets large cannot make an answer
        // wrong -- it can only cost a derivation that would otherwise have been skipped.
        Authenticator everybody = credentials -> new Principal(
                ((Credentials.Password) credentials).username(), Set.of("admin"));
        AdminAuthentication auth = new AdminAuthentication(
                new SecurityConfig(everybody, AccessPolicy.allowEverything(), null, true), true);

        for (int i = 0; i < 5_000; i++) {
            allowed(auth.authenticate(basic("user-" + i, "password-" + i), session()));
        }

        assertTrue(auth.rememberedCount() <= 1024,
                "remembered " + auth.rememberedCount() + " verifications");
    }

    @Test
    @DisplayName("credentials that differ only in where the user name ends key differently")
    void theKeyCannotBeConfused() {
        // Two credentials that put the boundary in a different place must key differently. As it
        // happens BasicCredentials already forbids a colon in a user name, so a naive
        // name + ":" + password would survive this; the key is length-prefixed anyway, so that it
        // does not quietly depend on a rule enforced in another class for another reason.
        AtomicInteger admitted = new AtomicInteger();
        Authenticator everybody = credentials -> {
            admitted.incrementAndGet();
            return new Principal(((Credentials.Password) credentials).username(), Set.of("admin"));
        };
        AdminAuthentication auth = new AdminAuthentication(
                new SecurityConfig(everybody, AccessPolicy.allowEverything(), null, true), true);

        assertEquals("ab", allowed(auth.authenticate(basic("ab", ":c"), session())).name());
        assertEquals("a", allowed(auth.authenticate(basic("a", "b::c"), session())).name());

        assertEquals(2, admitted.get());
        assertEquals(2, auth.rememberedCount());
    }

}
