package com.relaymq.server.security;

import com.relaymq.protocol.Credentials;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Reading the user file, and refusing what it should refuse. */
class PasswordFileAuthenticatorTest {

    private static final int FAST = 10_000;

    @TempDir
    Path tempDir;

    private Path userFile(String contents) throws IOException {
        Path file = Files.createTempFile(tempDir, "users", null);
        Files.writeString(file, contents);
        return file;
    }

    private static String entry(String name, String password, String roles) {
        return name + ":" + PasswordHash.hash(password.toCharArray(), FAST) + ":" + roles;
    }

    @Test
    @DisplayName("a known user with the right password is authenticated")
    void authenticatesAKnownUser() throws Exception {
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(userFile(
                entry("alice", "alice-password", "producer,consumer") + "\n"
                        + entry("bob", "bob-password", "consumer") + "\n"));

        assertEquals(2, authenticator.userCount());
        Principal alice = authenticator.authenticate(
                Credentials.password("alice", "alice-password".toCharArray()));
        assertEquals("alice", alice.name());
        assertEquals(Set.of("producer", "consumer"), alice.roles());
        assertFalse(alice.isAnonymous());
        assertFalse(alice.isSystem());
    }

    @Test
    @DisplayName("every successful reload advances the generation")
    void aReloadAdvancesTheGeneration() throws Exception {
        Path file = userFile(entry("alice", "alice-password", "producer") + "\n");
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(file);
        long before = authenticator.generation();

        Files.writeString(file, entry("alice", "a-new-password", "producer") + "\n");
        assertEquals(1, authenticator.reload());

        // Anything that remembers the result of an authentication watches this number to find out
        // whether what it remembers is still true. A reload that did not advance it would leave a
        // revoked password working until some cache happened to expire -- and it would do so
        // through the very command an operator runs to take that password away.
        assertTrue(authenticator.generation() > before,
                "generation stayed at " + authenticator.generation());
    }

    @Test
    @DisplayName("a reload that fails leaves the generation alone")
    void aFailedReloadDoesNotAdvanceTheGeneration() throws Exception {
        Path file = userFile(entry("alice", "alice-password", "producer") + "\n");
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(file);
        long before = authenticator.generation();

        Files.writeString(file, "this is not a user file\n");
        assertThrows(IOException.class, authenticator::reload);

        // The table that was in force still is, so everything remembered about it is still true.
        // Advancing here would discard every remembered verification on every broken edit of the
        // file, which is the moment an operator least wants to be locked out of their own console.
        assertEquals(before, authenticator.generation());
    }

    @Test
    @DisplayName("somebody let in stays current while their line says the same, and no longer")
    void whoIsStillCurrent() throws Exception {
        String alice = entry("alice", "alice-password", "producer");
        String bob = entry("bob", "bob-password", "consumer");
        Path file = userFile(alice + "\n" + bob + "\n");
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(file);
        Principal in = authenticator.authenticate(
                Credentials.password("alice", "alice-password".toCharArray()));
        assertTrue(authenticator.isCurrent(in));

        Files.writeString(file, "# moved\n" + alice + "\n");
        authenticator.reload();
        authenticator.reload();
        assertTrue(authenticator.isCurrent(in), "only somebody else's line went");

        Files.writeString(file, entry("alice", "alice-password", "producer") + "\n");
        authenticator.reload();
        assertFalse(authenticator.isCurrent(in), "another hash is another password, for all it knows");
        Principal again = authenticator.authenticate(
                Credentials.password("alice", "alice-password".toCharArray()));
        assertEquals(in, again, "nothing in who they are says so");
        assertTrue(authenticator.isCurrent(again));

        Files.writeString(file, bob + "\n");
        authenticator.reload();
        assertFalse(authenticator.isCurrent(again));
    }

    @Test
    @DisplayName("an unknown user and a wrong password are refused identically")
    void refusalsAreIndistinguishable() throws Exception {
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(
                userFile(entry("alice", "alice-password", "producer") + "\n"));

        AuthenticationException wrongPassword = assertThrows(AuthenticationException.class,
                () -> authenticator.authenticate(
                        Credentials.password("alice", "not-her-password".toCharArray())));
        AuthenticationException noSuchUser = assertThrows(AuthenticationException.class,
                () -> authenticator.authenticate(
                        Credentials.password("mallory", "any-password".toCharArray())));

        // What the client is told is identical. Telling them apart would let user names be
        // enumerated without ever guessing a password.
        assertEquals(wrongPassword.clientMessage(), noSuchUser.clientMessage());

        // What the broker records is not, because an operator needs to know which it was.
        assertTrue(wrongPassword.getMessage().contains("wrong password"), wrongPassword.getMessage());
        assertTrue(noSuchUser.getMessage().contains("no such user"), noSuchUser.getMessage());
    }

    @Test
    @DisplayName("a connection with no credentials is refused when the broker has a user file")
    void anonymousIsRefused() throws Exception {
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(
                userFile(entry("alice", "alice-password", "producer") + "\n"));

        assertTrue(authenticator.requiresCredentials());
        assertThrows(AuthenticationException.class,
                () -> authenticator.authenticate(Credentials.anonymous()));
    }

    @Test
    @DisplayName("a password offered to a broker with no user file is refused, not ignored")
    void anonymousBrokerRefusesAPassword() {
        Authenticator anonymous = Authenticator.allowAnonymous();
        assertFalse(anonymous.requiresCredentials());

        AuthenticationException refusal = assertThrows(AuthenticationException.class,
                () -> anonymous.authenticate(
                        Credentials.password("alice", "alice-password".toCharArray())));
        // The client is told the real reason here, because it is a configuration mistake on their
        // side rather than a failed guess, and silence would let them believe it was checked.
        assertTrue(refusal.clientMessage().contains("cannot verify"), refusal.clientMessage());
    }

    @Test
    @DisplayName("a user file that cannot be trusted is refused at load")
    void refusesBrokenFiles() throws IOException {
        String good = entry("alice", "alice-password", "producer");

        assertRefusedFile("alice:only-two-fields", "two fields");
        assertRefusedFile("alice:" + PasswordHash.hash("p".toCharArray(), FAST) + ":a:b",
                "four fields");
        assertRefusedFile(":" + PasswordHash.hash("p".toCharArray(), FAST) + ":role", "no name");
        assertRefusedFile("alice:not-a-hash:producer", "a hash that is not one");
        assertRefusedFile("alice:pbkdf2-sha256$1$c2FsdA==$aGFzaA==:producer", "a weakened cost");
        assertRefusedFile(good + "\n" + entry("alice", "other", "consumer"), "a duplicate user");
        assertRefusedFile("# nothing but a comment\n", "no users");
    }

    @Test
    @DisplayName("the broker's reserved names cannot be users")
    void reservedNamesAreRefused() throws IOException {
        // A user called 'system' would inherit everything the broker grants itself.
        assertRefusedFile(entry("system", "a-password", "producer"), "the system name");
        assertRefusedFile(entry("anonymous", "a-password", "producer"), "the anonymous name");
    }

    @Test
    @DisplayName("comments, blank lines and whitespace are tolerated")
    void toleratesFormatting() throws Exception {
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(userFile("""
                # the users
                
                """ + entry("alice", "alice-password", " producer , consumer ") + """
                
                # trailing comment
                """));

        Principal alice = authenticator.authenticate(
                Credentials.password("alice", "alice-password".toCharArray()));
        assertEquals(Set.of("producer", "consumer"), alice.roles(),
                "roles should be trimmed rather than taken with their spaces");
    }

    @Test
    @DisplayName("a user with no roles authenticates and is permitted nothing")
    void aUserWithNoRoles() throws Exception {
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(
                userFile(entry("newcomer", "a-password", "") + "\n"));

        Principal principal = authenticator.authenticate(
                Credentials.password("newcomer", "a-password".toCharArray()));
        assertEquals(Set.of(), principal.roles());

        AccessPolicy policy = AccessPolicy.of(java.util.List.of(
                AccessPolicy.rule("producer", "*", Permission.PUT)));
        assertFalse(policy.isAllowed(principal, Permission.PUT, "ORDERS"));
    }

    @Test
    @DisplayName("reloading replaces the users, and a broken file leaves them alone")
    void reloadIsAllOrNothing() throws Exception {
        Path file = userFile(entry("alice", "alice-password", "producer") + "\n");
        PasswordFileAuthenticator authenticator = PasswordFileAuthenticator.load(file);

        Files.writeString(file, entry("bob", "bob-password", "consumer") + "\n");
        authenticator.reload();
        assertEquals("bob", authenticator.authenticate(
                Credentials.password("bob", "bob-password".toCharArray())).name());
        assertThrows(AuthenticationException.class, () -> authenticator.authenticate(
                Credentials.password("alice", "alice-password".toCharArray())));

        // A file that does not parse must not take the working set down with it.
        Files.writeString(file, "bob:broken\n");
        assertThrows(IOException.class, authenticator::reload);
        assertEquals("bob", authenticator.authenticate(
                        Credentials.password("bob", "bob-password".toCharArray())).name(),
                "a failed reload should leave the previous users in place");
    }

    private void assertRefusedFile(String contents, String why) throws IOException {
        Path file = userFile(contents);
        IOException failure = assertThrows(IOException.class,
                () -> PasswordFileAuthenticator.load(file), "should have refused " + why);
        assertFalse(failure.getMessage().isBlank(), "the refusal should say what is wrong");
    }
}
