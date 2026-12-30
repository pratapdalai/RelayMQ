package com.relaymq.server.admin;

import com.relaymq.server.TestClock;
import com.relaymq.server.security.Principal;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** How long somebody stays signed in to the console, and everything that ends it. */
class ConsoleSessionsTest {

    private static final Principal ALICE = new Principal("alice", Set.of("admin"));
    private static final Principal BOB = new Principal("bob", Set.of("watcher"));

    private final TestClock clock = TestClock.startingAt(1_000_000);
    private final AtomicLong userFile = new AtomicLong(7);
    private final ConsoleSessions sessions = new ConsoleSessions(userFile::get, clock);

    private String open(Principal principal) {
        return sessions.open(principal, 7).token();
    }

    private Optional<Principal> find(String token) {
        return sessions.find(token).map(ConsoleSessions.SignedIn::principal);
    }

    private void pass(Duration time) {
        clock.advance(time);
    }

    @Test
    @DisplayName("a token is whoever it was given to, and no other token is anybody")
    void aTokenBelongsToOnePerson() {
        String alice = open(ALICE);
        String bob = open(BOB);

        assertEquals(Optional.of(ALICE), find(alice));
        assertEquals(Optional.of(BOB), find(bob));
        assertEquals(Optional.empty(), sessions.find(alice + "x"));
        assertEquals(Optional.empty(), sessions.find(""));
        assertEquals(Optional.empty(), sessions.find(null));
    }

    @Test
    @DisplayName("tokens are long, and never the same twice")
    void tokensCannotBeGuessed() {
        Set<String> tokens = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            String token = open(ALICE);
            // 32 bytes in base64. A shorter one would still be unique a hundred times over.
            assertEquals(43, token.length(), token);
            tokens.add(token);
        }
        assertEquals(100, tokens.size());
    }

    @Test
    @DisplayName("a session nobody uses ends, and one in use does not")
    void anIdleSessionEnds() {
        String used = open(ALICE);
        String left = open(BOB);

        pass(ConsoleSessions.IDLE.minusMillis(1));
        assertEquals(Optional.of(ALICE), find(used));
        pass(Duration.ofMillis(1));

        assertEquals(Optional.of(ALICE), find(used));
        assertEquals(Optional.empty(), sessions.find(left));
    }

    @Test
    @DisplayName("a session ends at its lifetime, however busy it has been")
    void aBusySessionEndsToo() {
        String token = open(ALICE);
        Duration step = Duration.ofMinutes(10);
        for (Duration age = step; age.compareTo(ConsoleSessions.LIFETIME) < 0; age = age.plus(step)) {
            pass(step);
            assertEquals(Optional.of(ALICE), find(token), "at " + age);
        }

        pass(step);

        assertEquals(Optional.empty(), sessions.find(token));
    }

    @Test
    @DisplayName("re-reading the user file ends every session")
    void aReloadEndsThemAll() {
        String alice = open(ALICE);
        String bob = open(BOB);

        userFile.incrementAndGet();

        assertEquals(Optional.empty(), sessions.find(alice));
        assertEquals(Optional.empty(), sessions.find(bob));
    }

    @Test
    @DisplayName("a password checked against the old user file does not open a session under the new one")
    void aReloadDuringSigningInEndsIt() {
        userFile.incrementAndGet();

        assertEquals(Optional.empty(), find(open(ALICE)));
    }

    @Test
    @DisplayName("signing out ends one session, and says whose it was once")
    void signingOutEndsOne() {
        String here = open(ALICE);
        String there = open(ALICE);

        assertEquals(Optional.of(ALICE), sessions.close(here).map(ConsoleSessions.SignedIn::principal));

        assertEquals(Optional.empty(), sessions.find(here));
        assertEquals(Optional.empty(), sessions.close(here));
        assertEquals(Optional.of(ALICE), find(there));
    }

    @Test
    @DisplayName("somebody who opens too many loses their own oldest, and nobody else's")
    void theyAreBoundedForEachPerson() {
        String admin = open(ALICE);
        pass(Duration.ofSeconds(1));
        String first = open(BOB);
        pass(Duration.ofSeconds(1));
        String second = open(BOB);
        pass(Duration.ofSeconds(1));
        find(first);
        for (int i = 2; i < ConsoleSessions.MOST_EACH; i++) {
            open(BOB);
        }
        assertEquals(1 + ConsoleSessions.MOST_EACH, sessions.size());

        open(BOB);

        assertEquals(1 + ConsoleSessions.MOST_EACH, sessions.size());
        assertEquals(Optional.of(BOB), find(first), "used since the second one was");
        assertEquals(Optional.empty(), find(second));
        assertEquals(Optional.of(ALICE), find(admin), "older than any of them, and not theirs");
    }

    @Test
    @DisplayName("a session has a name that is not its token, and keeps it")
    void aSessionHasAName() {
        ConsoleSessions.Opened opened = sessions.open(ALICE, 7);

        assertEquals(opened.who(), sessions.find(opened.token()).orElseThrow());
        assertEquals(Optional.empty(), sessions.find(opened.who().id()));
        assertNotEquals(opened.who().id(), sessions.open(ALICE, 7).who().id());
    }

    @Test
    @DisplayName("sessions that are over are forgotten, and not only refused")
    void theDeadAreForgotten() {
        for (int i = 0; i < 10; i++) {
            open(ALICE);
        }
        pass(ConsoleSessions.IDLE);

        open(BOB);

        assertEquals(1, sessions.size());
    }

    @Test
    @DisplayName("the cookie is found among those of every other service on the host")
    void readsItsOwnCookie() {
        assertEquals("abc", ConsoleSessions.cookie(
                List.of("theme=dark; relaymq-9900=abc; relaymq-9901=xyz"), "relaymq-9900"));
        assertEquals("abc", ConsoleSessions.cookie(
                List.of("theme=dark", "relaymq-9900=abc"), "relaymq-9900"));
        assertNull(ConsoleSessions.cookie(List.of("not-relaymq-9900=abc"), "relaymq-9900"));
        assertNull(ConsoleSessions.cookie(List.of("relaymq-9900; ;=;"), "relaymq-9900"));
        assertNull(ConsoleSessions.cookie(null, "relaymq-9900"));
        assertTrue(ConsoleSessions.cookie(List.of("relaymq-9900="), "relaymq-9900").isEmpty());
    }
}
