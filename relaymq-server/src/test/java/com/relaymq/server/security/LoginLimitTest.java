package com.relaymq.server.security;

import com.relaymq.server.TestClock;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** How often a password may be wrong, for whom, and what that costs whoever was not guessing. */
class LoginLimitTest {

    private static final String HERE = "/10.0.0.7:51000";
    private static final String THERE = "/10.0.0.8:51000";

    private final TestClock clock = TestClock.startingAt(1_000_000);
    private final LoginLimit limit = new LoginLimit(3, clock);

    private void fail(String remote, String user) throws TooManyAttemptsException {
        limit.begin(remote, user).failed();
    }

    private void fail(String remote, String user, int times) throws TooManyAttemptsException {
        for (int i = 0; i < times; i++) {
            fail(remote, user);
        }
    }

    private long waitOf(String remote, String user) {
        return assertThrows(TooManyAttemptsException.class, () -> limit.begin(remote, user),
                user + " from " + remote + " was let through").retryAfterSeconds();
    }

    private void isLetThrough(String remote, String user) {
        assertDoesNotThrow(() -> limit.begin(remote, user).abandoned());
    }

    @Test
    @DisplayName("the first few failures cost nothing, and then each costs twice the last")
    void theWaitDoubles() throws Exception {
        fail(HERE, "admin", 3);

        for (long expected : new long[] {1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300}) {
            assertEquals(expected, waitOf(HERE, "admin"));
            clock.advance(Duration.ofSeconds(expected).minusMillis(1));
            assertEquals(1, waitOf(HERE, "admin"), "a moment early is early");
            clock.advance(Duration.ofMillis(1));
            fail(HERE, "admin");
        }
    }

    @Test
    @DisplayName("being refused is not another failure")
    void refusalsAreNotCounted() throws Exception {
        fail(HERE, "admin", 3);
        for (int i = 0; i < 100; i++) {
            assertEquals(1, waitOf(HERE, "admin"));
        }

        clock.advance(Duration.ofSeconds(1));

        isLetThrough(HERE, "admin");
    }

    @Test
    @DisplayName("nobody is kept out by somebody else being wrong")
    void onlyTheGuesserWaits() throws Exception {
        fail(HERE, "admin", 3);

        isLetThrough(THERE, "admin");
        isLetThrough(HERE, "warehouse");
        assertEquals(1, waitOf("/10.0.0.7:51999", "admin"), "a new connection is not somebody new");
    }

    @Test
    @DisplayName("getting it right wipes out having got it wrong")
    void successStartsAgain() throws Exception {
        fail(HERE, "admin", 2);
        limit.begin(HERE, "admin").succeeded();
        fail(HERE, "admin", 2);
        isLetThrough(HERE, "admin");

        fail(HERE, "admin");
        clock.advance(Duration.ofSeconds(1));
        limit.begin(HERE, "admin").succeeded();

        fail(HERE, "admin", 2);
        isLetThrough(HERE, "admin");
    }

    @Test
    @DisplayName("somebody trying every name there is runs out too, whatever they may sign in to")
    void anAddressHasALimitOfItsOwn() throws Exception {
        for (int i = 0; i < 3 * LoginLimit.NAMES_EACH; i++) {
            isLetThrough(HERE, "warehouse");
            fail(HERE, "name-" + i);
            if (i < 3 * LoginLimit.NAMES_EACH - 1) {
                // An account of their own, used between guesses, must not buy more of them.
                limit.begin(HERE, "warehouse").succeeded();
            }
        }

        assertEquals(1, waitOf(HERE, "name-new"));
        assertEquals(1, waitOf(HERE, "warehouse"));
        isLetThrough(THERE, "name-new");

        clock.advance(Duration.ofSeconds(1));
        fail(HERE, "name-new");
        assertEquals(2, waitOf(HERE, "warehouse"));
    }

    @Test
    @DisplayName("one service that is wrong for ever does not use up its neighbours' tries")
    void oneMisconfiguredServiceDoesNotShutOutTheRest() throws Exception {
        fail(HERE, "misconfigured", 3);
        for (int i = 0; i < 500; i++) {
            clock.advance(LoginLimit.LONGEST_WAIT);
            fail(HERE, "misconfigured");
            isLetThrough(HERE, "warehouse");
        }
    }

    @Test
    @DisplayName("when the wait is over one of those waiting gets the try, and not all of them")
    void oneTurnAtATime() throws Exception {
        fail(HERE, "admin", 4 - 1);
        clock.advance(Duration.ofSeconds(1));

        LoginLimit.Attempt first = limit.begin(HERE, "admin");
        waitOf(HERE, "admin");
        first.failed();
        assertEquals(2, waitOf(HERE, "admin"));

        clock.advance(Duration.ofSeconds(2));
        LoginLimit.Attempt undecided = limit.begin(HERE, "admin");
        waitOf(HERE, "admin");
        undecided.abandoned();
        isLetThrough(HERE, "admin");
    }

    @Test
    @DisplayName("many connections at once from one application with the right password all get in")
    void aBurstOfGoodLoginsIsNotSlowed() throws Exception {
        fail(HERE, "warehouse", 2);
        LoginLimit.Attempt[] burst = new LoginLimit.Attempt[50];
        for (int i = 0; i < burst.length; i++) {
            burst[i] = limit.begin(HERE, "warehouse");
        }
        for (LoginLimit.Attempt attempt : burst) {
            attempt.succeeded();
        }
        isLetThrough(HERE, "warehouse");
    }

    @Test
    @DisplayName("asking whether to look says what trying would, and does not use up the try")
    void checkingIsNotTrying() throws Exception {
        fail(HERE, "admin", 3);
        assertThrows(TooManyAttemptsException.class, () -> limit.check(HERE, "admin"));

        clock.advance(Duration.ofSeconds(1));

        limit.check(HERE, "admin");
        limit.check(HERE, "admin");
        isLetThrough(HERE, "admin");
    }

    @Test
    @DisplayName("failures are forgotten after an hour without another, and all at once when told")
    void failuresAreForgotten() throws Exception {
        fail(HERE, "admin", 2);
        clock.advance(LoginLimit.FORGOTTEN_AFTER.minusMillis(1));
        fail(HERE, "admin");
        waitOf(HERE, "admin");

        clock.advance(LoginLimit.FORGOTTEN_AFTER);
        fail(HERE, "admin", 2);
        isLetThrough(HERE, "admin");

        fail(HERE, "admin");
        limit.forget();
        isLetThrough(HERE, "admin");
        assertEquals(0, limit.size());
    }

    @Test
    @DisplayName("a clock put back does not keep anybody out until it catches up")
    void theClockMayGoBack() throws Exception {
        fail(HERE, "admin", 3);
        clock.advance(Duration.ofDays(-1));

        isLetThrough(HERE, "admin");
    }

    @Test
    @DisplayName("what is remembered is bounded, and what goes is what was longest ago")
    void memoryIsBounded() throws Exception {
        fail("/first:1", "old", 3);
        clock.advance(Duration.ofMillis(1));
        fail("/second:1", "recent", 3);
        clock.advance(Duration.ofMillis(1));
        // Four counts are held by now, a user's and an address's for each of them. Room for all but
        // the first two of those.
        for (int i = 0; i < (LoginLimit.MOST_KEPT - 2) / 2; i++) {
            fail("/10.1." + i / 250 + "." + i % 250 + ":1", "x");
        }

        assertEquals(LoginLimit.MOST_KEPT, limit.size());
        isLetThrough("/first:1", "old");
        waitOf("/second:1", "recent");
    }

    @Test
    @DisplayName("a name as long as a frame is not kept, and is still limited")
    void longNamesAreCounted() throws Exception {
        String name = "n".repeat(60_000);
        fail(HERE, name, 3);
        waitOf(HERE, name);
        waitOf(HERE, name + "another");
        isLetThrough(HERE, "n".repeat(254));
    }

    @Test
    @DisplayName("switched off, nothing is counted")
    void offIsOff() throws Exception {
        LoginLimit off = new LoginLimit(LoginLimit.UNLIMITED, clock);
        for (int i = 0; i < 1_000; i++) {
            off.begin(HERE, "admin").failed();
        }
        off.check(HERE, "admin");
        off.begin(HERE, "admin").succeeded();
        assertEquals(0, off.size());
        assertThrows(IllegalArgumentException.class, () -> new LoginLimit(-1));
    }

    @Test
    @DisplayName("an address is the machine: no port, and of IPv6 only the network")
    void whatAnAddressIs() {
        assertEquals("10.0.0.7", LoginLimit.addressOf("/10.0.0.7:51000"));
        assertEquals("10.0.0.7", LoginLimit.addressOf("client.example/10.0.0.7:51000"));
        assertEquals("10.0.0.7", LoginLimit.addressOf("10.0.0.7"));
        assertEquals("2001:db8:0:7::/64", LoginLimit.addressOf("/[2001:db8:0:7:1:2:3:4]:51000"));
        assertEquals("2001:db8:0:7::/64", LoginLimit.addressOf("/[2001:db8:0:7:9:9:9:9%eth0]:1"));
        assertEquals("(unknown)", LoginLimit.addressOf("(unknown)"));
        assertEquals("", LoginLimit.addressOf(""));
    }

    @Test
    @DisplayName("the caller is told how long, and not whether the user exists")
    void whatTheCallerIsTold() throws Exception {
        fail(HERE, "admin", 3);
        TooManyAttemptsException one = assertThrows(TooManyAttemptsException.class,
                () -> limit.begin(HERE, "admin"));
        assertTrue(one.clientMessage().endsWith("; try again in 1 second"), one.clientMessage());

        clock.advance(Duration.ofSeconds(1));
        fail(HERE, "admin");
        TooManyAttemptsException two = assertThrows(TooManyAttemptsException.class,
                () -> limit.begin(HERE, "admin"));
        assertTrue(two.clientMessage().endsWith("; try again in 2 seconds"), two.clientMessage());
    }
}
