package com.relaymq.server.security;

import java.time.Clock;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * How fast anybody may be wrong about a password.
 *
 * <p>A guess costs this broker a key derivation and the person making it next to nothing, so without
 * a limit the only thing between a weak password and a patient stranger is the number of cores the
 * broker has. After a few failures each further guess has to wait, twice as long as the last, and
 * while it waits no password is looked at.
 *
 * <h2>Whose failures are counted together</h2>
 *
 * <p>Those of one user from one address. By user alone would be simpler and would hand everybody who
 * can reach the port a way to lock an administrator, or the application a business runs on, out of
 * its own broker by being wrong on its behalf. By address alone would let one misconfigured service
 * shut out every other on the same machine.
 *
 * <p>Then there is somebody at one address who tries a common password on every name there is. So an
 * address has a count of its own, {@link #NAMES_EACH} times as high, and what goes on it is the
 * failures each name was allowed before it had to wait. A service that is wrong for a week puts
 * no more on it than that, and does not in the end use up the allowance of its neighbours.
 *
 * <h2>What this does not do</h2>
 *
 * <p>Guesses at one user from a great many addresses are each counted where they came from. Counting
 * them together is the lock described above. And clients that all arrive from one address, because
 * something in front of the broker forwards them, are one address here.
 *
 * <p>Held in memory and nowhere else, so a restart forgets it, and so does re-reading the user file:
 * an operator who has just put a password right should not have to wait to see it work.
 */
public final class LoginLimit {

    /** How many failures cost nothing, which is somebody trying each password they might have used. */
    public static final int DEFAULT_FAILURES = 5;

    /** The value that means no limit at all. */
    public static final int UNLIMITED = 0;

    /** How many names one address may use up the free failures of. */
    static final int NAMES_EACH = 10;

    static final Duration FIRST_WAIT = Duration.ofSeconds(1);

    /** Long enough for a dozen guesses an hour, short enough to sit out once the cause is fixed. */
    static final Duration LONGEST_WAIT = Duration.ofMinutes(5);

    /** How long after the last failure they are all forgotten. */
    static final Duration FORGOTTEN_AFTER = Duration.ofHours(1);

    /** The most counts kept. Past it the one longest without a failure is dropped. */
    static final int MOST_KEPT = 10_000;

    /** A name may be as long as a frame. Past this, names that begin alike are counted as one. */
    private static final int LONGEST_NAME = 255;

    /** @param user null for everything the address has done */
    private record Who(String address, String user) {
    }

    private static final class Count {
        private int failures;
        private long failedAt;
        private long waitUntil;
        private int turnedAway;
    }

    private final int allowed;
    private final Clock clock;
    private final Map<Who, Count> counts = new HashMap<>();

    /** @param allowed how many failures cost nothing, or {@link #UNLIMITED} */
    public LoginLimit(int allowed) {
        this(allowed, Clock.systemUTC());
    }

    public LoginLimit(int allowed, Clock clock) {
        if (allowed < 0) {
            throw new IllegalArgumentException("the failures allowed must not be negative, but was "
                    + allowed + "; " + UNLIMITED + " means no limit");
        }
        this.allowed = allowed;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** One password about to be looked at. Exactly one of its two endings must be reported. */
    final class Attempt {
        private final Who who;
        private final boolean waitedAsUser;
        private final boolean waitedAsAddress;

        private Attempt(Who who, boolean waitedAsUser, boolean waitedAsAddress) {
            this.who = who;
            this.waitedAsUser = waitedAsUser;
            this.waitedAsAddress = waitedAsAddress;
        }

        /**
         * The password was right, and the user starts again from nothing.
         *
         * <p>The address does not. Somebody with an account of their own could otherwise sign in to it
         * between guesses at everybody else's.
         */
        void succeeded() {
            synchronized (LoginLimit.this) {
                counts.remove(who);
                release(new Who(who.address(), null), waitedAsAddress);
            }
        }

        /** The broker could not tell. Nothing is counted, and whoever is next need not wait. */
        void abandoned() {
            synchronized (LoginLimit.this) {
                release(who, waitedAsUser);
                release(new Who(who.address(), null), waitedAsAddress);
            }
        }

        /** The password was wrong, or there is no such user, which are counted alike. */
        void failed() {
            synchronized (LoginLimit.this) {
                Count user = countOf(who);
                if (user.failures < allowed) {
                    fail(new Who(who.address(), null), allowed * (long) NAMES_EACH);
                }
                fail(who, allowed);
            }
        }
    }

    /**
     * Asks to have a password looked at.
     *
     * <p>Past the free failures this takes the turn as well as asking for it: until the attempt is
     * over nobody else gets one. Otherwise a hundred connections that had all waited out the same
     * second would have a hundred guesses between them.
     *
     * @param remote where from, as a socket address prints itself
     * @throws TooManyAttemptsException if there have been too many failures to look at another yet
     */
    synchronized Attempt begin(String remote, String user) throws TooManyAttemptsException {
        Who who = who(remote, user);
        refuseIfWaiting(who);
        return new Attempt(who, takeTurn(who, allowed),
                takeTurn(new Who(who.address(), null), allowed * (long) NAMES_EACH));
    }

    /**
     * Refuses exactly when {@link #begin} would, and takes no turn.
     *
     * <p>For something that remembers passwords already proved. It has to ask before looking, or the
     * difference between "not yet" and "welcome" would tell a guesser they had the right one.
     */
    public synchronized void check(String remote, String user) throws TooManyAttemptsException {
        refuseIfWaiting(who(remote, user));
    }

    /** Forgets every failure. */
    public synchronized void forget() {
        counts.clear();
    }

    synchronized int size() {
        return counts.size();
    }

    private void refuseIfWaiting(Who who) throws TooManyAttemptsException {
        if (allowed == UNLIMITED) {
            return;
        }
        refuse(who, "too many failed attempts to sign in as this user from this address");
        refuse(new Who(who.address(), null), "too many failed attempts to sign in from this address");
    }

    private void refuse(Who who, String why) throws TooManyAttemptsException {
        Count count = live(who);
        long left = count == null ? 0 : count.waitUntil - clock.millis();
        // More than the longest wait there is means the clock has been put back.
        if (left > 0 && left <= LONGEST_WAIT.toMillis()) {
            count.turnedAway++;
            throw new TooManyAttemptsException(why, Duration.ofMillis(left));
        }
    }

    private boolean takeTurn(Who who, long free) {
        Count count = live(who);
        if (count == null || count.failures < free) {
            return false;
        }
        count.waitUntil = clock.millis() + waitAfter(count.failures, free);
        return true;
    }

    private void release(Who who, boolean held) {
        Count count = counts.get(who);
        if (held && count != null) {
            count.waitUntil = 0;
        }
    }

    private void fail(Who who, long free) {
        if (allowed == UNLIMITED) {
            return;
        }
        Count count = countOf(who);
        long now = clock.millis();
        count.failures++;
        count.failedAt = now;
        if (count.failures >= free) {
            long wait = waitAfter(count.failures, free);
            count.waitUntil = now + wait;
            // Once for each wait and not for each refusal: being refused is cheap, and a log that
            // took a line for every one would be something to fill.
            Audit.loginLimited(who.address(), who.user(), count.failures, wait / 1000,
                    count.turnedAway);
            count.turnedAway = 0;
        }
    }

    private static long waitAfter(int failures, long free) {
        long doublings = Math.min(failures - free, 20);
        return Math.min(FIRST_WAIT.toMillis() << doublings, LONGEST_WAIT.toMillis());
    }

    /** What is known about somebody, unless it is so long ago that it no longer counts. */
    private Count live(Who who) {
        Count count = counts.get(who);
        if (count != null && isForgotten(count)) {
            counts.remove(who);
            return null;
        }
        return count;
    }

    private Count countOf(Who who) {
        Count count = live(who);
        if (count == null) {
            makeRoom();
            count = new Count();
            count.failedAt = clock.millis();
            counts.put(who, count);
        }
        return count;
    }

    /** Looks at every count, which is nothing beside the derivation that led here. */
    private void makeRoom() {
        if (counts.size() < MOST_KEPT) {
            return;
        }
        counts.values().removeIf(this::isForgotten);
        if (counts.size() >= MOST_KEPT) {
            counts.entrySet().stream()
                    .min(Comparator.comparingLong(entry -> entry.getValue().failedAt))
                    .map(Map.Entry::getKey)
                    .ifPresent(counts::remove);
        }
    }

    private boolean isForgotten(Count count) {
        return clock.millis() - count.failedAt >= FORGOTTEN_AFTER.toMillis();
    }

    private static Who who(String remote, String user) {
        return new Who(addressOf(remote),
                user.length() <= LONGEST_NAME ? user : user.substring(0, LONGEST_NAME));
    }

    /**
     * The machine a connection came from, out of {@code host/address:port}.
     *
     * <p>Without the port, which is new with every connection. Of an IPv6 address, only the half that
     * names the network: whoever has one address on it has all eighteen quintillion.
     */
    static String addressOf(String remote) {
        String address = remote.substring(remote.lastIndexOf('/') + 1);
        if (address.startsWith("[")) {
            int end = address.indexOf(']');
            String[] groups = address.substring(1, end < 0 ? address.length() : end).split(":", -1);
            return groups.length < 8 ? address
                    : String.join(":", groups[0], groups[1], groups[2], groups[3]) + "::/64";
        }
        int port = address.lastIndexOf(':');
        return port < 0 ? address : address.substring(0, port);
    }

    @Override
    public String toString() {
        return allowed == UNLIMITED ? "LoginLimit[off]" : "LoginLimit[" + allowed + "]";
    }
}
