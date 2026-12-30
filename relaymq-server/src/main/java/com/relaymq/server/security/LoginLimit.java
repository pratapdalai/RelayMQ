package com.relaymq.server.security;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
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
 * <p>Then there is somebody at one address who tries a common password on every name there is, and
 * somebody guessing at a user who signs in from there all day, which clears that user's failures as
 * fast as they are made. So an address has a count of its own, {@link #NAMES_EACH} times as high. It
 * is of the <em>different</em> wrong ones tried in the last hour, and that is what tells a guesser
 * from a service with an old password: the service says the same thing every time. However long it
 * goes on it is one, and does not use up the allowance of its neighbours.
 *
 * <p>Every different one is put on the address, a guess at a user who has to wait already as well.
 * One guess after another at one user does not come to that many in an hour. Left off, they would be free to
 * whoever first repeats an old guess until the user has to wait.
 *
 * <h2>What this does not do</h2>
 *
 * <p>Guesses at one user from a great many addresses are each counted where they came from. Counting
 * them together is the lock described above. And clients that all arrive from one address, because
 * something in front of the broker forwards them, are one address here.
 *
 * <p>Nor is a guess counted before it has been looked at. As many as the broker has threads to look
 * with can be under way when the last free one fails, and those are had on top.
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

    /** What an address is allowed at the least: more than one user can be guessed at in an hour. */
    static final int LEAST_FOR_AN_ADDRESS = 30;

    static final Duration FIRST_WAIT = Duration.ofSeconds(1);

    /** Long enough for a dozen guesses an hour, short enough to sit out once the cause is fixed. */
    static final Duration LONGEST_WAIT = Duration.ofMinutes(5);

    /** How long after the last failure a user's are forgotten, and how long an address's each last. */
    static final Duration FORGOTTEN_AFTER = Duration.ofHours(1);

    /** The most counts kept. Past it the one longest without a failure is dropped. */
    static final int MOST_KEPT = 10_000;

    /** A name may be as long as a frame. Past this, names that begin alike are counted as one. */
    private static final int LONGEST_NAME = 255;

    /** What an attempt holds when there was nobody to be let in ahead of. */
    private static final long NO_TURN = Long.MIN_VALUE;

    /** @param user null for everything the address has done */
    private record Who(String address, String user) {
    }

    private static final class Count {
        private int failures;
        private long failedAt;
        private long waitUntil;
        private int turnedAway;

        /** Of an address, what was tried there and when. Null for a user. */
        private Map<String, Long> tried;
    }

    private final int allowed;
    private final long allowedAnAddress;
    private final Clock clock;
    private final CredentialDigest digest = new CredentialDigest();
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
        this.allowedAnAddress = Math.max(LEAST_FOR_AN_ADDRESS, allowed * (long) NAMES_EACH);
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** One password about to be looked at. Exactly one of its three endings must be reported. */
    final class Attempt {
        private final Who who;
        private final Who address;
        private final long userTurn;
        private final long addressTurn;

        private Attempt(Who who, Who address, long userTurn, long addressTurn) {
            this.who = who;
            this.address = address;
            this.userTurn = userTurn;
            this.addressTurn = addressTurn;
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
                release(address, addressTurn);
            }
        }

        /** Nothing was found out. Nothing is counted, and whoever is next need not wait. */
        void abandoned() {
            synchronized (LoginLimit.this) {
                release(who, userTurn);
                release(address, addressTurn);
            }
        }

        /**
         * The password was wrong, or there is no such user, which are counted alike.
         *
         * @param offered stands for the name and the password, the same for the same two
         */
        void failed(String offered) {
            if (allowed == UNLIMITED) {
                return;
            }
            List<Runnable> lines = new ArrayList<>(2);
            synchronized (LoginLimit.this) {
                // First, because this may not be put on the address, or the address may have come
                // back under its limit meanwhile. Nobody else there is to wait for it then.
                release(address, addressTurn);
                if (countOf(address).tried.putIfAbsent(offered, clock.millis()) == null) {
                    fail(address, allowedAnAddress, lines);
                }
                fail(who, allowed, lines);
            }
            // Not while holding the lock. A log that somebody has stopped reading blocks whoever
            // writes to it, and every login there is comes through here.
            lines.forEach(Runnable::run);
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
        Who who = new Who(addressOf(remote),
                user.length() <= LONGEST_NAME ? user : user.substring(0, LONGEST_NAME));
        Who address = new Who(who.address(), null);
        if (allowed == UNLIMITED) {
            return new Attempt(who, address, NO_TURN, NO_TURN);
        }
        refuse(who, "too many failed attempts to sign in as this user from this address");
        refuse(address, "too many failed attempts to sign in from this address");
        return new Attempt(who, address, takeTurn(who, allowed),
                takeTurn(address, allowedAnAddress));
    }

    /** What makes the name an {@linkplain Attempt#failed attempt that failed} is told by. */
    CredentialDigest digest() {
        return digest;
    }

    /** Forgets every failure. */
    public synchronized void forget() {
        counts.clear();
    }

    synchronized int size() {
        return counts.size();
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

    /** @return what the wait was set to, which is what the turn is known by, or {@link #NO_TURN} */
    private long takeTurn(Who who, long free) {
        Count count = live(who);
        if (count == null || count.failures < free) {
            return NO_TURN;
        }
        count.waitUntil = clock.millis() + waitAfter(count.failures, free);
        return count.waitUntil;
    }

    /** Gives a turn back, unless there has been a failure since and the wait is no longer the turn's. */
    private void release(Who who, long turn) {
        Count count = counts.get(who);
        if (turn != NO_TURN && count != null && count.waitUntil == turn) {
            count.waitUntil = 0;
        }
    }

    private void fail(Who who, long free, List<Runnable> lines) {
        Count count = countOf(who);
        long now = clock.millis();
        count.failures = count.tried == null ? count.failures + 1 : count.tried.size();
        count.failedAt = now;
        if (count.failures >= free) {
            long wait = waitAfter(count.failures, free);
            count.waitUntil = now + wait;
            // Once for each wait and not for each refusal: being refused is cheap, and a log that
            // took a line for every one would be something to fill.
            int failures = count.failures;
            int refused = count.turnedAway;
            lines.add(() -> Audit.loginLimited(who.address(), who.user(), failures, wait / 1000,
                    refused));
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
        if (count != null && count.tried != null) {
            long now = clock.millis();
            // Later than now is from before the clock was put back, and would be kept until it had
            // caught up.
            count.tried.replaceAll((offered, at) -> Math.min(at, now));
            count.tried.values().removeIf(at -> now - at >= FORGOTTEN_AFTER.toMillis());
            count.failures = count.tried.size();
        }
        return count;
    }

    private Count countOf(Who who) {
        Count count = live(who);
        if (count == null) {
            makeRoom();
            count = new Count();
            count.failedAt = clock.millis();
            count.tried = who.user() == null ? new HashMap<>() : null;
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
