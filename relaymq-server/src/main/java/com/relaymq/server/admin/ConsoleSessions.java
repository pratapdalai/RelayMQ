package com.relaymq.server.admin;

import com.relaymq.server.security.Principal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.LongSupplier;

/**
 * Who is signed in to the console, and until when.
 *
 * <p>A person signs in once, with the password every other client uses, and the browser is given a
 * token to show in its place. The token stands for a verification that already happened: it carries
 * the {@link Principal} the {@link com.relaymq.server.security.Authenticator} named and decides
 * nothing itself, so what that principal may do is still the policy's answer, asked on each request.
 *
 * <h2>When one ends</h2>
 *
 * <p>When its owner signs out; when nothing has used it for {@link #IDLE}, or it is
 * {@link #LIFETIME} old however busy it has been; when the broker stops, since none is written down;
 * and when the user file is re-read. An account taken away has to stop working at that moment and not
 * whenever its owner next closes a browser. That last one ends every session there is, whoever's line
 * changed: all it costs the others is to sign in again.
 *
 * <h2>What is kept</h2>
 *
 * <p>A digest of each token and never the token, so that a heap dump of the broker does not sign
 * anybody in. An ordinary digest is enough here, where it would not be for a password: there is no
 * wordlist for 256 random bits.
 */
final class ConsoleSessions {

    /** How long one lasts with nobody using it. A page that is open and in view is using it. */
    static final Duration IDLE = Duration.ofMinutes(30);

    /** How long one lasts at all, which is a working day and not a month on a spare monitor. */
    static final Duration LIFETIME = Duration.ofHours(12);

    /**
     * How many one person may have. Past it, the one of theirs least recently used gives way.
     *
     * <p>Theirs, and nobody else's: any account at all can open these as fast as it can ask, and
     * one that may only look must not be able to sign an administrator out by doing so.
     */
    static final int MOST_EACH = 20;

    private static final int TOKEN_BYTES = 32;

    /**
     * Somebody signed in.
     *
     * @param id what the session is called, by the page and in the audit log. Not a secret, and
     *           worth nothing without the token.
     */
    record SignedIn(String id, Principal principal) {
    }

    /** @param token what to give the browser, which is not kept and cannot be asked for again */
    record Opened(String token, SignedIn who) {
    }

    private static final class Entry {
        private final SignedIn who;
        private final long generation;
        private final long openedAt;
        private long usedAt;

        private Entry(SignedIn who, long generation, long now) {
            this.who = who;
            this.generation = generation;
            this.openedAt = now;
            this.usedAt = now;
        }
    }

    private final LongSupplier generation;
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    private final Map<String, Entry> sessions = new HashMap<>();

    /** @param generation which user file is in force, from the authenticator */
    ConsoleSessions(LongSupplier generation, Clock clock) {
        this.generation = Objects.requireNonNull(generation, "generation");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Signs somebody in.
     *
     * @param verifiedUnder the generation read <em>before</em> the password was checked. One read
     *                      afterwards could belong to a file that no longer has the account.
     */
    synchronized Opened open(Principal principal, long verifiedUnder) {
        byte[] bytes = new byte[TOKEN_BYTES];
        random.nextBytes(bytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);

        sessions.values().removeIf(this::isOver);
        List<Map.Entry<String, Entry>> theirs = sessions.entrySet().stream()
                .filter(entry -> entry.getValue().who.principal().name().equals(principal.name()))
                .toList();
        if (theirs.size() >= MOST_EACH) {
            theirs.stream()
                    .min(Comparator.comparingLong(entry -> entry.getValue().usedAt))
                    .map(Map.Entry::getKey)
                    .ifPresent(sessions::remove);
        }
        SignedIn who = new SignedIn(UUID.randomUUID().toString(), principal);
        sessions.put(digest(token), new Entry(who, verifiedUnder, clock.millis()));
        return new Opened(token, who);
    }

    /** Who a token belongs to, if its session is not over. Asking counts as using it. */
    synchronized Optional<SignedIn> find(String token) {
        if (token == null) {
            return Optional.empty();
        }
        String key = digest(token);
        Entry found = sessions.get(key);
        if (found == null) {
            return Optional.empty();
        }
        if (isOver(found)) {
            sessions.remove(key);
            return Optional.empty();
        }
        found.usedAt = clock.millis();
        return Optional.of(found.who);
    }

    /** Signs somebody out. Says who it was, or nothing if the token was no longer worth anything. */
    synchronized Optional<SignedIn> close(String token) {
        Optional<SignedIn> owner = find(token);
        if (owner.isPresent()) {
            sessions.remove(digest(token));
        }
        return owner;
    }

    private boolean isOver(Entry session) {
        long now = clock.millis();
        return session.generation != generation.getAsLong()
                || now - session.usedAt >= IDLE.toMillis()
                || now - session.openedAt >= LIFETIME.toMillis();
    }

    synchronized int size() {
        return sessions.size();
    }

    private static String digest(String token) {
        try {
            return Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256")
                    .digest(token.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JVM has SHA-256", e);
        }
    }

    /**
     * The value of one cookie among those a browser sent.
     *
     * @param headers every {@code Cookie} header on the request, or null when there is none. A
     *                browser sends what every other service on this host has set as well, whatever
     *                port it was on, so the name has to match whole.
     */
    static String cookie(List<String> headers, String name) {
        if (headers == null) {
            return null;
        }
        for (String header : headers) {
            for (String pair : header.split(";")) {
                int equals = pair.indexOf('=');
                if (equals > 0 && pair.substring(0, equals).strip().equals(name)) {
                    return pair.substring(equals + 1).strip();
                }
            }
        }
        return null;
    }
}
