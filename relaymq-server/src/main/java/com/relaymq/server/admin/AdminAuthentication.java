package com.relaymq.server.admin;

import com.relaymq.protocol.Credentials;
import com.relaymq.server.Session;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TooManyAttemptsException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Decides who an HTTP request to the administration API belongs to.
 *
 * <p>HTTP Basic, checked against the <em>same</em> {@link com.relaymq.server.security.Authenticator}
 * every other client goes through. That is the point of the whole arrangement: a name and password
 * that work in the browser work on the wire, the roles behind them are the same roles, and a purge
 * done from a console lands in the audit log beside one done from the CLI. Nothing here grants
 * anything -- it produces a {@link Principal}, and {@link com.relaymq.server.CommandHandler} decides
 * what that principal may do, exactly as it does for a connection.
 *
 * <h2>Basic, and nothing cleverer</h2>
 *
 * <p>For a script, a password on every request is the whole of it: nothing to issue, expire or
 * revoke. That has one real cost, the derivation, which is paid below. A person at the console sends
 * theirs once, through here like everybody else's, and {@link ConsoleSessions} remembers that this
 * class accepted it -- so there is still one answer to "who is this", and it is given here.
 *
 * <h2>A password still may not cross a network in the clear</h2>
 *
 * <p>{@link com.relaymq.server.CommandHandler} refuses a password offered on an unencrypted
 * connection unless the operator set {@code allowPasswordsOverPlaintext}, and so does this, for the
 * same reason and <em>before</em> the password is checked: verifying a password that anybody on the
 * path has already read would confirm to them that the one they read is the right one. An HTTP
 * console is in fact the worse case, because Basic re-sends the password on every request where the
 * wire protocol sends it once per connection -- so an endpoint that quietly waived the rule would be
 * the largest plaintext-password exposure in the product, reached by opening a browser.
 *
 * <h2>Why verifications are remembered, and for how long</h2>
 *
 * <p>Checking a password costs one PBKDF2 derivation at
 * {@link com.relaymq.server.security.PasswordHash#DEFAULT_ITERATIONS} iterations -- measured at
 * about 95&nbsp;ms on the machine this was written on, which is the price the algorithm is chosen
 * for. A connection pays it once. A Basic client pays it per request, and a console that refreshes
 * a few panels would spend most of a core on re-deriving a password it already proved a second ago,
 * on a two-thread pool that would then be the broker's slowest endpoint by three orders of
 * magnitude.
 *
 * <p>So a successful verification is remembered for {@link #DEFAULT_CACHE_DURATION}, keyed by an
 * HMAC of the credential under a key made fresh at startup. Three things about that are deliberate:
 *
 * <ul>
 *   <li><strong>An HMAC, not a hash.</strong> A plain digest of a password is a password waiting
 *       for a wordlist, and a heap dump would hand over every one of them. Under a random key that
 *       exists only in this process, a captured table is worth nothing without the key -- and
 *       anything holding the key already holds the live passwords anyway.
 *   <li><strong>The {@linkplain com.relaymq.server.security.Authenticator#generation() generation}
 *       is part of what is remembered.</strong> A reload of the user file changes it, so every
 *       remembered verification stops counting the instant an account is revoked. Without that, a
 *       cache would quietly give a revoked password up to a whole cache duration of extra life, and
 *       it would do so through the very command an operator runs to take it away. This is why the
 *       cache is safe at all, and the reason it does not matter which path ran the reload: the
 *       counter lives in the user store, not in HTTP.
 *   <li><strong>Only successes are remembered.</strong> Caching a refusal would make guessing cheap
 *       after the first attempt, and the cost of a wrong password is the one defence a password
 *       file has.
 * </ul>
 *
 * <p>A hit therefore writes no {@code auth ok} line, so the audit log records verifications rather
 * than requests. Attribution does not depend on it: every administrative action is logged with its
 * principal by the command handler, whether the password was re-derived for it or not.
 */
public final class AdminAuthentication {

    /** What a browser is told to prompt for. */
    public static final String REALM = "RelayMQ";

    /**
     * The {@code WWW-Authenticate} value sent with a 401.
     *
     * <p>{@code charset="UTF-8"} because RFC 7617 says a client may otherwise encode a non-ASCII
     * password however it likes, and a password that works in one browser and not another is an
     * unanswerable support call.
     */
    public static final String CHALLENGE = "Basic realm=\"" + REALM + "\", charset=\"UTF-8\"";

    /**
     * How long a verified credential is trusted without being re-derived.
     *
     * <p>Short enough that it is not a session, long enough to carry a console's refresh. A
     * revocation does not wait for it; see the class notes on the generation.
     */
    public static final Duration DEFAULT_CACHE_DURATION = Duration.ofSeconds(30);

    /**
     * A ceiling on remembered verifications, past which the table is emptied.
     *
     * <p>Crude on purpose. The table is a saving, not a record of anything, so throwing all of it
     * away costs one derivation per user still active and cannot make an answer wrong. The point is
     * only that a stream of distinct credentials cannot grow it without limit.
     */
    private static final int MAX_REMEMBERED = 1024;

    private static final String CLIENT_ID = "admin-api";
    private static final String HMAC = "HmacSHA256";

    private final SecurityConfig security;
    private final boolean encrypted;
    private final Duration cacheDuration;
    private final Clock clock;

    private final SecretKeySpec cacheKey;
    private final Map<String, Verified> remembered = new ConcurrentHashMap<>();

    private record Verified(Principal principal, long generation, long expiresAtMillis) {
    }

    /** What a request's credentials turned out to be worth. */
    public sealed interface Outcome {

        /** The request belongs to this principal, and its session has been marked with it. */
        record Allowed(Principal principal) implements Outcome {
        }

        /**
         * The request does not get in.
         *
         * @param status    the HTTP status
         * @param message   what the client is told, which for a credential failure is never specific
         * @param challenge whether to send {@link #CHALLENGE}, inviting the client to try again
         * @param retryAfterSeconds when it is worth asking again, or 0 if waiting will not help
         */
        record Refused(int status, String message, boolean challenge, long retryAfterSeconds)
                implements Outcome {

            Refused(int status, String message, boolean challenge) {
                this(status, message, challenge, 0);
            }
        }
    }

    /**
     * @param security  the broker's own security configuration, not a copy of it
     * @param encrypted whether <em>this endpoint</em> is served over TLS. Not whether the broker's
     *                  wire port is: a TLS wire listener says nothing about an admin port, and
     *                  reading one for the other is how a plaintext console comes to believe it is
     *                  protected.
     */
    public AdminAuthentication(SecurityConfig security, boolean encrypted) {
        this(security, encrypted, DEFAULT_CACHE_DURATION, Clock.systemUTC());
    }

    public AdminAuthentication(SecurityConfig security, boolean encrypted, Duration cacheDuration,
                               Clock clock) {
        this.security = Objects.requireNonNull(security, "security");
        this.encrypted = encrypted;
        this.cacheDuration = Objects.requireNonNull(cacheDuration, "cacheDuration");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (cacheDuration.isNegative()) {
            throw new IllegalArgumentException("cacheDuration must not be negative");
        }
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        this.cacheKey = new SecretKeySpec(key, HMAC);
        Arrays.fill(key, (byte) 0);
    }

    /**
     * Authenticates one request.
     *
     * <p>On success the session is {@linkplain Session#markConnected marked}, so that what comes
     * back is a session the command handler will accept rather than a principal a caller still has
     * to remember to install.
     *
     * @param authorization the request's {@code Authorization} header, or null
     * @param session       a fresh session carrying this request's origin and encryption
     */
    public Outcome authenticate(String authorization, Session session) {
        BasicCredentials.Parsed parsed = BasicCredentials.parse(authorization);
        return switch (parsed) {
            case BasicCredentials.Parsed.Malformed malformed -> {
                // No challenge. A client whose header this broker could not read is not a client
                // waiting to be asked for a password; it is one with a bug, and answering 401 would
                // have it send the same unreadable header again.
                Audit.refused(session.sessionId(), session.remoteAddress(), malformed.reason());
                yield new Outcome.Refused(400, malformed.reason(), false);
            }
            case BasicCredentials.Parsed.None ignored -> withoutCredentials(session);
            case BasicCredentials.Parsed.Credential credential ->
                    withPassword(credential.password(), session);
        };
    }

    private Outcome withoutCredentials(Session session) {
        if (security.authenticator().requiresCredentials()) {
            return new Outcome.Refused(401, "this broker requires a user name and password", true);
        }
        // Still through the authenticator rather than straight to Principal.anonymous(): an
        // authenticator that accepts no credentials is the one that gets to say what that means.
        try {
            Principal principal = security.authenticator().authenticate(Credentials.anonymous());
            return allow(principal, session);
        } catch (AuthenticationException e) {
            Audit.authenticationFailed(session.sessionId(), session.remoteAddress(), e.getMessage());
            return new Outcome.Refused(401, e.clientMessage(), true);
        }
    }

    private Outcome withPassword(Credentials.Password offered, Session session) {
        try {
            if (!acceptsPasswords()) {
                Audit.refused(session.sessionId(), session.remoteAddress(),
                        "a password was offered to an unencrypted admin endpoint");
                // 403 and not 401: the credential is not being questioned, the channel is, and a
                // client told 401 would simply ask the user to type the password again. Not 426
                // either, which is HTTP's "switch protocols" -- no browser implements the upgrade to
                // TLS that status would be pointing at, so it would read as a dead end.
                return new Outcome.Refused(403,
                        "this broker will not accept a password on an unencrypted connection; "
                                + "serve the admin API over TLS, or set allowPasswordsOverPlaintext "
                                + "if the network in front of it is already protected", false);
            }

            // Before what is remembered is looked at. A password somebody else proved a moment ago is
            // in there, and answering for it now would tell a guesser which of their guesses it was.
            security.logins().check(session.remoteAddress(), offered.username());

            long generation = security.authenticator().generation();
            String key = fingerprint(offered);
            Verified hit = remembered.get(key);
            if (hit != null) {
                if (hit.generation() == generation
                        && clock.millis() < hit.expiresAtMillis()) {
                    return allow(hit.principal(), session);
                }
                // Read once and dropped, so a credential that stopped being valid does not sit in
                // the table being re-examined and re-rejected for the rest of the process's life.
                remembered.remove(key, hit);
            }

            Principal principal;
            try {
                principal = security.authenticate(offered, session.remoteAddress());
            } catch (TooManyAttemptsException e) {
                throw e;
            } catch (AuthenticationException e) {
                // The real reason to the audit log, the general one to the client -- the same split
                // the wire protocol makes, so that a browser cannot be used to tell an unknown user
                // from a wrong password.
                Audit.authenticationFailed(session.sessionId(), session.remoteAddress(),
                        e.getMessage());
                return new Outcome.Refused(401, e.clientMessage(), true);
            }

            remember(key, principal, generation);
            Audit.authenticated(session.sessionId(), session.remoteAddress(), principal, encrypted);
            return allow(principal, session);
        } catch (TooManyAttemptsException e) {
            return new Outcome.Refused(429, e.clientMessage(), false, e.retryAfterSeconds());
        } finally {
            // The request is answered; this copy of the password has no further use.
            offered.clear();
        }
    }

    /** Lets in somebody whose password was accepted when they signed in to the console. */
    Outcome alreadyKnown(Principal principal, Session session) {
        return allow(principal, session);
    }

    /** Whether a password sent here would be looked at, or refused for how it arrived. */
    boolean acceptsPasswords() {
        return encrypted || security.allowPasswordsOverPlaintext();
    }

    private Outcome allow(Principal principal, Session session) {
        session.markConnected(CLIENT_ID, principal);
        return new Outcome.Allowed(principal);
    }

    private void remember(String key, Principal principal, long generation) {
        if (cacheDuration.isZero()) {
            return;
        }
        if (remembered.size() >= MAX_REMEMBERED) {
            remembered.clear();
        }
        remembered.put(key, new Verified(principal, generation,
                clock.millis() + cacheDuration.toMillis()));
    }

    /**
     * A key for one credential that cannot be turned back into it.
     *
     * <p>The user name is length-prefixed rather than joined to the password with a separator. As
     * things stand {@link BasicCredentials} will not produce a user name containing a colon, so a
     * separator would in fact be unambiguous -- but it would be unambiguous because of a rule in
     * another class, written for another reason, and a key that let two credentials collide would
     * let one user's verification answer for another user's request. It is not a property to hold
     * by coincidence.
     */
    private String fingerprint(Credentials.Password offered) {
        byte[] passwordBytes = offered.passwordBytes();
        try {
            Mac mac = Mac.getInstance(HMAC);
            mac.init(cacheKey);
            byte[] name = offered.username().getBytes(StandardCharsets.UTF_8);
            mac.update(new byte[] {
                    (byte) (name.length >>> 24), (byte) (name.length >>> 16),
                    (byte) (name.length >>> 8), (byte) name.length});
            mac.update(name);
            mac.update(passwordBytes);
            return Base64.getEncoder().encodeToString(mac.doFinal());
        } catch (GeneralSecurityException e) {
            // HmacSHA256 is required of every Java platform, so this cannot happen on a working JVM;
            // it is not downgraded to "no caching" because a security primitive that has gone missing
            // is not a condition to carry on quietly through.
            throw new IllegalStateException("this JVM cannot compute " + HMAC, e);
        } finally {
            Arrays.fill(passwordBytes, (byte) 0);
        }
    }

    /** How many verifications are currently remembered. For the tests and for a metric later. */
    public int rememberedCount() {
        return remembered.size();
    }
}
