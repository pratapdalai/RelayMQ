package com.relaymq.server.security;

import com.relaymq.protocol.Credentials;

import java.io.IOException;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * How the broker decides who may connect and what they may do.
 *
 * <h2>The combination this refuses to start with</h2>
 *
 * <p>Requiring credentials, with no TLS, and without the operator having said in so many words that
 * plaintext passwords are acceptable, is refused at startup. Every connection to such a broker would
 * fail at the first command, so the alternative is a process that looks healthy to its monitoring
 * and is unusable by its clients. The two ways out are both deliberate: configure TLS, or pass the
 * flag whose name says what it costs.
 *
 * @param logins how often a password may be wrong. Here, with the authenticator, because every
 *               listener is given this one object: a guess counts the same whichever port it came in
 *               by, and a guesser who is stopped on one gains nothing by moving to the next.
 */
public record SecurityConfig(
        Authenticator authenticator,
        AccessPolicy policy,
        TlsConfig tls,
        boolean allowPasswordsOverPlaintext,
        LoginLimit logins) {

    /** With the usual limit on failed logins. */
    public SecurityConfig(Authenticator authenticator, AccessPolicy policy, TlsConfig tls,
                          boolean allowPasswordsOverPlaintext) {
        this(authenticator, policy, tls, allowPasswordsOverPlaintext,
                new LoginLimit(LoginLimit.DEFAULT_FAILURES));
    }

    public SecurityConfig {
        Objects.requireNonNull(authenticator, "authenticator");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(logins, "logins");

        if (authenticator.requiresCredentials() && tls == null && !allowPasswordsOverPlaintext) {
            throw new IllegalArgumentException(
                    "this broker requires credentials but has no TLS, so every password would "
                            + "cross the network in the clear and every connection would be "
                            + "refused. Configure TLS, or set allowPasswordsOverPlaintext if the "
                            + "network between clients and broker is already protected.");
        }
        if (tls != null) {
            tls.requireUsable();
        }
    }

    /**
     * No authentication and no authorization.
     *
     * <p>What the tests and a local development broker use. Named so that it is obvious in a
     * configuration dump and cannot be arrived at by leaving something out.
     */
    public static SecurityConfig insecureDevelopment() {
        return new SecurityConfig(
                Authenticator.allowAnonymous(), AccessPolicy.allowEverything(), null, false);
    }

    /** Authentication and authorization, over TLS. */
    public static SecurityConfig of(Authenticator authenticator, AccessPolicy policy, TlsConfig tls) {
        return new SecurityConfig(authenticator, policy, tls, false);
    }

    public SecurityConfig withTls(TlsConfig tls) {
        return new SecurityConfig(authenticator, policy, tls, allowPasswordsOverPlaintext, logins);
    }

    public SecurityConfig withPolicy(AccessPolicy policy) {
        return new SecurityConfig(authenticator, policy, tls, allowPasswordsOverPlaintext, logins);
    }

    public SecurityConfig withAuthenticator(Authenticator authenticator) {
        return new SecurityConfig(authenticator, policy, tls, allowPasswordsOverPlaintext, logins);
    }

    public SecurityConfig withLoginLimit(LoginLimit logins) {
        return new SecurityConfig(authenticator, policy, tls, allowPasswordsOverPlaintext, logins);
    }

    /**
     * Finds out who somebody is, or refuses to look.
     *
     * <p>The way every listener asks. Going to {@link #authenticator()} for it instead would be a port
     * on which passwords can be guessed without limit.
     *
     * @param remote where the credentials came from, as a socket address prints itself
     * @throws TooManyAttemptsException if this caller has been wrong too often to be looked at yet
     * @throws AuthenticationException  if the credentials are not accepted
     */
    public Principal authenticate(Credentials credentials, String remote)
            throws AuthenticationException {
        return authenticate(credentials, remote, () -> null);
    }

    /**
     * The same, for a caller that remembers passwords it has already had proved.
     *
     * <p>It is asked what it remembers as part of the attempt and not before one. A guesser who has to
     * wait would otherwise learn the right password by being let in with it, or have as many guesses at
     * the end of a wait as there are threads to put them to the memory.
     *
     * @param remembered whose password this is known to be, or null to have it looked at
     */
    public Principal authenticate(Credentials credentials, String remote,
                                  Supplier<Principal> remembered) throws AuthenticationException {
        if (!(credentials instanceof Credentials.Password password)
                || !authenticator.requiresCredentials()) {
            Principal known = remembered.get();
            return known != null ? known : authenticator.authenticate(credentials);
        }
        LoginLimit.Attempt attempt = logins.begin(remote, password.username());
        try {
            Principal known = remembered.get();
            if (known != null) {
                // Not a success: nothing was proved that was not before. A page asking every second
                // would otherwise give a guesser beside it five free guesses in each of them.
                attempt.abandoned();
                return known;
            }
            Principal principal = authenticator.authenticate(credentials);
            attempt.succeeded();
            return principal;
        } catch (AuthenticationException e) {
            attempt.failed(logins.digest().of(password));
            throw e;
        } catch (RuntimeException | Error e) {
            attempt.abandoned();
            throw e;
        }
    }

    /**
     * Accepts passwords on an unencrypted connection.
     *
     * <p>Only reasonable where something else already encrypts the path, such as a service mesh or a
     * VPN. On an open network this hands every password to anything that can see the traffic.
     */
    public SecurityConfig allowingPasswordsOverPlaintext() {
        return new SecurityConfig(authenticator, policy, tls, true, logins);
    }

    public boolean isEncrypted() {
        return tls != null;
    }

    /** Whether this configuration protects anything at all; false for the development default. */
    public boolean isEnforcing() {
        return authenticator.requiresCredentials() || !policy.isUnrestricted();
    }

    /** What a reload found. {@code -1} for a part that has no file behind it. */
    public record ReloadReport(int users, int rules) {

        /** Whether anything at all was re-read. */
        public boolean reloadedAnything() {
            return users >= 0 || rules >= 0;
        }
    }

    /**
     * Re-reads whichever of the user file and the policy file exist.
     *
     * <p>The two are reloaded independently and each is all-or-nothing, so a broken policy file
     * leaves the old policy in force rather than taking the users down with it. Both are reported,
     * including which of them there was nothing to re-read, so the answer to "did my change take
     * effect" is never inferred from silence.
     *
     * @throws IOException if a file exists but could not be read or parsed; what was already in
     *                     force stays in force
     */
    public ReloadReport reload() throws IOException {
        int users = authenticator.isReloadable() ? authenticator.reload() : -1;
        if (users >= 0) {
            // What was wrong a moment ago may be right now, and it is usually why this was asked for.
            logins.forget();
        }
        int rules = policy.isReloadable() ? policy.reload() : -1;
        return new ReloadReport(users, rules);
    }
}
