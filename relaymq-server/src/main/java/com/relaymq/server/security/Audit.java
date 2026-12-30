package com.relaymq.server.security;

import com.relaymq.server.LogText;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/**
 * The security log.
 *
 * <p>Separate from the broker's own logging and under its own logger name, so that it can be routed
 * somewhere with a different retention from ordinary operational noise. Someone investigating an
 * incident wants these lines and not the other ten thousand.
 *
 * <p>Nothing here ever takes a credential. The only way a password reaches a log is if something
 * logs a {@code Connect} command, which is why its {@code toString} redacts.
 *
 * <p>Nothing a caller chose is printed as it came, either. Whoever adds a line passes each such field
 * through {@link LogText#value}, and free text through {@link LogText#text} and at the end of the line,
 * where there is no field after it to be mistaken for.
 */
public final class Audit {

    public static final String LOGGER_NAME = "com.relaymq.audit";

    private static final Logger LOG = System.getLogger(LOGGER_NAME);

    private Audit() {
    }

    public static void authenticated(String sessionId, String remote, Principal principal,
                                    boolean encrypted) {
        LOG.log(Level.INFO, "auth ok session={0} remote={1} principal={2} roles={3} tls={4}",
                sessionId, remote, LogText.value(principal.name()), principal.roles(), encrypted);
    }

    /**
     * A failed attempt, with the broker's own reason.
     *
     * <p>The reason recorded here is the specific one — unknown user, wrong password — which the
     * client is never told. Knowing which it was is exactly what an operator needs and exactly what
     * an attacker must not have.
     */
    public static void authenticationFailed(String sessionId, String remote, String reason) {
        LOG.log(Level.WARNING, "auth failed session={0} remote={1} reason={2}",
                sessionId, remote, LogText.text(reason));
    }

    /**
     * Somebody has been wrong too often, and will not be listened to for a while.
     *
     * @param user     who they said they were, or null when it is the address that is limited
     * @param refused  how many were turned away, unlooked at, during the wait before this one
     */
    static void loginLimited(String address, String user, int failures, long seconds, int refused) {
        LOG.log(Level.WARNING, "login limited remote={0} user={1} failures={2} wait={3}s refused={4}",
                address, user == null ? "(any)" : LogText.value(user), failures, seconds, refused);
    }

    /**
     * Somebody signed in to the console, and was given a session of it.
     *
     * <p>The session named here is the one named when it ends, and by everything administered from the
     * console in between. The {@code auth ok} line beside it belongs to the one request, and is not
     * written at all for a password proved a moment ago.
     */
    public static void signedIn(String sessionId, String remote, Principal principal) {
        LOG.log(Level.INFO, "console signed in session={0} remote={1} principal={2}",
                sessionId, remote, LogText.value(principal.name()));
    }

    public static void signedOut(String sessionId, String remote, Principal principal) {
        LOG.log(Level.INFO, "console signed out session={0} remote={1} principal={2}",
                sessionId, remote, LogText.value(principal.name()));
    }

    public static void denied(String sessionId, Principal principal, Permission permission,
                              String queue) {
        LOG.log(Level.WARNING, "denied session={0} principal={1} permission={2} queue={3}",
                sessionId, principal == null ? "(none)" : LogText.value(principal.name()),
                permission.wireName(), LogText.value(queue));
    }

    /**
     * An administrative operation that succeeded.
     *
     * <p>Successes are logged here as well as refusals, because purging a queue or reloading the
     * user file is exactly the kind of act that has to be attributable afterwards. A log that
     * records only what was refused cannot answer "who emptied this queue".
     */
    public static void administered(String sessionId, Principal principal, String operation,
                                    String target, String outcome) {
        LOG.log(Level.INFO, "admin session={0} principal={1} operation={2} target={3} outcome={4}",
                sessionId, principal == null ? "(none)" : LogText.value(principal.name()),
                operation, LogText.value(target), LogText.text(outcome));
    }

    public static void refused(String sessionId, String remote, String reason) {
        LOG.log(Level.WARNING, "refused session={0} remote={1} reason={2}",
                sessionId, remote, LogText.text(reason));
    }
}
