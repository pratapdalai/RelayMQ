package com.relaymq.server.security;

import com.relaymq.server.LogLines;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The whole of every line, because where a caller's text ends is part of what the line says. */
class AuditTest {

    /** A name the user file would allow in part, and an authenticator of somebody else's entirely. */
    private static final Principal WHO = new Principal("a b\nc", Set.of("admin"));
    private static final String NAMED = "\"a b\\nc\"";

    @Test
    @DisplayName("every line names whoever it is about in one field, and what they chose in another")
    void everyFieldIsOneField() {
        try (LogLines log = new LogLines(Audit.LOGGER_NAME)) {
            Audit.authenticated("s1", "r", WHO, true);
            Audit.authenticationFailed("s2", "r", "no such user 'x\ny'");
            Audit.loginLimited("r", "x y", 5, 1, 0);
            Audit.loginLimited("r", null, 50, 1, 0);
            Audit.loginLimited("r", "(any)", 5, 1, 0);
            Audit.signedIn("s3", "r", WHO);
            Audit.signedOut("s3", "r", WHO);
            Audit.denied("s4", WHO, Permission.PUT, "Q\nR");
            Audit.denied("s4", null, Permission.PUT, "ORDERS");
            Audit.administered("s5", WHO, "purge", "Q outcome=0", "x\ny");
            Audit.administered("s5", null, "purge", "ORDERS", "3 message(s)");
            Audit.refused("s6", "r", "promotion refused: x\ny");

            assertEquals(List.of(
                    "INFO auth ok session=s1 remote=r principal=" + NAMED + " roles=[admin] tls=true",
                    "WARNING auth failed session=s2 remote=r reason=no such user 'x\\ny'",
                    "WARNING login limited remote=r user=\"x y\" failures=5 wait=1s refused=0",
                    "WARNING login limited remote=r user=(any) failures=50 wait=1s refused=0",
                    "WARNING login limited remote=r user=\"(any)\" failures=5 wait=1s refused=0",
                    "INFO console signed in session=s3 remote=r principal=" + NAMED,
                    "INFO console signed out session=s3 remote=r principal=" + NAMED,
                    "WARNING denied session=s4 principal=" + NAMED + " permission=put queue=\"Q\\nR\"",
                    "WARNING denied session=s4 principal=(none) permission=put queue=ORDERS",
                    "INFO admin session=s5 principal=" + NAMED
                            + " operation=purge target=\"Q outcome=0\" outcome=x\\ny",
                    "INFO admin session=s5 principal=(none) operation=purge target=ORDERS"
                            + " outcome=3 message(s)",
                    "WARNING refused session=s6 remote=r reason=promotion refused: x\\ny"),
                    log.with());
        }
    }
}
