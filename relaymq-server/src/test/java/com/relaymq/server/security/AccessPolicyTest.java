package com.relaymq.server.security;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the policy permits, and more importantly what it does not. */
class AccessPolicyTest {

    @TempDir
    Path tempDir;

    private static Principal with(String... roles) {
        return new Principal("someone", Set.of(roles));
    }

    @Test
    @DisplayName("nothing is permitted that no rule permits")
    void deniesByDefault() {
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("producer", "ORDERS", Permission.PUT)));
        Principal producer = with("producer");

        assertTrue(policy.isAllowed(producer, Permission.PUT, "ORDERS"));
        // Everything the one rule does not say.
        assertFalse(policy.isAllowed(producer, Permission.CONSUME, "ORDERS"));
        assertFalse(policy.isAllowed(producer, Permission.BROWSE, "ORDERS"));
        assertFalse(policy.isAllowed(producer, Permission.ADMIN, "ORDERS"));
        assertFalse(policy.isAllowed(producer, Permission.PUT, "PAYROLL"));
        assertFalse(policy.isAllowed(with("consumer"), Permission.PUT, "ORDERS"));
        assertFalse(policy.isAllowed(with(), Permission.PUT, "ORDERS"));
    }

    @Test
    @DisplayName("an empty policy permits nothing at all")
    void emptyPolicyPermitsNothing() {
        AccessPolicy policy = AccessPolicy.denyEverything();
        for (Permission permission : Permission.values()) {
            assertFalse(policy.isAllowed(with("anything"), permission, "ORDERS"));
        }
    }

    @Test
    @DisplayName("a filter is covered when every topic it takes in is")
    void topicsThatAFilterTakesIn() {
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("below", "orders/*", Permission.CONSUME),
                AccessPolicy.rule("root", "orders", Permission.CONSUME),
                AccessPolicy.rule("written", "orders/#", Permission.CONSUME),
                AccessPolicy.rule("all", "*", Permission.CONSUME),
                AccessPolicy.rule("audit", "$audit/#", Permission.CONSUME)));

        assertEquals("orders", policy.lacksOnTopics(with("below"), Permission.CONSUME, "orders/#"));
        assertEquals("orders/#", policy.lacksOnTopics(with("root"), Permission.CONSUME, "orders/#"));
        assertNull(policy.lacksOnTopics(with("below", "root"), Permission.CONSUME, "orders/#"));
        assertNull(policy.lacksOnTopics(with("written"), Permission.CONSUME, "orders/#"));
        assertNull(policy.lacksOnTopics(with("all"), Permission.CONSUME, "orders/#"));
        assertNull(policy.lacksOnTopics(with("all"), Permission.CONSUME, "#"));
        for (String filter : List.of("orders/eu", "orders/+", "orders/+/#", "orders/eu/#")) {
            assertNull(policy.lacksOnTopics(with("below"), Permission.CONSUME, filter), filter);
        }
        // Another's rule that is the filter, and one of theirs that is for something else.
        assertEquals("orders", policy.lacksOnTopics(with("below", "x"), Permission.CONSUME, "orders/#"));
        assertEquals("orders/#", policy.lacksOnTopics(with("written"), Permission.PUT, "orders/#"));
        assertEquals("orders/eu",
                policy.lacksOnTopics(with("written"), Permission.CONSUME, "orders/eu"));

        assertEquals("$audit/#", policy.lacksOnTopics(with("all"), Permission.CONSUME, "$audit/#"));
        assertNull(policy.lacksOnTopics(with("audit"), Permission.CONSUME, "$audit/#"));
        assertNull(AccessPolicy.allowEverything()
                .lacksOnTopics(with(), Permission.CONSUME, "orders/#"));
        assertNull(policy.lacksOnTopics(Principal.system(), Permission.CONSUME, "orders/#"));
    }

    @Test
    @DisplayName("a trailing star covers a prefix and nothing above it")
    void prefixWildcard() {
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("team", "ORDERS.", Permission.PUT),
                AccessPolicy.rule("team", "SHIP.*", Permission.PUT)));
        Principal team = with("team");

        assertTrue(policy.isAllowed(team, Permission.PUT, "SHIP.EU"));
        assertTrue(policy.isAllowed(team, Permission.PUT, "SHIP."));
        assertTrue(policy.isAllowed(team, Permission.PUT, "SHIP.EU.DLQ"));
        assertFalse(policy.isAllowed(team, Permission.PUT, "SHIPPING"),
                "a prefix rule for 'SHIP.' must not reach 'SHIPPING'");
        assertFalse(policy.isAllowed(team, Permission.PUT, "SHIP"));

        // The exact rule stays exact: it is not quietly a prefix.
        assertTrue(policy.isAllowed(team, Permission.PUT, "ORDERS."));
        assertFalse(policy.isAllowed(team, Permission.PUT, "ORDERS.EU"));
    }

    @Test
    @DisplayName("a bare star covers every queue")
    void fullWildcard() {
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("operator", "*", Permission.ADMIN, Permission.BROWSE)));
        Principal operator = with("operator");

        assertTrue(policy.isAllowed(operator, Permission.ADMIN, "anything at all"));
        assertTrue(policy.isAllowed(operator, Permission.BROWSE, ""));
        assertFalse(policy.isAllowed(operator, Permission.PUT, "ORDERS"),
                "a wildcard over queues is not a wildcard over permissions");
    }

    @Test
    @DisplayName("a star in the middle of a pattern is refused, not matched literally")
    void refusesAmbiguousPatterns() {
        assertThrows(IllegalArgumentException.class, () -> QueuePattern.parse("ORDERS.*.EU"));
        assertThrows(IllegalArgumentException.class, () -> QueuePattern.parse("*.EU"));
        assertThrows(IllegalArgumentException.class, () -> QueuePattern.parse("A*B"));
        assertThrows(IllegalArgumentException.class, () -> QueuePattern.parse("  "));
    }

    @Test
    @DisplayName("several roles add up")
    void rolesCombine() {
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("producer", "ORDERS", Permission.PUT),
                AccessPolicy.rule("consumer", "ORDERS", Permission.CONSUME)));
        Principal both = new Principal("worker", Set.of("producer", "consumer"));

        assertTrue(policy.isAllowed(both, Permission.PUT, "ORDERS"));
        assertTrue(policy.isAllowed(both, Permission.CONSUME, "ORDERS"));
        assertFalse(policy.isAllowed(both, Permission.ADMIN, "ORDERS"));
    }

    @Test
    @DisplayName("the broker's own principal is allowed what it needs, and cannot be logged in as")
    void systemPrincipalIsPrivilegedAndUnreachable() {
        AccessPolicy policy = AccessPolicy.denyEverything();

        // The broker hands messages back on its own behalf, whatever a consumer was permitted.
        assertTrue(policy.isAllowed(Principal.system(), Permission.CONSUME, "ORDERS"));
        assertFalse(policy.isAllowed(Principal.anonymous(), Permission.CONSUME, "ORDERS"));

        // And the name is reserved, so no user file can grant it to a person.
        assertTrue(Principal.RESERVED_NAMES.contains(Principal.SYSTEM_NAME));
        assertTrue(Principal.RESERVED_NAMES.contains(Principal.ANONYMOUS_NAME));
    }

    @Test
    @DisplayName("a policy file is read, and a bad line stops the broker")
    void readsAFile() throws IOException {
        Path file = tempDir.resolve("policy");
        Files.writeString(file, """
                # role : queues : permissions
                producer:ORDERS.*:put

                consumer:ORDERS.*:consume,browse
                operator:*:put,consume,browse,admin
                """);

        AccessPolicy policy = AccessPolicy.load(file);
        assertEquals(3, policy.rules().size());
        assertTrue(policy.isAllowed(with("producer"), Permission.PUT, "ORDERS.EU"));
        assertTrue(policy.isAllowed(with("consumer"), Permission.BROWSE, "ORDERS.EU"));
        assertFalse(policy.isAllowed(with("producer"), Permission.CONSUME, "ORDERS.EU"));
        assertTrue(policy.isAllowed(with("operator"), Permission.ADMIN, "PAYROLL"));
    }

    @Test
    @DisplayName("a policy file that cannot be trusted is refused outright")
    void refusesBrokenFiles() throws IOException {
        assertRefused("producer:ORDERS.*", "two fields instead of three");
        assertRefused("producer:ORDERS.*:put:extra", "four fields");
        assertRefused("producer:ORDERS.*:teleport", "an unknown permission");
        assertRefused("producer:ORDERS.*:", "a rule that grants nothing");
        assertRefused("producer:OR*DERS:put", "an ambiguous pattern");
        assertRefused(":ORDERS:put", "no role");
        assertRefused("# only a comment\n\n", "a file with no rules at all");
    }

    private void assertRefused(String contents, String why) throws IOException {
        Path file = Files.createTempFile(tempDir, "policy", null);
        Files.writeString(file, contents);
        IOException failure = assertThrows(IOException.class, () -> AccessPolicy.load(file),
                "should have refused " + why);
        assertFalse(failure.getMessage().isBlank(), "the refusal should say what is wrong");
    }
}
