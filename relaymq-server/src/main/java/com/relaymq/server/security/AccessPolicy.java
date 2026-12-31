package com.relaymq.server.security;

import com.relaymq.api.topic.TopicAddress;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Who may do what to which queues.
 *
 * <h2>Deny by default</h2>
 *
 * <p>Nothing is permitted that a rule does not permit. There are no deny rules, and so no ordering
 * to reason about and no way for a later rule to quietly widen an earlier one: a request is allowed
 * exactly when some rule covers the caller's role, the queue and the operation. An operator reading
 * this file can answer "who can read ORDERS?" by looking at the lines that mention it, without
 * having to simulate the evaluation order.
 *
 * <h2>File format</h2>
 *
 * <p>One rule per line, three colon-separated fields. Blank lines and {@code #} comments ignored.
 *
 * <pre>{@code
 * # role : queue pattern : permissions
 * producer:ORDERS.*:put
 * consumer:ORDERS.*:consume,browse
 * operator:*:put,consume,browse,admin
 * }</pre>
 */
public final class AccessPolicy {

    private static final Logger LOG = System.getLogger(AccessPolicy.class.getName());

    /** How a topic filter that takes in everything below a topic, and the topic, ends. */
    private static final String SUBTREE = TopicAddress.SEPARATOR + TopicAddress.MANY_LEVELS;

    /** One line of the policy: a role, the queues it covers, and what it grants on them. */
    public record Rule(String role, QueuePattern queues, Set<Permission> permissions) {

        public Rule {
            Objects.requireNonNull(role, "role");
            Objects.requireNonNull(queues, "queues");
            permissions = Set.copyOf(Objects.requireNonNull(permissions, "permissions"));
            if (role.isBlank()) {
                throw new IllegalArgumentException("a rule's role must not be blank");
            }
            if (permissions.isEmpty()) {
                throw new IllegalArgumentException(
                        "rule for role '" + role + "' on '" + queues + "' grants nothing");
            }
        }

        boolean covers(Principal principal, Permission permission, String queue) {
            return principal.hasRole(role)
                    && permissions.contains(permission)
                    && queues.matches(queue);
        }
    }

    /**
     * Swapped wholesale by {@link #reload()}, never edited in place.
     *
     * <p>Volatile and replaced as one reference so that a request checked during a reload sees
     * either the old rule set or the new one. Mutating a shared list instead would let a request be
     * judged against half of each, which is the one outcome a permission check must not have.
     */
    private volatile List<Rule> rules;

    private final boolean allowEverything;

    /** Where the rules came from, or null if they were built in code. */
    private final Path source;

    private AccessPolicy(List<Rule> rules, boolean allowEverything, Path source) {
        this.rules = List.copyOf(rules);
        this.allowEverything = allowEverything;
        this.source = source;
    }

    public static AccessPolicy of(Collection<Rule> rules) {
        return new AccessPolicy(new ArrayList<>(rules), false, null);
    }

    /**
     * Permits everything, for development and for the tests.
     *
     * <p>Named so that it cannot be chosen by accident and shows up in a configuration dump as what
     * it is.
     */
    public static AccessPolicy allowEverything() {
        return new AccessPolicy(List.of(), true, null);
    }

    /** Permits nothing. A broker with this policy accepts connections and refuses every request. */
    public static AccessPolicy denyEverything() {
        return new AccessPolicy(List.of(), false, null);
    }

    public boolean isUnrestricted() {
        return allowEverything;
    }

    public List<Rule> rules() {
        return rules;
    }

    /** Whether this principal may perform this operation on this queue. */
    public boolean isAllowed(Principal principal, Permission permission, String queue) {
        return isAllowed(rules, principal, permission, queue);
    }

    /**
     * What this principal lacks to perform this operation on everything a topic filter takes in, or
     * null if it lacks nothing.
     *
     * <p>A rule covers names that begin alike, so one that covers the text of {@code orders/+} or
     * {@code orders/#} covers every topic below {@code orders} as well. What it need not cover is
     * {@code orders} itself, which {@code orders/#} matches and {@code orders/*} does not. That takes
     * a rule of its own. Topics that begin with {@code $} are not at issue: a rule without the
     * {@code $} covers none, and a filter without it matches none.
     *
     * <p>A rule that is the filter, written out in full, was written about the filter and needs no
     * other.
     *
     * @return the filter, or the topic at the root of it when that is all that is missing
     */
    public String lacksOnTopics(Principal principal, Permission permission, String filter) {
        List<Rule> inForce = rules; // Once, so that both questions are put to the same policy.
        if (!isAllowed(inForce, principal, permission, filter)) {
            return filter;
        }
        if (!filter.endsWith(SUBTREE) || inForce.stream().anyMatch(rule ->
                rule.queues().text().equals(filter) && rule.covers(principal, permission, filter))) {
            return null;
        }
        String root = filter.substring(0, filter.length() - SUBTREE.length());
        return isAllowed(inForce, principal, permission, root) ? null : root;
    }

    private boolean isAllowed(List<Rule> rules, Principal principal, Permission permission,
                              String queue) {
        if (principal.isSystem()) {
            // The broker finishing its own work, such as returning a message that raced a timeout.
            // No authenticator can produce this principal, so this is not a way in.
            return true;
        }
        if (allowEverything) {
            return true;
        }
        for (Rule rule : rules) {
            if (rule.covers(principal, permission, queue)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reads a policy file, refusing to start if any line is wrong.
     *
     * <p>Fatal rather than skipped, for the same reason as the user file: a skipped line is a
     * permission that silently was not granted, or a restriction that silently was not applied.
     */
    public static AccessPolicy load(Path file) throws IOException {
        List<Rule> rules = parse(file);
        LOG.log(Level.INFO, "loaded {0} access rule(s) from {1}", rules.size(), file);
        return new AccessPolicy(rules, false, file);
    }

    /** Whether there is a file behind this policy for {@link #reload()} to re-read. */
    public boolean isReloadable() {
        return source != null;
    }

    /**
     * Re-reads the policy file, replacing the rules only if the whole file parses.
     *
     * <p>All-or-nothing on purpose, and the same bargain the user file makes: a half-applied policy
     * is a broker enforcing rules nobody wrote. If the new file is wrong, the operator keeps the
     * policy they had and an error saying what line to fix, which is strictly better than a broker
     * that has forgotten some of its rules.
     *
     * @return how many rules are now in force
     * @throws IllegalStateException if this policy was built in code and has no file
     */
    public int reload() throws IOException {
        if (source == null) {
            throw new IllegalStateException(
                    "this policy was configured in code, so there is no file to reload: " + this);
        }
        List<Rule> reloaded = parse(source);
        rules = List.copyOf(reloaded);
        LOG.log(Level.INFO, "reloaded {0} access rule(s) from {1}", reloaded.size(), source);
        return reloaded.size();
    }

    private static List<Rule> parse(Path file) throws IOException {
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        List<Rule> rules = new ArrayList<>();

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i).strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int lineNumber = i + 1;
            String[] fields = line.split(":", -1);
            if (fields.length != 3) {
                throw new IOException(file + ":" + lineNumber
                        + ": expected 'role:queuePattern:permissions', found " + fields.length
                        + " colon-separated field(s)");
            }
            try {
                Set<Permission> permissions = EnumSet.noneOf(Permission.class);
                for (String name : fields[2].split(",")) {
                    if (!name.isBlank()) {
                        permissions.add(Permission.parse(name));
                    }
                }
                rules.add(new Rule(fields[0].strip(), QueuePattern.parse(fields[1]), permissions));
            } catch (IllegalArgumentException e) {
                throw new IOException(file + ":" + lineNumber + ": " + e.getMessage());
            }
        }

        if (rules.isEmpty()) {
            throw new IOException(file + " defines no rules, so the broker would refuse every "
                    + "request; use an explicit rule rather than an empty file");
        }
        return rules;
    }

    /** A convenience for tests and for small brokers configured in code. */
    public static Rule rule(String role, String queuePattern, Permission... permissions) {
        return new Rule(role, QueuePattern.parse(queuePattern),
                Arrays.stream(permissions).collect(java.util.stream.Collectors.toSet()));
    }

    @Override
    public String toString() {
        if (allowEverything) {
            return "AccessPolicy.allowEverything()";
        }
        return "AccessPolicy[" + rules.size() + " rule(s)]";
    }
}
