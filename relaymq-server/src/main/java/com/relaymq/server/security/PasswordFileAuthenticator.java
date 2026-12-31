package com.relaymq.server.security;

import com.relaymq.protocol.Credentials;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Authenticates against a file of user names, password hashes and roles.
 *
 * <h2>File format</h2>
 *
 * <p>One user per line, three colon-separated fields. Blank lines and lines beginning with
 * {@code #} are ignored.
 *
 * <pre>{@code
 * # name : password hash : roles
 * alice:pbkdf2-sha256$210000$c2FsdA==$aGFzaA==:producer
 * bob:pbkdf2-sha256$210000$b3RoZXI=$b3RoZXI=:consumer,browser
 * }</pre>
 *
 * <p>Generate a hash with {@code PasswordTool}; the file never holds a password.
 *
 * <h2>Two things this does on purpose</h2>
 *
 * <p><strong>An unknown user costs the same as a wrong password.</strong> A missing user still
 * costs one PBKDF2 derivation, against a hash of a random password made when this was constructed.
 * Returning early would make an unknown user measurably faster to refuse than a known one, which is
 * a way to enumerate user names without guessing a single password.
 *
 * <p><strong>The file is read once, at startup.</strong> A broker that re-read it per connection
 * would turn every authentication into a disk read, and would apply a half-written file. Reloading
 * is {@link #reload()}, which replaces the whole table or keeps the old one.
 */
public final class PasswordFileAuthenticator implements Authenticator {

    private static final Logger LOG = System.getLogger(PasswordFileAuthenticator.class.getName());

    private final Path file;
    private volatile Map<String, Entry> users;

    /** Bumped by every successful {@link #reload()}; see {@link Authenticator#generation()}. */
    private final java.util.concurrent.atomic.AtomicLong generation =
            new java.util.concurrent.atomic.AtomicLong();

    /** A hash of a random password, so that an unknown user costs a real derivation. */
    private final String decoyHash;

    /**
     * One line of the file.
     *
     * @param principal who somebody is that this let in. The same object for as long as the line says
     *                  the same, which is what {@link #isCurrent} goes by: the password is not in it,
     *                  so an equal one could be from before the password was changed.
     */
    private record Entry(String name, String passwordHash, Principal principal) {

        Entry(String name, String passwordHash, Set<String> roles) {
            this(name, passwordHash, new Principal(name, roles));
        }
    }

    private PasswordFileAuthenticator(Path file, Map<String, Entry> users) {
        this.file = file;
        this.users = users;
        this.decoyHash = PasswordHash.hash(randomPassword());
    }

    /**
     * Reads the file and refuses to start if anything in it is wrong.
     *
     * <p>A malformed line is fatal rather than skipped. A skipped line is a user who silently cannot
     * log in, or worse, a permission that silently is not granted; neither should be found in
     * production.
     */
    public static PasswordFileAuthenticator load(Path file) throws IOException {
        Map<String, Entry> users = parse(file);
        if (users.isEmpty()) {
            throw new IOException("user file " + file + " defines no users");
        }
        warnIfReadableByOthers(file);
        LOG.log(Level.INFO, "loaded {0} user(s) from {1}", users.size(), file);
        return new PasswordFileAuthenticator(file, users);
    }

    /** Re-reads the file. The table in use is replaced only if the new file parses completely. */
    @Override
    public int reload() throws IOException {
        Map<String, Entry> reloaded = parse(file);
        if (reloaded.isEmpty()) {
            throw new IOException("user file " + file + " defines no users; keeping the current set");
        }
        Map<String, Entry> before = users;
        reloaded.replaceAll((name, entry) -> entry.equals(before.get(name)) ? before.get(name) : entry);
        users = reloaded;
        // After the table, not before. Anything watching the generation treats a change as "what I
        // remember may be stale"; publishing that before the new table were readable would invite a
        // re-read that answered from the old one and cached it afresh under the new generation.
        generation.incrementAndGet();
        LOG.log(Level.INFO, "reloaded {0} user(s) from {1}", reloaded.size(), file);
        return reloaded.size();
    }

    @Override
    public boolean isReloadable() {
        return true;
    }

    @Override
    public long generation() {
        return generation.get();
    }

    @Override
    public boolean isCurrent(Principal principal) {
        Entry entry = users.get(principal.name());
        return entry != null && entry.principal() == principal;
    }

    public int userCount() {
        return users.size();
    }

    @Override
    public Principal authenticate(Credentials credentials) throws AuthenticationException {
        if (!(credentials instanceof Credentials.Password offered)) {
            throw new AuthenticationException(
                    "a connection offered no credentials to a broker that requires them");
        }

        char[] password = offered.password();
        try {
            Entry entry = users.get(offered.username());
            String hash = entry == null ? decoyHash : entry.passwordHash();
            boolean matches = PasswordHash.verify(password, hash);

            if (entry == null || !matches) {
                // Same exception either way: the client must not learn which of the two it was.
                throw new AuthenticationException(entry == null
                        ? "no such user '" + offered.username() + "'"
                        : "wrong password for user '" + offered.username() + "'");
            }
            return entry.principal();
        } finally {
            Arrays.fill(password, '\0');
        }
    }

    private static Map<String, Entry> parse(Path file) throws IOException {
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        Map<String, Entry> users = new LinkedHashMap<>();

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i).strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int lineNumber = i + 1;
            String[] fields = line.split(":", -1);
            if (fields.length != 3) {
                throw new IOException(file + ":" + lineNumber
                        + ": expected 'name:passwordHash:roles', found " + fields.length
                        + " colon-separated field(s)");
            }
            String name = fields[0].strip();
            String hash = fields[1].strip();
            if (name.isEmpty()) {
                throw new IOException(file + ":" + lineNumber + ": the user name is empty");
            }
            if (Principal.RESERVED_NAMES.contains(name)) {
                throw new IOException(file + ":" + lineNumber + ": '" + name + "' is reserved by the "
                        + "broker and cannot be a user; a login with this name would inherit what "
                        + "the broker grants itself");
            }
            try {
                PasswordHash.requireValid(hash);
            } catch (IllegalArgumentException e) {
                throw new IOException(file + ":" + lineNumber + ": password hash for '" + name
                        + "' is not usable: " + e.getMessage());
            }
            Set<String> roles = Arrays.stream(fields[2].split(","))
                    .map(String::strip)
                    .filter(role -> !role.isEmpty())
                    .collect(Collectors.toUnmodifiableSet());
            if (users.put(name, new Entry(name, hash, roles)) != null) {
                throw new IOException(file + ":" + lineNumber + ": user '" + name
                        + "' is defined more than once; which entry wins should not be a guess");
            }
        }
        return users;
    }

    /** Best effort, and only where the filesystem has an opinion: a warning, never a refusal. */
    private static void warnIfReadableByOthers(Path file) {
        try {
            Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(file);
            List<PosixFilePermission> tooOpen = new ArrayList<>();
            for (PosixFilePermission permission : List.of(
                    PosixFilePermission.GROUP_READ, PosixFilePermission.OTHERS_READ)) {
                if (permissions.contains(permission)) {
                    tooOpen.add(permission);
                }
            }
            if (!tooOpen.isEmpty()) {
                LOG.log(Level.WARNING,
                        "user file {0} is readable by {1}; chmod 600 it", file, tooOpen);
            }
        } catch (UnsupportedOperationException | IOException e) {
            // Windows, or a filesystem without POSIX permissions. Nothing to check.
        }
    }

    private static char[] randomPassword() {
        SecureRandom random = new SecureRandom();
        char[] password = new char[32];
        for (int i = 0; i < password.length; i++) {
            password[i] = (char) ('!' + random.nextInt('~' - '!' + 1));
        }
        return password;
    }

    @Override
    public String toString() {
        return "PasswordFileAuthenticator[" + file + ", " + users.size() + " user(s)]";
    }
}
