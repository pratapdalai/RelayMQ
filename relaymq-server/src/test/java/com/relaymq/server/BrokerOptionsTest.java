package com.relaymq.server;

import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.TestCertificates;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The settings file and the command line, which have to come to the same broker.
 *
 * <p>A setting that is dropped, or read as something else, is found out in production and by its
 * effect, so most of these are about refusing: what a file says is either in force or is the reason
 * the broker did not start, with the line it is on.
 */
class BrokerOptionsTest {

    @TempDir
    Path dir;

    private Path file(String... lines) throws IOException {
        return Files.writeString(dir.resolve("relaymq.conf"), String.join("\n", lines));
    }

    private BrokerOptions read(Path file, String... more) throws IOException {
        String[] args = new String[more.length + 2];
        args[0] = "--config";
        args[1] = file.toString();
        System.arraycopy(more, 0, args, 2, more.length);
        return BrokerOptions.read(args);
    }

    /** The refusal of a file, which names the file and the line however the rest is worded. */
    private String refusal(int line, String... lines) throws IOException {
        Path file = file(lines);
        String message = assertThrows(IllegalArgumentException.class, () -> read(file)).getMessage();
        assertTrue(message.startsWith(file + " line " + line + ": "), message);
        return message;
    }

    @Test
    @DisplayName("a file sets what the flags of the same names set")
    void aFileIsRead() throws Exception {
        BrokerOptions options = read(file(
                "# the broker in the back room",
                "",
                "port = 8001",
                "  amqp-port=off  ",
                "\tadmin-port\t=\ton",
                "admin-read-only = true",
                "admin-transport = tls_terminated_by_a_proxy",
                "sync = interval",
                "max-queue-depth = 500",
                "insecure-allow-plaintext-passwords = false",
                "broker-id = room # 2"));

        assertEquals(8001, options.port);
        assertEquals(ServerConfig.AMQP_DISABLED, options.amqpPort);
        assertEquals(AdminConfig.DEFAULT_PORT, options.adminPort);
        assertEquals(AdminConfig.Access.READ_ONLY, options.adminAccess);
        assertEquals(AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY, options.adminTransport);
        assertEquals(SyncPolicy.INTERVAL, options.syncPolicy);
        assertEquals(500, options.maxQueueDepth);
        assertFalse(options.allowPasswordsOverPlaintext);
        assertEquals("room # 2", options.brokerId, "a # further along is part of the value");
    }

    @Test
    @DisplayName("a file saved on Windows is the same file")
    void windowsText() throws Exception {
        Path file = Files.writeString(dir.resolve("relaymq.conf"),
                "\uFEFFport = 8001\r\ndata = C:\\relaymq\\new\r\n");
        BrokerOptions options = read(file);
        assertEquals(8001, options.port);
        assertTrue(options.dataDirectory.toString().endsWith("C:\\relaymq\\new"),
                "a backslash is a backslash: " + options.dataDirectory);

        Path utf16 = Files.write(dir.resolve("utf16.conf"),
                "\uFEFFport = 8001".getBytes(StandardCharsets.UTF_16LE));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> read(utf16)).getMessage()
                .contains("save it as UTF-8"));
    }

    @Test
    @DisplayName("the command line wins over the file, wherever on it the file is named")
    void theCommandLineWins() throws Exception {
        Path file = file("port = 8001", "broker-threads = 20");
        assertEquals(8002, read(file, "--port", "8002").port);
        BrokerOptions before = BrokerOptions.read(
                new String[] {"--port", "8002", "--config", file.toString()});
        assertEquals(8002, before.port);
        assertEquals(20, before.brokerThreads, "and what it does not mention is the file's");
    }

    @Test
    @DisplayName("a cluster is the file's or the command line's, and never some of each")
    void peersAreNotMixed() throws Exception {
        Path file = file("peer = a@one:1", "peer = b@two:2", "peer = c@three:3");
        assertEquals(3, read(file).peers.size());

        BrokerOptions replaced = read(file, "--peer", "d@four:4");
        assertEquals("d", replaced.peers.get(0).id());
        assertEquals(1, replaced.peers.size());
    }

    @Test
    @DisplayName("a path in the file is found from where the file is, and one on the command line is not")
    void relativePaths() throws Exception {
        BrokerOptions options = read(file("data = messages", "users = ../users"));
        assertEquals(dir.toAbsolutePath().resolve("messages"), options.dataDirectory);
        assertEquals(dir.toAbsolutePath().resolve("../users"), options.userFile);
        assertEquals(Path.of("messages"),
                read(file("data = elsewhere"), "--data", "messages").dataDirectory);
    }

    @Test
    @DisplayName("a line that cannot be followed is refused by its number")
    void refusals() throws Exception {
        assertTrue(refusal(2, "port = 1", "prot = 8001").contains("no setting called 'prot'"));
        assertTrue(refusal(3, "port = 1", "", "port = 2").contains("already set on line 1"));
        for (String first : new String[] {"true", "false"}) {
            for (String second : new String[] {"true", "false"}) {
                assertTrue(refusal(2, "admin-read-only = " + first, "admin-read-only = " + second)
                        .contains("already set on line 1"), first + " and " + second);
            }
        }
        assertTrue(refusal(1, "port 8001").contains("key = value"));
        assertTrue(refusal(1, "port =").contains("no value"));
        assertTrue(refusal(1, "port = abc").contains("--port takes a port, not 'abc'"));
        assertTrue(refusal(1, "port = 70000").contains("70000"));
        assertTrue(refusal(1, "--port = 8001").contains("without the dashes"));
        assertTrue(refusal(1, "data = \"C:\\relaymq\"").contains("quotes"));
        assertTrue(refusal(1, "data = '/var/lib/relaymq'").contains("quotes"));
        assertTrue(refusal(1, "admin-read-only = yes").contains("true or false"));
        assertTrue(refusal(1, "admin-read-only").contains("key = value"));
        assertTrue(refusal(1, "config = other.conf").contains("another"));
        assertTrue(refusal(1, "help = true").contains("no setting called 'help'"));
        assertTrue(refusal(1, "check = true").contains("no setting called 'check'"));
        assertTrue(refusal(1, "sync = sometimes").contains("ALWAYS"));
    }

    @Test
    @DisplayName("no refusal repeats a password")
    void refusalsKeepPasswords() throws Exception {
        String message = refusal(1, "tls-key-password = hunter2");
        assertTrue(message.contains("tls-key-password-file"), message);
        assertFalse(message.contains("hunter2"), message);
        assertFalse(refusal(1, "hunter2").contains("hunter2"));
    }

    @Test
    @DisplayName("the command line names one file, that is there")
    void theFileIsThere() throws Exception {
        Path missing = dir.resolve("missing.conf");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> read(missing)).getMessage()
                .contains(missing.toString()));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> read(dir)).getMessage()
                .contains("does not name a file"), "a directory is not one");
        Path file = file("port = 1");
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> read(file, "--config", file.toString())).getMessage().contains("once"));
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> BrokerOptions.read(new String[] {"--config"})).getMessage().contains("value"));
    }

    /** Otherwise the next flag added is one the file refuses, or that nobody is told about. */
    @Test
    @DisplayName("every flag --help lists can be read, and every one that can be read is listed")
    void helpAndTheFlagsAgree() throws Exception {
        PrintStream before = System.out;
        ByteArrayOutputStream printed = new ByteArrayOutputStream();
        System.setOut(new PrintStream(printed, true, StandardCharsets.UTF_8));
        try {
            Launcher.main(new String[] {"--help"});
        } finally {
            System.setOut(before);
        }
        TreeSet<String> listed = new TreeSet<>();
        Matcher flag = Pattern.compile("(?m)^ {2}(--[a-z-]+)")
                .matcher(printed.toString(StandardCharsets.UTF_8));
        while (flag.find()) {
            listed.add(flag.group(1));
        }
        TreeSet<String> known = new TreeSet<>(BrokerOptions.VALUED);
        known.addAll(BrokerOptions.SWITCHES);
        known.addAll(java.util.List.of("--config", "--check", "--help"));
        assertEquals(known, listed);
    }

    /** A name in the list of flags with no code behind it would be accepted and refused at once. */
    @Test
    @DisplayName("every flag does something")
    void everyFlagIsHandled() {
        for (String flag : BrokerOptions.VALUED) {
            try {
                BrokerOptions.read(new String[] {flag, "1"});
            } catch (BrokerOptions.UnknownOption e) {
                throw new AssertionError(flag + " is listed and not handled", e);
            } catch (IllegalArgumentException | IOException expected) {
                // "1" is not a peer, a policy or a transport.
            }
        }
        for (String flag : BrokerOptions.SWITCHES) {
            org.junit.jupiter.api.Assertions.assertDoesNotThrow(
                    () -> BrokerOptions.read(new String[] {flag}));
        }
        assertThrows(BrokerOptions.UnknownOption.class,
                () -> BrokerOptions.read(new String[] {"--prot", "1"}));
    }

    @Test
    @DisplayName("a password is read from the first line of its file")
    void passwordFiles() throws Exception {
        Files.writeString(dir.resolve("secret"), "\uFEFFcorrect horse \r\nnot this\r\n");
        BrokerOptions options = read(file("replica-password-file = secret",
                "tls-key-password-file = secret"));
        assertArrayEquals("correct horse ".toCharArray(), options.replicaPassword());
        assertEquals("correct horse ", options.tlsKeyPassword());

        Files.writeString(dir.resolve("secret"), "\nsecond line");
        String empty = assertThrows(IllegalArgumentException.class, options::replicaPassword)
                .getMessage();
        assertTrue(empty.contains("--replica-password-file"), empty);
        assertFalse(empty.contains("second"), empty);

        Files.delete(dir.resolve("secret"));
        assertTrue(assertThrows(IllegalArgumentException.class, options::tlsKeyPassword)
                .getMessage().contains("--tls-key-password-file"));
    }

    @Test
    @DisplayName("a password on the command line replaces the file's, whichever way each is given")
    void theCommandLinesPassword() throws Exception {
        Files.writeString(dir.resolve("secret"), "from the file");
        BrokerOptions options = read(file("tls-key-password-file = secret"),
                "--tls-key-password", "typed");
        assertEquals("typed", options.tlsKeyPassword());
        assertNull(options.replicaPassword());
        assertEquals(java.util.List.of("tls-key-password = (not shown)   (command line)"),
                options.describe(), "the file's is not in force and not listed");

        assertEquals(java.util.List.of("replica-password-stdin = true   (command line)"),
                read(file("replica-password-file = secret"), "--replica-password-stdin").describe());
    }

    /** What a start says of settings that only do something together with others. */
    private String refusedStart(String... lines) throws Exception {
        BrokerOptions options = read(file(lines));
        return assertThrows(IllegalArgumentException.class, () -> Launcher.serverConfig(options))
                .getMessage();
    }

    @Test
    @DisplayName("a setting that would do nothing without another is refused, not passed over")
    void settingsThatNeedAnother() throws Exception {
        Files.writeString(dir.resolve("secret"), "a password");
        for (String alone : new String[] {"tls-client-certificates = required", "tls-client-ca = ca.pem",
                "tls-key-password-file = secret"}) {
            assertTrue(refusedStart(alone).contains("do nothing without --tls-cert"), alone);
        }
        for (String alone : new String[] {"replica-user = east", "replica-password-file = secret",
                "leader-trust = ca.pem", "election-timeout = 9", "broker-id = east"}) {
            assertTrue(refusedStart(alone).contains("is needed before any other replication option"),
                    alone);
        }
        Launcher.serverConfig(read(file("tls-client-certificates = none")));
    }

    @Test
    @DisplayName("an address that is nobody's is refused before anything is opened, and may be tried again")
    void bind() throws Exception {
        BrokerOptions options = read(file("bind = 10.0.0.300"));
        java.net.BindException refused = assertThrows(java.net.BindException.class,
                () -> Launcher.serverConfig(options));
        assertTrue(refused.getMessage().contains("--bind") && refused.getMessage().contains("10.0.0.300"));
    }

    @Test
    @DisplayName("--check reads the leader's authorities where they are used, and only there")
    void checkReadsTheLeadersAuthorities() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(Files.createDirectory(dir.resolve("a")));
        writeUsersAndPolicy();
        String[] follower = {"users = users", "policy = policy",
                "insecure-allow-plaintext-passwords = true", "role = follower", "broker-id = b",
                "leader = one:7999", ""};
        follower[6] = "leader-trust = " + issued.caCertificate();
        assertTrue(check(file(follower)).contains("the settings are good"));
        for (Path wrong : new Path[] {issued.serverKey(), dir.resolve("missing.pem"),
                Files.createFile(dir.resolve("empty.pem"))}) {
            follower[6] = "leader-trust = " + wrong;
            Path file = file(follower);
            String said = assertThrows(IllegalArgumentException.class, () -> check(file)).getMessage();
            assertTrue(said.contains("--leader-trust") && said.contains(wrong.toString()), said);
        }
        assertTrue(check(file("users = users", "policy = policy",
                "insecure-allow-plaintext-passwords = true", "role = leader", "broker-id = a",
                "leader-trust = missing.pem"))
                .contains("the settings are good"), "a leader has no use for it, and starts");
    }

    private String check(Path file, String... more) throws Exception {
        String[] all = java.util.Arrays.copyOf(more, more.length + 1);
        all[more.length] = "--check";
        BrokerOptions options = read(file, all);
        assertTrue(options.check);
        ByteArrayOutputStream printed = new ByteArrayOutputStream();
        Launcher.check(options, Launcher.serverConfig(options),
                new PrintStream(printed, true, StandardCharsets.UTF_8));
        return printed.toString(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("--check says what would be in force and who set it, and starts nothing")
    void checkStartsNothing() throws Exception {
        Path file = file("port = 8001", "data = messages", "max-connections = 7");
        String said = check(file, "--port", "8002");

        assertTrue(said.contains("port = 8002   (command line)"), said);
        assertFalse(said.contains("8001"), said);
        assertTrue(said.contains("max-connections = 7   (" + file + " line 3)"), said);
        assertTrue(said.contains("7 client connection(s)"), said);
        assertTrue(said.contains("not there yet"), said);
        assertFalse(Files.exists(dir.resolve("messages")), "a check makes nothing");

        Files.createDirectory(dir.resolve("messages"));
        assertFalse(check(file).contains("not there yet"));
    }

    private void writeUsersAndPolicy() throws IOException {
        Files.writeString(dir.resolve("users"),
                "alice:" + PasswordHash.hash("pw".toCharArray()) + ":app\n");
        Files.writeString(dir.resolve("policy"), "app:ORDERS:put,browse\n");
    }

    @Test
    @DisplayName("--check reads the files the settings name")
    void checkReadsTheFiles() throws Exception {
        writeUsersAndPolicy();
        Path file = file("users = users", "policy = policy",
                "insecure-allow-plaintext-passwords = true");
        assertTrue(check(file).contains("the settings are good"));

        Files.writeString(dir.resolve("policy"), "app:ORDERS:fly\n");
        assertThrows(IOException.class, () -> check(file));
    }

    @Test
    @DisplayName("--check refuses a key that is not the certificate's, as a start would")
    void checkReadsTheCertificate() throws Exception {
        TestCertificates.Issued ours = TestCertificates.issue(Files.createDirectory(dir.resolve("a")));
        TestCertificates.Issued theirs = TestCertificates.issue(Files.createDirectory(dir.resolve("b")));
        assertTrue(check(file("tls-cert = " + ours.serverCertificate(),
                "tls-key = " + ours.serverKey())).contains("the settings are good"));
        Path mixed = file("tls-cert = " + ours.serverCertificate(),
                "tls-key = " + theirs.serverKey());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> check(mixed)).getMessage()
                .contains("does not belong"));
    }

    @Test
    @DisplayName("--check does not wait for a password nobody is there to type")
    void checkLeavesStandardInputAlone() throws Exception {
        BrokerOptions options = BrokerOptions.read(
                new String[] {"--check", "--replica-password-stdin"});
        var before = System.in;
        System.setIn(new java.io.InputStream() {
            @Override
            public int read() {
                throw new AssertionError("standard input was read");
            }
        });
        try {
            assertEquals(1, options.replicaPassword().length);
        } finally {
            System.setIn(before);
        }
    }
}
