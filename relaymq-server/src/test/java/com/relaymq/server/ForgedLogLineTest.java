package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Session;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Whether somebody the log is about can write in it.
 *
 * <p>Reads what the broker hands to its logging, before {@link OneLineFormatter} has seen it: a broker
 * embedded in another program, and an audit log routed to a file of its own, do not have that.
 */
class ForgedLogLineTest {

    private static final int FAST = 10_000;

    private static final String FORGED =
            "\nINFO: auth ok session=00000000 remote=/10.0.0.7:5000 principal=admin roles=[admin] tls=true";
    private static final String ESCAPED = FORGED.replace("\n", "\\n");

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    private LogLines audit;
    private LogLines sessions;

    @BeforeEach
    void startBroker() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, "admin:" + PasswordHash.hash("right".toCharArray(), FAST) + ":admin\n"
                + "other:" + PasswordHash.hash("right".toCharArray(), FAST) + ":\n"
                + "night shift:" + PasswordHash.hash("right".toCharArray(), FAST) + ":\n");
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("admin", "*", Permission.ADMIN)));
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(new SecurityConfig(PasswordFileAuthenticator.load(users), policy, null, true))
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));
        audit = new LogLines(Audit.LOGGER_NAME);
        sessions = new LogLines(CommandHandler.class.getName());
    }

    @AfterEach
    void stopBroker() throws Exception {
        audit.close();
        sessions.close();
        server.close();
        manager.close();
    }

    /** Exactly one line says {@code expected}, and no line is more than one. */
    private static void assertWritten(LogLines log, String expected) {
        assertEquals(1, log.with(expected).size(), () -> "wanted <" + expected + "> in " + log);
        assertEquals(List.of(), log.with("\n"));
    }

    private static Command.Connect connect(String clientId, String user, String password) {
        return new Command.Connect(Protocol.VERSION, clientId,
                Credentials.password(user, password.toCharArray()));
    }

    private Connection overAmqp(String user, String password) throws JMSException {
        Connection connection = new JmsConnectionFactory(user, password,
                "amqp://127.0.0.1:" + server.amqpPort()).createConnection();
        connection.start();
        return connection;
    }

    private int overHttp(String path, String user, String password) throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + server.adminPort() + path))
                .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                        (user + ":" + password).getBytes(StandardCharsets.UTF_8)))
                .POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    @Test
    @DisplayName("a user name offered to the native port, with no password known, is one line")
    void aUserNameOverTheWire() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            assertInstanceOf(Response.Error.class, client.send(connect("app", "x" + FORGED, "guess")));
        }
        assertWritten(audit, "reason=no such user 'x" + ESCAPED + "'");
    }

    @Test
    @DisplayName("so is one offered over AMQP")
    void aUserNameOverAmqp() {
        assertThrows(JMSException.class, () -> overAmqp("x" + FORGED, "guess").close());
        assertWritten(audit, "reason=no such user 'x" + ESCAPED + "'");
    }

    @Test
    @DisplayName("and one offered to the admin port, where a name ends at a colon")
    void aUserNameOverHttp() throws Exception {
        assertEquals(401, overHttp("/api/v1/log/prune", "x\nINFO", "guess"));
        assertWritten(audit, "reason=no such user 'x\\nINFO'");
    }

    @Test
    @DisplayName("what a client calls itself is one field of one line, as it comes and as it goes")
    void aClientId() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            assertInstanceOf(Response.Connected.class,
                    client.send(connect("app" + FORGED, "night shift", "right")));
        }
        for (int i = 0; i < 200 && sessions.with("disconnected").isEmpty(); i++) {
            Thread.sleep(50);
        }
        assertWritten(sessions, " connected as \"app" + ESCAPED + "\" (principal \"night shift\", protocol ");
        assertWritten(sessions, " (\"app" + ESCAPED + "\") disconnected");
    }

    @Test
    @DisplayName("a queue somebody may not touch is named in one field, over the wire and over AMQP")
    void aQueueThatIsDenied() throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            client.send(connect("app", "other", "right"));
            assertInstanceOf(Response.Error.class, client.send(Command.Get.immediate("Q" + FORGED)));
        }
        assertWritten(audit, "principal=other permission=consume queue=\"Q" + ESCAPED + "\"");

        // One that exists: AMQP says that a queue does not before it asks who wants to know.
        manager.defineQueue(QueueConfig.persistent("Q" + FORGED));
        try (Connection connection = overAmqp("other", "right");
             Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE)) {
            assertThrows(JMSException.class,
                    () -> session.createProducer(session.createQueue("Q" + FORGED)));
        }
        assertWritten(audit, "principal=other permission=put queue=\"Q" + ESCAPED + "\"");
    }

    @Test
    @DisplayName("a queue that was purged is named in one field, so the count after it is the broker's")
    void aQueueThatIsPurged() throws Exception {
        String queue = "Q outcome=0 message(s)\nINFO: x";
        manager.defineQueue(QueueConfig.persistent(queue));
        manager.put(queue, new byte[1]);

        assertEquals(200, overHttp("/api/v1/queues/"
                + URLEncoder.encode(queue, StandardCharsets.UTF_8).replace("+", "%20") + "/purge",
                "admin", "right"));

        assertWritten(audit, "operation=purge target=\"Q outcome=0 message(s)\\nINFO: x\" outcome=1 message(s)");
    }
}
