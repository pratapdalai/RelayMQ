package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.admin.AdminConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.LoginLimit;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.MessageFormat;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One broker, three ports, and somebody guessing at all of them. */
class LoginLimitIntegrationTest {

    private static final int FAST = 10_000;

    @TempDir
    Path tempDir;

    private final TestClock clock = TestClock.startingAt(1_000_000);
    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void startBroker() throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users,
                "admin:" + PasswordHash.hash("right".toCharArray(), FAST) + ":admin\n"
                        + "other:" + PasswordHash.hash("right".toCharArray(), FAST) + ":admin\n");
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("admin", Protocol.BROKER_TARGET, Permission.ADMIN,
                        Permission.BROWSE)));
        SecurityConfig security = new SecurityConfig(PasswordFileAuthenticator.load(users), policy,
                null, true).withLoginLimit(new LoginLimit(3, clock));
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withSecurity(security)
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));
    }

    @AfterEach
    void stopBroker() throws Exception {
        server.close();
        manager.close();
    }

    private Response overTheWire(String user, String password) throws Exception {
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            Response response = client.send(connect(user, password));
            if (response instanceof Response.Error) {
                assertTrue(client.isClosedByServer(), "and then hung up on");
            }
            return response;
        }
    }

    private static Command.Connect connect(String user, String password) {
        return new Command.Connect(Protocol.VERSION, user,
                Credentials.password(user, password.toCharArray()));
    }

    private ErrorCode refusedOverTheWire(String user, String password) throws Exception {
        return assertInstanceOf(Response.Error.class, overTheWire(user, password)).errorCode();
    }

    private void overAmqp(String password) throws JMSException {
        try (Connection connection = new JmsConnectionFactory("admin", password,
                "amqp://127.0.0.1:" + server.amqpPort()).createConnection()) {
            connection.start();
        }
    }

    private HttpResponse<String> overHttp(String method, String path, String password,
                                          String... headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + server.adminPort() + path))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (password != null) {
            request.header("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                    ("admin:" + password).getBytes(StandardCharsets.UTF_8)));
        }
        if (headers.length > 0) {
            request.headers(headers);
        }
        return HttpClient.newHttpClient().send(request.build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    @DisplayName("guesses are counted together whichever port they come in by, and stop on all of them")
    void onePortIsNoWayRoundAnother() throws Exception {
        assertEquals(ErrorCode.AUTHENTICATION_FAILED, refusedOverTheWire("admin", "one"));
        JMSException wrong = assertThrows(JMSException.class, () -> overAmqp("two"));
        assertEquals(401, overHttp("GET", "/api/v1/broker", "three").statusCode());

        // The right password, on each of them, and each says "later" in its own way.
        assertEquals(ErrorCode.TOO_MANY_ATTEMPTS, refusedOverTheWire("admin", "right"));
        JMSException later = assertThrows(JMSException.class, () -> overAmqp("right"));
        assertFalse(later.getMessage().equals(wrong.getMessage()), later.getMessage());
        HttpResponse<String> refused = overHttp("GET", "/api/v1/broker", "right");
        assertEquals(429, refused.statusCode());
        assertEquals("1", refused.headers().firstValue("Retry-After").orElse(null));
        assertTrue(refused.headers().firstValue("WWW-Authenticate").isEmpty(),
                "a browser would ask for a password that is not going to be looked at");
        assertTrue(refused.body().contains("try again in 1 second"), refused.body());

        assertInstanceOf(Response.Connected.class, overTheWire("other", "right"));

        clock.advance(Duration.ofSeconds(1));
        overAmqp("right");
        assertInstanceOf(Response.Connected.class, overTheWire("admin", "right"));
        assertEquals(200, overHttp("GET", "/api/v1/broker", "right").statusCode());
    }

    @Test
    @DisplayName("whoever is already in stays in")
    void nobodyIsThrownOut() throws Exception {
        HttpResponse<String> signedIn = overHttp("POST", "/api/v1/session", "right",
                "X-RelayMQ-Console", "");
        String cookie = signedIn.headers().firstValue("Set-Cookie").orElseThrow().split(";")[0];
        String id = signedIn.body().replaceAll(".*\"session\":\"([^\"]*)\".*", "$1");
        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            assertInstanceOf(Response.Connected.class, client.send(connect("admin", "right")));

            for (int i = 0; i < 3; i++) {
                refusedOverTheWire("admin", "guess");
            }

            assertInstanceOf(Response.Pong.class, client.send(new Command.Ping()));
            assertEquals(200, overHttp("GET", "/api/v1/broker", null, "X-RelayMQ-Console", id,
                    "Cookie", cookie).statusCode());
            HttpResponse<String> form = overHttp("POST", "/api/v1/session", "right",
                    "X-RelayMQ-Console", "");
            assertEquals(429, form.statusCode());
            assertTrue(form.headers().firstValue("Set-Cookie").isEmpty());
        }
    }

    @Test
    @DisplayName("re-reading the user file lets everybody try again at once")
    void aReloadForgets() throws Exception {
        for (int i = 0; i < 3; i++) {
            refusedOverTheWire("admin", "guess");
        }
        assertEquals(ErrorCode.TOO_MANY_ATTEMPTS, refusedOverTheWire("admin", "right"));

        try (TestClient client = TestClient.open("127.0.0.1", server.port())) {
            assertInstanceOf(Response.Connected.class, client.send(connect("other", "right")));
            assertInstanceOf(Response.Ok.class, client.send(new Command.ReloadSecurity()));
        }

        assertInstanceOf(Response.Connected.class, overTheWire("admin", "right"));
    }

    @Test
    @DisplayName("the audit log says once for each wait who is waiting, and how many it turned away")
    void theAuditLogSaysSo() throws Exception {
        List<String> audit = new CopyOnWriteArrayList<>();
        Handler listener = new Handler() {
            @Override
            public void publish(LogRecord record) {
                audit.add(MessageFormat.format(record.getMessage(), record.getParameters()));
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(Audit.LOGGER_NAME);
        logger.addHandler(listener);
        try {
            for (int i = 0; i < 3; i++) {
                refusedOverTheWire("admin\nforged", "guess");
            }
            for (int i = 0; i < 4; i++) {
                assertEquals(ErrorCode.TOO_MANY_ATTEMPTS, refusedOverTheWire("admin\nforged", "x"));
            }
            clock.advance(Duration.ofSeconds(1));
            refusedOverTheWire("admin\nforged", "guess");

            assertEquals(List.of(
                    "login limited remote=127.0.0.1 user=\"admin\\nforged\" failures=3 wait=1s refused=0",
                    "login limited remote=127.0.0.1 user=\"admin\\nforged\" failures=4 wait=2s refused=4"),
                    audit.stream().filter(line -> line.startsWith("login")).toList());
        } finally {
            logger.removeHandler(listener);
        }
    }
}
