package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.SecurityConfig;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An account that is taken away while somebody is connected with it.
 *
 * <p>A connection signs in once. So the reload that takes the account away has to end the
 * connection, on either port, and leave everybody else's alone.
 */
class UsersReloadedTest {

    private static final String QUEUE = "ORDERS";

    @TempDir
    Path tempDir;

    private final Map<String, String> lines = new LinkedHashMap<>();
    private QueueManager manager;
    private RelayMqServer server;
    private LogLines audit;

    @BeforeEach
    void startBroker() throws Exception {
        user("admin", "password", "admin");
        user("alice", "password", "app");
        user("bob", "password", "app");
        writeUsers();
        Files.writeString(tempDir.resolve("policy"), "admin:$broker:admin\napp:*:put,consume\n");
        SecurityConfig security = new SecurityConfig(
                PasswordFileAuthenticator.load(tempDir.resolve("users")),
                AccessPolicy.load(tempDir.resolve("policy")), null, true);
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        manager.defineQueue(QueueConfig.persistent(QUEUE));
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withSecurity(security));
        audit = new LogLines(Audit.LOGGER_NAME);
    }

    @AfterEach
    void stopBroker() throws IOException {
        audit.close();
        server.close();
        manager.close();
    }

    private void user(String name, String password, String role) {
        lines.put(name, name + ":" + PasswordHash.hash(password.toCharArray(), 10_000) + ":" + role);
    }

    private void writeUsers() throws IOException {
        Files.write(tempDir.resolve("users"), lines.values());
    }

    private TestClient as(String user) throws IOException {
        TestClient client = TestClient.open("127.0.0.1", server.port());
        assertInstanceOf(Response.Connected.class, client.send(new Command.Connect(
                Protocol.VERSION, user, Credentials.password(user, "password".toCharArray()))));
        return client;
    }

    private Response reload() throws IOException {
        writeUsers();
        try (TestClient admin = as("admin")) {
            return admin.send(new Command.ReloadSecurity());
        }
    }

    /** That a connection is told why, on no request of its own, and then hung up on. */
    private static void assertTurnedOut(TestClient client) throws IOException {
        TestClient.Received last = client.receive();
        assertEquals(0, last.correlationId());
        assertEquals(ErrorCode.AUTHENTICATION_FAILED,
                assertInstanceOf(Response.Error.class, last.response()).errorCode());
        assertTrue(client.isClosedByServer());
    }

    private static void assertServed(TestClient client) throws IOException {
        assertInstanceOf(Response.Pong.class, client.send(new Command.Ping()));
    }

    @Test
    @DisplayName("removing a user ends its connections, gives back what they had, and no others")
    void removed() throws Exception {
        manager.put(QUEUE, new byte[1]);
        try (TestClient alice = as("alice"); TestClient again = as("alice");
             TestClient bob = as("bob")) {
            assertInstanceOf(Response.Delivered.class, alice.send(Command.Get.immediate(QUEUE)));
            lines.remove("alice");
            assertInstanceOf(Response.Ok.class, reload());
            assertTurnedOut(alice);
            assertTurnedOut(again);
            assertServed(bob);
            assertInstanceOf(Response.Delivered.class, bob.send(Command.Get.immediate(QUEUE)),
                    "what it was working on is somebody else's to do");
        }
        assertEquals(2, audit.with("refused", "user alice has been removed or changed").size(),
                audit.toString());
    }

    @Test
    @DisplayName("so does another password, and so do other roles")
    void changed() throws Exception {
        try (TestClient alice = as("alice"); TestClient bob = as("bob")) {
            user("alice", "another", "app");
            reload();
            assertTurnedOut(alice);
            assertServed(bob);
            lines.put("bob", lines.get("bob").replaceAll(":app$", ":app,admin"));
            reload();
            assertTurnedOut(bob);
        }
    }

    @Test
    @DisplayName("a reload that changes nothing for anybody disturbs nobody")
    void unchanged() throws Exception {
        try (TestClient alice = as("alice")) {
            user("carol", "password", "app");
            assertInstanceOf(Response.Ok.class, reload());
            assertInstanceOf(Response.Ok.class, reload());
            assertServed(alice);
        }
    }

    @Test
    @DisplayName("a connection that has not said who it is yet still can")
    void notSignedInYet() throws Exception {
        try (TestClient early = TestClient.open("127.0.0.1", server.port())) {
            assertEquals(ErrorCode.NOT_CONNECTED, assertInstanceOf(Response.Error.class,
                    early.send(new Command.Ping())).errorCode(), "it is open at both ends");
            assertInstanceOf(Response.Ok.class, reload());
            assertInstanceOf(Response.Connected.class, early.send(new Command.Connect(
                    Protocol.VERSION, "alice", Credentials.password("alice", "password".toCharArray()))));
            assertServed(early);
        }
    }

    @Test
    @DisplayName("a mistake in the policy does not keep a removed user connected")
    void aBrokenPolicy() throws Exception {
        try (TestClient alice = as("alice")) {
            lines.remove("alice");
            Files.writeString(tempDir.resolve("policy"), "not a rule");
            assertInstanceOf(Response.Error.class, reload());
            assertTurnedOut(alice);
        }
    }

    @Test
    @DisplayName("somebody who removes themselves is answered first")
    void theirOwn() throws Exception {
        try (TestClient admin = as("admin")) {
            lines.remove("admin");
            writeUsers();
            assertInstanceOf(Response.Ok.class, admin.send(new Command.ReloadSecurity()));
            assertTurnedOut(admin);
        }
    }

    @Test
    @DisplayName("an AMQP client is told as well")
    void overAmqp() throws Exception {
        CompletableFuture<JMSException> told = new CompletableFuture<>();
        try (Connection alice = amqp("alice"); Connection bob = amqp("bob")) {
            alice.setExceptionListener(told::complete);
            lines.remove("alice");
            reload();
            String reason = told.get(10, TimeUnit.SECONDS).getMessage();
            assertTrue(reason.contains("removed or changed"), reason);
            bob.createSession().createProducer(bob.createSession().createQueue(QUEUE)).close();
        }
        assertFalse(audit.with("refused", "user alice has been removed or changed").isEmpty());
    }

    @Test
    @DisplayName("an AMQP client that reconnects by itself does, if its user may still sign in")
    void overAmqpWithFailover() throws Exception {
        CompletableFuture<JMSException> gaveUp = new CompletableFuture<>();
        try (Connection alice = new JmsConnectionFactory("alice", "password",
                "failover:(amqp://127.0.0.1:" + server.amqpPort() + ")").createConnection()) {
            alice.setExceptionListener(gaveUp::complete);
            alice.start();
            Session session = alice.createSession();
            MessageProducer producer = session.createProducer(session.createQueue(QUEUE));
            producer.send(session.createTextMessage("before"));

            lines.put("alice", lines.get("alice").replaceAll(":app$", ":app,admin"));
            reload();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (audit.with("auth ok", "principal=alice").size() < 2) {
                assertTrue(System.nanoTime() < deadline, "never came back: " + audit);
                Thread.sleep(20);
            }
            producer.send(session.createTextMessage("after"));
            assertEquals(2, manager.queueStats(QUEUE).orElseThrow().depth());
            assertFalse(gaveUp.isDone(), "and its application hears nothing of it");

            lines.remove("alice");
            reload();
            gaveUp.get(20, TimeUnit.SECONDS);
        }
    }

    private Connection amqp(String user) throws JMSException {
        Connection connection = new JmsConnectionFactory(user, "password",
                "amqp://127.0.0.1:" + server.amqpPort()).createConnection();
        connection.start();
        return connection;
    }
}
