package com.relaymq.server;

import com.relaymq.api.PropertyValue;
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
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Who may send dead letters back, and what they are told, over a socket.
 *
 * <p>One dead letter queue holds the messages of many queues, and the broker writes to those on behalf
 * of whoever asks. Both are ways for a right to one queue to become a right to another.
 */
class RequeueRightsTest {

    private static final String DEAD = QueueConfig.DEFAULT_DEAD_LETTER_QUEUE;

    @TempDir
    Path directory;

    private QueueManager manager;
    private RelayMqServer server;
    private LogLines audit;

    /** Everybody's role is their own name. */
    @BeforeEach
    void startBroker() throws Exception {
        Path policy = directory.resolve("policy");
        Files.write(policy, List.of(
                "all:*:put,consume,browse,admin",
                "orders:" + DEAD + ":admin,put",
                "orders:ORDERS:put",
                "orders:MINE:put,consume",
                "reader:" + DEAD + ":admin,consume",
                "reader:MINE:put",
                "consumer:*:put,consume,browse"));
        SecurityConfig security = new SecurityConfig(offered -> {
            String name = ((Credentials.Password) offered).username();
            return new Principal(name, Set.of(name));
        }, AccessPolicy.load(policy), null, true);
        manager = QueueManager.open(directory.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        for (String queue : List.of("ORDERS", "PAYROLL", "MINE")) {
            manager.defineQueue(new QueueConfig(queue, true, 0, DEAD, Duration.ofSeconds(30)));
        }
        deadLetter("ORDERS", "an order");
        deadLetter("PAYROLL", "a salary");
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withSecurity(security));
        audit = new LogLines(Audit.LOGGER_NAME);
    }

    @AfterEach
    void stopBroker() throws IOException {
        audit.close();
        server.close();
        manager.close();
    }

    private void deadLetter(String queue, String body) throws IOException {
        manager.put(queue, body.getBytes(StandardCharsets.UTF_8));
        manager.negativeAcknowledge(queue, manager.get(queue).orElseThrow().id());
    }

    private TestClient as(String user) throws IOException {
        TestClient client = TestClient.open("127.0.0.1", server.port());
        assertInstanceOf(Response.Connected.class, client.send(new Command.Connect(
                Protocol.VERSION, user, Credentials.password(user, "password".toCharArray()))));
        return client;
    }

    private Response ask(String user, Command command) throws IOException {
        try (TestClient client = as(user)) {
            return client.send(command);
        }
    }

    private ErrorCode refusal(String user, Command command) throws IOException {
        return assertInstanceOf(Response.Error.class, ask(user, command), command.toString())
                .errorCode();
    }

    private static Command.Requeue requeue(String queue, String target) {
        return new Command.Requeue(queue, target, Integer.MAX_VALUE, "");
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    @Test
    @DisplayName("an administrator of everything sends everything back, and it is in the audit log")
    void everything() throws Exception {
        assertEquals(new Response.Requeued(2, 0, 0, 0, 0, 0, 0, 0, ""), ask("all", requeue(DEAD, "")));
        assertEquals(1, depth("ORDERS"));
        assertEquals(1, depth("PAYROLL"));
        assertEquals(1, audit.with("principal=all", "operation=requeue", DEAD,
                "2 message(s) to where they came from").size(), audit.toString());
    }

    @Test
    @DisplayName("messages of a queue the caller may not write to stay, and are only counted")
    void otherPeoplesMessages() throws Exception {
        assertEquals(new Response.Requeued(1, 1, 0, 0, 0, 1, 0, 0, ""), ask("orders", requeue(DEAD, "")));
        assertEquals(1, depth("ORDERS"));
        assertEquals(0, depth("PAYROLL"));
        assertEquals(1, depth(DEAD));
        assertEquals(1, audit.with("denied", "principal=orders", "permission=put", "queue=PAYROLL")
                .size(), audit.toString());

        manager.deleteQueue("PAYROLL");
        assertEquals(new Response.Requeued(0, 1, 0, 0, 0, 1, 0, 0, ""), ask("orders", requeue(DEAD, "")),
                "nor are they told whether there still is such a queue");
    }

    @Test
    @DisplayName("sending them to a queue of one's own takes the right to read them")
    void notAWayToReadThem() throws Exception {
        assertEquals(ErrorCode.NOT_AUTHORIZED, refusal("orders", requeue(DEAD, "MINE")));
        assertEquals(2, depth(DEAD));
        assertEquals(new Response.Requeued(2, 0, 0, 0, 0, 0, 0, 0, ""), ask("reader", requeue(DEAD, "MINE")));
        assertEquals(1, audit.with("principal=reader", "operation=requeue", DEAD,
                "2 message(s) to MINE").size(), audit.toString());
    }

    @Test
    @DisplayName("nor of writing where one may not, or of finding out what is there")
    void whatIsRefused() throws Exception {
        assertEquals(ErrorCode.NOT_AUTHORIZED, refusal("consumer", requeue(DEAD, "")));
        assertEquals(ErrorCode.NOT_AUTHORIZED, refusal("consumer", requeue("NO.SUCH", "")));
        assertEquals(ErrorCode.NOT_AUTHORIZED, refusal("reader", requeue(DEAD, "PAYROLL")));
        assertEquals(ErrorCode.NOT_AUTHORIZED, refusal("reader", requeue(DEAD, "NO.SUCH")));
        assertEquals(ErrorCode.INVALID_ARGUMENT, refusal("all", requeue(DEAD, "RelayMQ.SUB.x")));
        assertEquals(ErrorCode.INVALID_ARGUMENT, refusal("all", requeue(DEAD, DEAD)));
        assertEquals(ErrorCode.INVALID_ARGUMENT, refusal("all", new Command.Requeue(DEAD, "", 0, "")));
        assertEquals(ErrorCode.UNKNOWN_QUEUE, refusal("all", requeue("NO.SUCH", "")));
        assertEquals(ErrorCode.UNKNOWN_QUEUE, refusal("all", requeue(DEAD, "NO.SUCH")));
        assertEquals(2, depth(DEAD));
    }

    @Test
    @DisplayName("somebody who may write to the dead letter queue cannot have the broker write elsewhere")
    void aForgedSource() throws Exception {
        assertInstanceOf(Response.PutAccepted.class, ask("orders", new Command.Put(DEAD, (byte) 9, 0L,
                Command.NO_TRANSACTION, Map.of("RELAYMQ_SourceQueue", PropertyValue.of("PAYROLL")),
                "a raise".getBytes(StandardCharsets.UTF_8))));
        assertEquals(new Response.Requeued(2, 1, 0, 1, 0, 0, 0, 0, ""), ask("all", requeue(DEAD, "")));
        assertEquals(1, depth("PAYROLL"), "its own message and not the other");
    }

    @Test
    @DisplayName("a consumer waiting on the queue is given the message at once")
    void aWaitingConsumer() throws Exception {
        try (TestClient consumer = as("all")) {
            consumer.sendWithoutWaiting(new Command.Get("ORDERS", 20_000, Command.Get.ANY));
            consumer.sendWithoutWaiting(new Command.Ping());
            assertInstanceOf(Response.Pong.class, consumer.receive().response());
            long before = System.nanoTime();
            ask("all", requeue(DEAD, ""));
            Response.Delivered back =
                    assertInstanceOf(Response.Delivered.class, consumer.receive().response());
            assertEquals("an order", new String(back.body(), StandardCharsets.UTF_8));
            assertTrue(System.nanoTime() - before < Duration.ofSeconds(10).toNanos());
        }
    }
}
