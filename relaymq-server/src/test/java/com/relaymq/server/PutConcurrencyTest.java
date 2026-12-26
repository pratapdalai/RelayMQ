package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writes in flight at once, against a broker with almost no threads.
 *
 * <p>A put used to hold its broker thread for the whole of its {@code fsync}, so the number of
 * writes a broker could have at the disk was the size of its thread pool, however many clients were
 * connected. These tests put the pool at <strong>one</strong> thread and then ask the broker to do
 * more than one thing at a time: a blocking put would deadlock or serialise, and a continuation does
 * not.
 *
 * <p>Over a real socket, because the thing being tested is the broker's threading, and a test that
 * called the handler directly would be using the test's own threads instead of the broker's.
 */
@Timeout(60)
class PutConcurrencyTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void setUp() throws Exception {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        // One broker thread. Every connection in these tests is pinned to it.
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withBrokerThreads(1));
        manager.defineQueue(QueueConfig.persistent(ORDERS));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private TestClient connect(String id) throws Exception {
        return TestClient.openAndConnect(server.bindAddress(), server.port(), id);
    }

    /**
     * Sends every command, then collects every answer by correlation id.
     *
     * <p>By id rather than in order, deliberately: a put is answered when its record is durable, and
     * one force covers many records, so two puts can be answered in either order. That is what the
     * correlation id is for, and a client that assumed otherwise would be relying on something this
     * protocol never promised.
     */
    private static Map<Integer, Response> exchange(TestClient client, List<Command> commands)
            throws Exception {
        List<Integer> sent = new ArrayList<>(commands.size());
        for (Command command : commands) {
            sent.add(client.sendWithoutWaiting(command));
        }
        Map<Integer, Response> answers = new HashMap<>();
        for (int i = 0; i < sent.size(); i++) {
            TestClient.Received received = client.receive();
            answers.put(received.correlationId(), received.response());
        }
        for (Integer correlationId : sent) {
            assertTrue(answers.containsKey(correlationId),
                    "no answer came back for request " + correlationId);
        }
        return answers;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Command.Put put(String body) {
        return new Command.Put(ORDERS, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(), bytes(body));
    }

    @Test
    @DisplayName("one broker thread answers five hundred puts pipelined down one connection")
    void aPipelineIsNotBoundedByTheThreadThatCarriesIt() throws Exception {
        try (TestClient client = connect("pipeliner")) {
            int messages = 500;
            List<Command> commands = new ArrayList<>(messages);
            for (int i = 0; i < messages; i++) {
                commands.add(put("m" + i));
            }
            long forcesBefore = manager.forceCount();

            Map<Integer, Response> answers = exchange(client, commands);

            // The milestone, measured rather than timed. A put that held this one broker thread
            // across its force could have exactly one write at the disk at a time, so five hundred
            // puts would cost about five hundred forces. Holding no thread, they pile up behind
            // whichever force is running and go out together.
            long forces = manager.forceCount() - forcesBefore;
            assertTrue(forces < messages / 4,
                    "five hundred pipelined puts on one broker thread should share their forces, "
                            + "but this run used " + forces + " of them -- which is what it would "
                            + "cost if each put were holding the thread while it waited");

            Set<Long> ids = new HashSet<>();
            for (Response response : answers.values()) {
                Response.PutAccepted accepted = assertInstanceOf(Response.PutAccepted.class, response,
                        String.valueOf(response));
                assertTrue(ids.add(accepted.messageId()), "every put must get its own id");
            }
            assertEquals(messages, ids.size());
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a put in flight does not stop the same thread answering everything else")
    void theThreadStaysAvailableWhileAPutIsAtTheDisk() throws Exception {
        // The point of the milestone, as a client can see it: with one broker thread, work issued
        // behind a batch of puts still gets done, because none of those puts is sitting on the
        // thread waiting for a disk.
        try (TestClient client = connect("mixed")) {
            List<Command> commands = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                commands.add(put("m" + i));
            }
            int pingId = commands.size();
            commands.add(new Command.Ping());
            commands.add(new Command.QueueStats(ORDERS));

            Map<Integer, Response> answers = exchange(client, commands);

            int puts = 0;
            int pongs = 0;
            int stats = 0;
            for (Response response : answers.values()) {
                if (response instanceof Response.PutAccepted) {
                    puts++;
                } else if (response instanceof Response.Pong) {
                    pongs++;
                } else if (response instanceof Response.Stats) {
                    stats++;
                } else {
                    throw new AssertionError("unexpected answer: " + response);
                }
            }
            assertEquals(200, puts);
            assertEquals(1, pongs, "the ping behind two hundred puts was answered");
            assertEquals(1, stats);
            assertEquals(200, manager.queueStats(ORDERS).orElseThrow().depth());
            assertTrue(pingId > 0);
        }
    }

    @Test
    @DisplayName("eight connections on one broker thread all get their messages stored")
    void manyConnectionsShareOneThread() throws Exception {
        int clients = 8;
        int each = 50;
        List<TestClient> connections = new ArrayList<>();
        try {
            // Every connection sends all of its puts before any of them reads an answer, so all
            // eight have work outstanding on the one broker thread at the same time.
            List<List<Integer>> sent = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                TestClient client = connect("producer-" + c);
                connections.add(client);
                List<Integer> ids = new ArrayList<>();
                for (int i = 0; i < each; i++) {
                    ids.add(client.sendWithoutWaiting(put("c" + c + "-m" + i)));
                }
                sent.add(ids);
            }

            Set<Long> messageIds = new HashSet<>();
            for (int c = 0; c < clients; c++) {
                TestClient client = connections.get(c);
                for (int i = 0; i < sent.get(c).size(); i++) {
                    Response.PutAccepted accepted = assertInstanceOf(Response.PutAccepted.class,
                            client.receive().response());
                    assertTrue(messageIds.add(accepted.messageId()));
                }
            }
            assertEquals(clients * each, messageIds.size());
            assertEquals(clients * each, manager.queueStats(ORDERS).orElseThrow().depth());
        } finally {
            for (TestClient client : connections) {
                client.close();
            }
        }
    }

    @Test
    @DisplayName("a refused put is still refused, and refused before anything reaches the disk")
    void refusalsAreUnaffected() throws Exception {
        try (TestClient client = connect("refused")) {
            Response unknownQueue = client.send(new Command.Put("NO.SUCH.QUEUE", (byte) 4, 0,
                    Command.NO_TRANSACTION, Map.of(), bytes("x")));
            assertInstanceOf(Response.Error.class, unknownQueue);

            Response unknownTransaction = client.send(new Command.Put(ORDERS, (byte) 4, 0,
                    9_999L, Map.of(), bytes("x")));
            assertInstanceOf(Response.Error.class, unknownTransaction);

            // And the broker is still working afterwards: a refusal must not have left a half-written
            // put behind it.
            assertInstanceOf(Response.PutAccepted.class, client.send(put("fine")));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a message put through the continuation is on the disk when its client is told so")
    void anAcknowledgedPutIsOnTheDisk() throws Exception {
        try (TestClient client = connect("durable")) {
            for (int i = 0; i < 25; i++) {
                assertInstanceOf(Response.PutAccepted.class, client.send(put("m" + i)));
            }
        }
        // No clean shutdown: every one of those answers was a promise, and a kill is what tests it.
        server.close();
        server = null;
        manager.stopAbruptly();
        manager = null;

        try (QueueManager reopened =
                     QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC())) {
            assertEquals(25, reopened.queueStats(ORDERS).orElseThrow().depth(),
                    "every put this broker acknowledged must come back");
        }
    }
}
