package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import org.apache.qpid.jms.JmsConnectionFactory;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The in-memory half of a write must never be queued behind a thread waiting for it.
 *
 * <p>A purge, a delete and a close each wait for every appended record to have been applied before
 * they touch anything, and each waits by blocking the broker thread it is running on. A write's
 * apply therefore cannot be scheduled onto the broker pool: the moment the pool hands one to a
 * thread already waiting that way, the apply waits for the thread and the thread waits for the
 * apply. This broker hung exactly so -- certainly on a single-threaded pool, and one time in
 * {@code n} on a pool of {@code n}.
 *
 * <p>It is a hang with nothing to show for it. No stack is printed, no test timeout fires, and
 * {@code @Timeout} here cannot break it either, because the wait swallows interrupts deliberately --
 * a Java {@code FileChannel} is interruptible and letting an interrupt reach one closes the log for
 * good. So these tests are written to fail by hanging, and the suite's own wall clock is what
 * reports them. The fix is a pool of its own for applies; see {@link RelayMqServer}.
 *
 * <p>Every test here pipelines the wholesale operation immediately behind the write, without waiting
 * for the write's answer, because the window is the one between a record being appended and its
 * force landing -- a millisecond or two, and wide open to anything already in the socket buffer.
 */
@Timeout(60)
class AppliesAreNotStarvedTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void setUp() throws Exception {
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        // One broker thread, which makes a starved apply a certainty rather than a one-in-n chance.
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

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Command.Put put(String body) {
        return new Command.Put(ORDERS, (byte) 4, 0, Command.NO_TRANSACTION, Map.of(), bytes(body));
    }

    /** Sends every command without waiting, then collects the answers by correlation id. */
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

    @Test
    @DisplayName("a purge pipelined behind a put does not starve the put's apply")
    void aPurgeBehindAPut() throws Exception {
        try (TestClient client = connect("purger")) {
            Map<Integer, Response> answers =
                    exchange(client, List.of(put("one"), new Command.PurgeQueue(ORDERS)));

            // Both answered at all is the assertion. What the purge removed is not: it is allowed to
            // find the message or not, depending on which side of the apply it landed -- what it may
            // not do is wait forever for an apply queued behind itself.
            int puts = 0;
            int purges = 0;
            for (Response response : answers.values()) {
                if (response instanceof Response.PutAccepted) {
                    puts++;
                } else if (response instanceof Response.Purged) {
                    purges++;
                } else {
                    throw new AssertionError("unexpected answer: " + response);
                }
            }
            assertEquals(1, puts);
            assertEquals(1, purges);
        }
    }

    @Test
    @DisplayName("a delete pipelined behind a put does not starve the put's apply")
    void aDeleteBehindAPut() throws Exception {
        try (TestClient client = connect("deleter")) {
            Map<Integer, Response> answers =
                    exchange(client, List.of(put("one"), new Command.DeleteQueue(ORDERS)));

            assertEquals(2, answers.size());
            assertTrue(answers.values().stream().anyMatch(r -> r instanceof Response.PutAccepted),
                    "the put must be answered: " + answers.values());
        }
    }

    @Test
    @DisplayName("a purge does not starve an AMQP transfer's apply either")
    void aPurgeBehindAnAmqpTransfer() throws Exception {
        // The same deadlock, reached from the other listener. An AMQP connection runs its own
        // applies on the thread it is pinned to, which is safe only because nothing an AMQP
        // connection does waits for an apply. A purge does wait, and it arrives on the native
        // listener -- so if the two listeners shared a pool, a purge blocking the one thread here
        // would be blocking the very thread an AMQP transfer's apply was queued on. They do not
        // share a pool, and this is the test that says so.
        ConnectionFactory factory = new JmsConnectionFactory(
                "amqp://127.0.0.1:" + server.amqpPort() + "?jms.forceAsyncSend=true");
        try (Connection amqp = factory.createConnection();
             TestClient client = connect("amqp-purger")) {
            amqp.start();
            Session session = amqp.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(session.createQueue(ORDERS));

            // Asynchronous sends, so these return with their records still at the disk and their
            // applies still owed. One in flight is enough for the deadlock; two hundred makes
            // 'in flight when the purge lands' a certainty rather than a race worth re-running.
            for (int i = 0; i < 200; i++) {
                producer.send(session.createTextMessage("order-" + i));
            }

            assertInstanceOf(Response.Purged.class, client.send(new Command.PurgeQueue(ORDERS)),
                    "the purge must come back, which it cannot if it is waiting for an apply "
                            + "queued on the thread it is blocking");

            session.close();
            // And the transfers really were accepted, rather than the purge having been answered
            // because nothing was ever outstanding.
            assertEquals(200, manager.queueStats(ORDERS).orElseThrow().totalEnqueued(),
                    "all two hundred transfers were enqueued, so the purge really did land with "
                            + "applies outstanding rather than with nothing to wait for");
        }
    }

    @Test
    @DisplayName("a purge pipelined behind an acknowledgement does not starve its apply")
    void aPurgeBehindAnAcknowledgement() throws Exception {
        try (TestClient client = connect("ack-purger")) {
            manager.put(ORDERS, bytes("one"));
            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));

            Map<Integer, Response> answers = exchange(client, List.of(
                    new Command.Ack(ORDERS, delivered.messageId(), Command.NO_TRANSACTION),
                    new Command.PurgeQueue(ORDERS)));

            assertEquals(2, answers.size());
            assertTrue(answers.values().stream().anyMatch(r -> r instanceof Response.Ok),
                    "the acknowledgement must be answered: " + answers.values());
        }
    }

    @Test
    @DisplayName("a purge pipelined behind a rejection does not starve its apply")
    void aPurgeBehindARejection() throws Exception {
        try (TestClient client = connect("nack-purger")) {
            manager.put(ORDERS, bytes("one"));
            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));

            Map<Integer, Response> answers = exchange(client, List.of(
                    new Command.Nack(ORDERS, delivered.messageId()),
                    new Command.PurgeQueue(ORDERS)));

            assertEquals(2, answers.size());
            assertTrue(answers.values().stream().anyMatch(r -> r instanceof Response.Ok),
                    "the rejection must be answered: " + answers.values());
        }
    }

    @Test
    @DisplayName("a purge pipelined behind a commit does not starve the commit's apply")
    void aPurgeBehindACommit() throws Exception {
        try (TestClient client = connect("commit-purger")) {
            Response.TransactionBegun begun = assertInstanceOf(Response.TransactionBegun.class,
                    client.send(new Command.BeginTransaction()));
            assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(
                    ORDERS, (byte) 4, 0, begun.txnId(), Map.of(), bytes("in-txn"))));

            Map<Integer, Response> answers = exchange(client, List.of(
                    new Command.CommitTransaction(begun.txnId()),
                    new Command.PurgeQueue(ORDERS)));

            assertEquals(2, answers.size());
            assertTrue(answers.values().stream().anyMatch(r -> r instanceof Response.Ok),
                    "the commit must be answered: " + answers.values());
        }
    }

    @Test
    @DisplayName("a broker shuts down with writes still being applied")
    void aShutdownBehindAPut() throws Exception {
        // close waits for applies the same way a purge does, on the thread calling it. A test server
        // closes on the test's own thread rather than a broker thread, so this is the weaker of the
        // two cases -- but it is the one a real shutdown runs, and it must not hang either.
        //
        // The connection stays open across the close on purpose: dropping it first would let the
        // broker abandon the pipeline as a departed client's work, and there would be nothing left
        // for the drain to have to finish.
        int accepted = 0;
        try (TestClient client = connect("closer")) {
            for (int i = 0; i < 50; i++) {
                client.sendWithoutWaiting(put("m" + i));
            }
            for (int i = 0; i < 50; i++) {
                if (client.receive().response() instanceof Response.PutAccepted) {
                    accepted++;
                }
            }

            server.close();
            server = null;
        }

        assertEquals(50, accepted, "every pipelined put should have been accepted");
        assertEquals(accepted, manager.queueStats(ORDERS).orElseThrow().depth(),
                "every put this broker acknowledged must have been applied, not abandoned at "
                        + "shutdown");
    }
}
