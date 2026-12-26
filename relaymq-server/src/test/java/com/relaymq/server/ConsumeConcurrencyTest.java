package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Acknowledgements and commits in flight at once, against a broker with almost no threads.
 *
 * <p>The consuming half of what {@link PutConcurrencyTest} does for producing. Both an
 * acknowledgement and a commit cost a force, so each used to hold its broker thread at the disk, and
 * the number a broker could have in flight was the size of its thread pool however many clients were
 * connected. These tests put the pool at <strong>one</strong> thread and then ask for more than one
 * at a time.
 *
 * <p>They also pin the thing that makes the conversion safe rather than merely fast. The broker
 * keeps each connection's leases and open transactions in a {@link Session} with no lock on it,
 * which is sound only because one thread touches it; and a client may pipeline, so what it sent
 * first must take effect first. Both hold only because the session's records are moved on the
 * calling thread, before the wait for the disk -- never in the continuation.
 *
 * <p>Over a real socket, because the thing being tested is the broker's threading.
 */
@Timeout(60)
class ConsumeConcurrencyTest {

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

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Sends every command, then collects every answer by correlation id; see PutConcurrencyTest. */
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

    /** Puts {@code count} messages and has the client take them all, so it holds every lease. */
    private List<Long> leaseAll(TestClient client, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            manager.put(ORDERS, bytes("m" + i));
        }
        List<Long> ids = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));
            ids.add(delivered.messageId());
        }
        return ids;
    }

    private static void awaitTrue(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        fail("timed out waiting for " + what);
    }

    @Test
    @DisplayName("a consumer dropping its socket hands back two hundred leases for one force")
    void aDepartingConsumerSharesOneForce() throws Exception {
        // The disconnect is the batch's real caller, and the only one that can be driven from
        // outside the broker. A client holds as many messages as its prefetch allows, so the size
        // of a teardown is a client's decision, not the broker's -- and every one of those returns
        // used to append its record and force it on the spot, under the queue manager's lock, with
        // this broker's one thread and everything behind it waiting.
        int messages = 200;
        long forcesBefore;
        try (TestClient client = connect("consumer")) {
            leaseAll(client, messages);
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "the client is holding every message before it goes");
            forcesBefore = manager.forceCount();
        }

        awaitTrue("the departed consumer's messages to come back",
                () -> manager.queueStats(ORDERS).orElseThrow().depth() == messages);
        assertEquals(1, manager.forceCount() - forcesBefore,
                "two hundred redelivery records, one force");
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                "and nothing is still in flight for a connection that has gone");
    }

    @Test
    @DisplayName("one broker thread answers five hundred acknowledgements pipelined down one connection")
    void aPipelineOfAcknowledgementsSharesItsForces() throws Exception {
        try (TestClient client = connect("consumer")) {
            int messages = 500;
            List<Long> ids = leaseAll(client, messages);
            List<Command> commands = new ArrayList<>(messages);
            for (long id : ids) {
                commands.add(new Command.Ack(ORDERS, id, Command.NO_TRANSACTION));
            }
            long forcesBefore = manager.forceCount();

            Map<Integer, Response> answers = exchange(client, commands);

            // The milestone, measured rather than timed. An acknowledgement that held this one
            // broker thread across its force could have exactly one at the disk at a time, so five
            // hundred would cost about five hundred forces.
            long forces = manager.forceCount() - forcesBefore;
            assertTrue(forces < messages / 4,
                    "five hundred pipelined acknowledgements on one broker thread should share "
                            + "their forces, but this run used " + forces + " of them -- which is "
                            + "what it would cost if each were holding the thread while it waited");

            for (Response response : answers.values()) {
                assertInstanceOf(Response.Ok.class, response, String.valueOf(response));
            }
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
        }
    }

    @Test
    @DisplayName("one broker thread answers five hundred rejections pipelined down one connection")
    void aPipelineOfRejectionsSharesItsForces() throws Exception {
        try (TestClient client = connect("rejecter")) {
            int messages = 500;
            List<Long> ids = leaseAll(client, messages);
            List<Command> commands = new ArrayList<>(messages);
            for (long id : ids) {
                commands.add(new Command.Nack(ORDERS, id));
            }
            long forcesBefore = manager.forceCount();

            Map<Integer, Response> answers = exchange(client, commands);

            long forces = manager.forceCount() - forcesBefore;
            assertTrue(forces < messages / 4,
                    "five hundred pipelined rejections on one broker thread should share their "
                            + "forces, but this run used " + forces + " of them");

            for (Response response : answers.values()) {
                assertInstanceOf(Response.Ok.class, response, String.valueOf(response));
            }
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight());
            assertEquals(messages, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and every rejected message is back on the queue");
        }
    }

    @Test
    @DisplayName("rejecting a message whose queue has been deleted is refused, not dropped")
    void aRejectionForADeletedQueueIsRefused() throws Exception {
        // The one way the queue manager's unknown-queue refusal is reachable from here: the session
        // still remembers the lease, so the ownership check passes, and only then does the queue
        // turn out to be gone. It has to come back as a refusal the client can read -- a failed
        // future would leave the client's request unanswered and its session holding a lease for a
        // queue that no longer exists.
        try (TestClient client = connect("deleted-queue-nack")) {
            long id = leaseAll(client, 1).get(0);
            manager.deleteQueue(ORDERS);

            Response answer = client.send(new Command.Nack(ORDERS, id));

            Response.Error error = assertInstanceOf(Response.Error.class, answer,
                    "a rejection naming a queue that has gone must be answered: " + answer);
            assertEquals(ErrorCode.UNKNOWN_QUEUE, error.errorCode(),
                    "and classified, not handed back as a failed future: a future that fails reaches "
                            + "the wire as INTERNAL_ERROR, which tells a client nothing it can act on");
            assertFalse(error.message().contains("java.lang"),
                    "nor should the client be shown the name of a Java class: " + error.message());
        }
    }

    @Test
    @DisplayName("nothing pipelined behind a rejection can undo it either")
    void nothingPipelinedBehindARejectionCanUndoIt() throws Exception {
        // The same window as the acknowledgement's, and the same answer. Between a rejection being
        // forced and being applied, the queue manager still has the message in flight -- so a
        // release pipelined behind it would pass the ownership check and hand the message back with
        // its backout count untouched, quietly undoing the count the client had just asked for.
        try (TestClient client = connect("late-release-nack")) {
            long id = leaseAll(client, 1).get(0);

            int nackId = client.sendWithoutWaiting(new Command.Nack(ORDERS, id));
            int releaseId = client.sendWithoutWaiting(new Command.Release(ORDERS, id));

            Map<Integer, Response> answers = new HashMap<>();
            for (int i = 0; i < 2; i++) {
                TestClient.Received received = client.receive();
                answers.put(received.correlationId(), received.response());
            }

            assertInstanceOf(Response.Ok.class, answers.get(nackId), "the rejection stands");
            assertInstanceOf(Response.Error.class, answers.get(releaseId),
                    "and the release behind it must be refused, not allowed to undo it");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
            assertEquals(1, manager.get(ORDERS).orElseThrow().redeliveryCount(),
                    "the failed attempt is counted, which is the whole difference between a "
                            + "rejection and a release");
        }
    }

    @Test
    @DisplayName("one broker thread answers two hundred commits pipelined down one connection")
    void aPipelineOfCommitsSharesItsForces() throws Exception {
        try (TestClient client = connect("committer")) {
            int count = 200;
            // The transactions are opened and filled first -- a client has to be told a transaction's
            // id before it can put into it -- and only the commits are pipelined.
            List<Long> transactions = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                Response.TransactionBegun begun = assertInstanceOf(Response.TransactionBegun.class,
                        client.send(new Command.BeginTransaction()));
                transactions.add(begun.txnId());
                assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(
                        ORDERS, (byte) 4, 0, begun.txnId(), Map.of(), bytes("t" + i))));
            }
            List<Command> commands = new ArrayList<>(count);
            for (long txn : transactions) {
                commands.add(new Command.CommitTransaction(txn));
            }
            long forcesBefore = manager.forceCount();

            Map<Integer, Response> answers = exchange(client, commands);

            long forces = manager.forceCount() - forcesBefore;
            assertTrue(forces < count / 4,
                    "two hundred pipelined commits on one broker thread should share their forces, "
                            + "but this run used " + forces);

            for (Response response : answers.values()) {
                assertInstanceOf(Response.Ok.class, response, String.valueOf(response));
            }
            assertEquals(count, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "every committed transaction's message must be on the queue");
        }
    }

    @Test
    @DisplayName("work behind a batch of acknowledgements still gets done on the same thread")
    void theThreadStaysAvailableWhileAnAcknowledgementIsAtTheDisk() throws Exception {
        try (TestClient client = connect("mixed")) {
            List<Long> ids = leaseAll(client, 200);
            List<Command> commands = new ArrayList<>();
            for (long id : ids) {
                commands.add(new Command.Ack(ORDERS, id, Command.NO_TRANSACTION));
            }
            commands.add(new Command.Ping());
            commands.add(new Command.QueueStats(ORDERS));

            Map<Integer, Response> answers = exchange(client, commands);

            int oks = 0;
            int pongs = 0;
            int stats = 0;
            for (Response response : answers.values()) {
                if (response instanceof Response.Ok) {
                    oks++;
                } else if (response instanceof Response.Pong) {
                    pongs++;
                } else if (response instanceof Response.Stats) {
                    stats++;
                } else {
                    throw new AssertionError("unexpected answer: " + response);
                }
            }
            assertEquals(200, oks);
            assertEquals(1, pongs, "the ping behind two hundred acknowledgements was answered");
            assertEquals(1, stats);
        }
    }

    @Test
    @DisplayName("an acknowledgement pipelined ahead of its commit takes effect first")
    void pipelinedCommandsTakeEffectInTheOrderTheyWereSent() throws Exception {
        // What the session's records being moved on the connection's own thread buys. The client
        // never waits: it acknowledges inside a transaction and commits in the same breath. If the
        // acknowledgement were recorded against the session later -- on whichever thread the disk
        // released -- the commit could be handled first, and the acknowledgement would be filed
        // against a transaction that had already gone.
        int rounds = 50;
        try (TestClient client = connect("pipelined-txn")) {
            List<Long> ids = leaseAll(client, rounds);
            for (long id : ids) {
                Response.TransactionBegun begun = assertInstanceOf(Response.TransactionBegun.class,
                        client.send(new Command.BeginTransaction()));
                List<Integer> sent = List.of(
                        client.sendWithoutWaiting(new Command.Ack(ORDERS, id, begun.txnId())),
                        client.sendWithoutWaiting(new Command.CommitTransaction(begun.txnId())));
                for (int i = 0; i < sent.size(); i++) {
                    assertInstanceOf(Response.Ok.class, client.receive().response(),
                            "both the acknowledgement and the commit must be accepted");
                }
            }

            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().inFlight(),
                    "every message must have been acknowledged by its transaction");
            assertEquals(rounds, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "and none of them must have come back for redelivery");
        }
    }

    @Test
    @DisplayName("a message cannot be taken back once its acknowledgement has been sent")
    void nothingPipelinedBehindAnAcknowledgementCanUndoIt() throws Exception {
        // Why the session's records move before the wait and not after. Between an acknowledgement
        // being forced and being applied, the queue manager still has the message in flight. If the
        // session let go of the lease only at the end of that window, a release pipelined behind the
        // acknowledgement would pass the ownership check and hand back a message whose
        // acknowledgement was already on the disk -- promised to the client and about to be applied.
        // Moving the lease first means the second command is refused, which is the only honest
        // answer: the client already asked for that message to go.
        try (TestClient client = connect("late-release")) {
            long id = leaseAll(client, 1).get(0);

            int ackId = client.sendWithoutWaiting(
                    new Command.Ack(ORDERS, id, Command.NO_TRANSACTION));
            int releaseId = client.sendWithoutWaiting(new Command.Release(ORDERS, id));

            Map<Integer, Response> answers = new HashMap<>();
            for (int i = 0; i < 2; i++) {
                TestClient.Received received = client.receive();
                answers.put(received.correlationId(), received.response());
            }

            assertInstanceOf(Response.Ok.class, answers.get(ackId),
                    "the acknowledgement stands");
            assertInstanceOf(Response.Error.class, answers.get(releaseId),
                    "and the release behind it must be refused, not allowed to undo it");
            assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "the message must not have come back for redelivery");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
        }
    }

    @Test
    @DisplayName("a transaction cannot be added to once its commit has been sent")
    void nothingPipelinedBehindACommitCanJoinIt() throws Exception {
        // The same window, on the commit, where the cost of getting it wrong is higher. Between the
        // commit record being forced and being applied the queue manager still holds the
        // transaction, so a put pipelined behind the commit could be added to a transaction whose
        // outcome is already written -- and then applied along with it, without a force of its own.
        // Dropping the transaction from the session first makes that put refused instead.
        try (TestClient client = connect("late-put")) {
            Response.TransactionBegun begun = assertInstanceOf(Response.TransactionBegun.class,
                    client.send(new Command.BeginTransaction()));
            assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(
                    ORDERS, (byte) 4, 0, begun.txnId(), Map.of(), bytes("in-time"))));

            int commitId = client.sendWithoutWaiting(
                    new Command.CommitTransaction(begun.txnId()));
            int lateId = client.sendWithoutWaiting(new Command.Put(
                    ORDERS, (byte) 4, 0, begun.txnId(), Map.of(), bytes("too-late")));

            Map<Integer, Response> answers = new HashMap<>();
            for (int i = 0; i < 2; i++) {
                TestClient.Received received = client.receive();
                answers.put(received.correlationId(), received.response());
            }

            assertInstanceOf(Response.Ok.class, answers.get(commitId), "the commit stands");
            assertInstanceOf(Response.Error.class, answers.get(lateId),
                    "and the put behind it must be refused rather than joining a committed "
                            + "transaction");
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                    "only the message that was in the transaction before the commit may be there");
        }
    }

    @Test
    @DisplayName("a refused acknowledgement or commit is still refused, and costs no write")
    void refusalsAreUnaffected() throws Exception {
        try (TestClient client = connect("refused")) {
            Response notLeased = client.send(
                    new Command.Ack(ORDERS, 404L, Command.NO_TRANSACTION));
            assertInstanceOf(Response.Error.class, notLeased,
                    "a message this session never held cannot be acknowledged");

            Response unknownTransaction = client.send(new Command.CommitTransaction(9_999L));
            assertInstanceOf(Response.Error.class, unknownTransaction);

            // And the broker still works afterwards: a refusal must not have left a half-written
            // record behind it.
            List<Long> ids = leaseAll(client, 1);
            assertInstanceOf(Response.Ok.class,
                    client.send(new Command.Ack(ORDERS, ids.get(0), Command.NO_TRANSACTION)));
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().totalAcknowledged());
        }
    }

    @Test
    @DisplayName("an acknowledged message is off the disk when its client is told so")
    void anAcknowledgementIsDurableWhenItIsAnswered() throws Exception {
        try (TestClient client = connect("durable")) {
            List<Long> ids = leaseAll(client, 25);
            for (long id : ids) {
                assertInstanceOf(Response.Ok.class,
                        client.send(new Command.Ack(ORDERS, id, Command.NO_TRANSACTION)));
            }
        }
        // No clean shutdown: every one of those answers was a promise, and a kill is what tests it.
        server.close();
        server = null;
        manager.stopAbruptly();
        manager = null;

        try (QueueManager reopened =
                     QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC())) {
            assertEquals(0, reopened.queueStats(ORDERS).orElseThrow().depth(),
                    "no message this broker said it had acknowledged may come back");
            assertEquals(0, reopened.queueStats(ORDERS).orElseThrow().inFlight());
        }
    }

    @Test
    @DisplayName("a committed transaction is on the disk when its client is told so")
    void aCommitIsDurableWhenItIsAnswered() throws Exception {
        try (TestClient client = connect("durable-txn")) {
            for (int i = 0; i < 25; i++) {
                Response.TransactionBegun begun = assertInstanceOf(Response.TransactionBegun.class,
                        client.send(new Command.BeginTransaction()));
                assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(
                        ORDERS, (byte) 4, 0, begun.txnId(), Map.of(), bytes("t" + i))));
                assertInstanceOf(Response.Ok.class,
                        client.send(new Command.CommitTransaction(begun.txnId())));
            }
        }
        server.close();
        server = null;
        manager.stopAbruptly();
        manager = null;

        try (QueueManager reopened =
                     QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC())) {
            assertEquals(25, reopened.queueStats(ORDERS).orElseThrow().depth(),
                    "every transaction this broker committed must replay in full");
        }
    }
}
