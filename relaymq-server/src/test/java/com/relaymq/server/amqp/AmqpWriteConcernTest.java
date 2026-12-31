package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.AmqpError;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.replication.ReplicationService;
import com.relaymq.server.replication.WriteConcern;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What an AMQP sender is told while the replicas have yet to get what it sent, frame by frame.
 *
 * <p>{@code ReplicatedAnswersTest} has the same promise from the outside, through Qpid's client. This is
 * for the moments in between, which a test has to be able to hold still: the replica is a call to
 * {@code recordFetch}, and the ten seconds are over when the test says so.
 */
class AmqpWriteConcernTest {

    private static final String ORDERS = "ORDERS";
    private static final long PRODUCER = 1;
    private static final long COORDINATOR = 2;

    @TempDir
    Path tempDir;

    /** The scheduler the broker times its waits with, which runs nothing until it is told to. */
    private static final class Timeouts extends ScheduledThreadPoolExecutor {

        private final Deque<Callable<?>> waiting = new ArrayDeque<>();
        private boolean stopping;

        Timeouts() {
            super(1);
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> timeout, long delay, TimeUnit unit) {
            if (stopping) {
                throw new RejectedExecutionException("stopping");
            }
            waiting.add(timeout);
            // Something to cancel, a day from now.
            return super.schedule(() -> null, 1, TimeUnit.DAYS);
        }

        void runOut() throws Exception {
            while (!waiting.isEmpty()) {
                waiting.poll().call();
            }
        }
    }

    private final Timeouts timeouts = new Timeouts();
    private final AmqpLinkRegistry links = new AmqpLinkRegistry();
    private QueueManager manager;
    private ReplicationService replication;
    private WriteConcern writeConcern;
    private FramePeer peer;

    @BeforeEach
    void lead() throws Exception {
        manager = QueueManager.open(tempDir);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        replication = new ReplicationService(ReplicationConfig.leader("leader").withMinimumReplicas(1)
                .withLeaseTimeout(Duration.ofHours(1)), manager);
        replication.start();
        writeConcern = new WriteConcern(manager, replication, timeouts);
        replicaCatchesUp();
        peer = connect("first");
    }

    @AfterEach
    void stop() throws Exception {
        peer.drop();
        timeouts.shutdownNow();
        replication.close();
        manager.close();
    }

    private FramePeer connect(String connectionId) {
        SecurityConfig security = new SecurityConfig(
                credentials -> new Principal("app", Set.of("app")),
                AccessPolicy.of(List.of(AccessPolicy.rule("app", "*", Permission.values()))),
                null, true);
        return new FramePeer(manager, security, links, connectionId, "shop", writeConcern);
    }

    /** The one replica asks for what comes after everything there is, and so has all of it. */
    private void replicaCatchesUp() {
        replication.recordFetch("replica", manager.nextSequence());
    }

    /** Runs what the connection owes until this many of its answers are waiting for the replica. */
    private void untilWaitingForReplicas(int answers) {
        while (replication.registry().waitingWrites() < answers) {
            peer.thread.runNext();
        }
    }

    private List<Performative.Disposition> answers() {
        return peer.all(Performative.Disposition.class);
    }

    private int depth() {
        return manager.queueStats(ORDERS).orElseThrow().depth();
    }

    private static String condition(AmqpError error) {
        return String.valueOf(error.condition());
    }

    // -- transfers ---------------------------------------------------------------------------

    @Test
    @DisplayName("a transfer is accepted when a replica has it and not when the disk does")
    void aTransferWaits() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        long id = peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);

        assertEquals(1, depth(), "it is on this broker's queue");
        assertEquals(List.of(), answers(), "and its sender has not been told so");

        replicaCatchesUp();
        assertEquals(List.of(), answers(), "nothing is written by the thread that serves the replica");
        peer.thread.settle(peer.connection);

        Performative.Disposition answer = peer.last(Performative.Disposition.class);
        assertEquals(id, answer.first().longValue());
        assertEquals("accepted", FramePeer.name(answer.state()));
        assertEquals(Boolean.TRUE, answer.settled());
        assertEquals(1, answers().size());
    }

    @Test
    @DisplayName("a publication is held for the replicas like a message to a queue")
    void aPublicationWaits() throws Exception {
        manager.createSubscription(new Subscription("audit", TopicFilter.parse("news"), "", true));
        replicaCatchesUp();
        peer.sendOn(PRODUCER, "news", FramePeer.topic(false, "news", false), false);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        assertEquals(List.of(), answers());

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Disposition.class).state()));
    }

    @Test
    @DisplayName("a message sent as settled waits for nobody, and is kept even with no replica about")
    void nobodyToTell() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        peer.send(PRODUCER, "one", null, Boolean.TRUE);
        assertEquals(0, replication.registry().waitingWrites());
        assertEquals(0, peer.connection.writesInFlight());

        replication.registry().forget("replica");
        peer.send(PRODUCER, "two", null, Boolean.TRUE);
        assertEquals(2, depth(), "one disk is better than none for a sender that is promised neither");
        assertEquals(List.of(), answers());
    }

    @Test
    @DisplayName("a leader that has lost its replicas refuses a transfer before storing it")
    void refusedUpFront() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        replication.registry().forget("replica");
        peer.send(PRODUCER, "one");

        assertEquals("rejected " + AmqpError.RESOURCE_LIMIT_EXCEEDED,
                FramePeer.name(peer.last(Performative.Disposition.class).state()));
        assertEquals(0, depth());
        assertEquals(0, replication.registry().waitingWrites());
    }

    @Test
    @DisplayName("a transfer whose replicas were too slow is answered as not known, and may be sent again")
    void tooSlow() throws Exception {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        timeouts.runOut();
        peer.thread.settle(peer.connection);

        Performative.Disposition answer = peer.last(Performative.Disposition.class);
        DeliveryState.Outcome outcome = DeliveryState.outcomeOf(answer.state());
        assertEquals(DeliveryState.MODIFIED_CODE, outcome.code());
        assertTrue(outcome.deliveryFailed());
        assertFalse(outcome.undeliverableHere());
        assertEquals(Boolean.TRUE, answer.settled(), "it has nothing more to say about this one");
        assertEquals(0, replication.registry().waitingWrites());

        // And the link goes on.
        replicaCatchesUp();
        peer.sendAhead(PRODUCER, "two");
        untilWaitingForReplicas(1);
        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Disposition.class).state()));
        assertFalse(peer.isClosed());
    }

    @Test
    @DisplayName("a broker that is stopping, and can time nothing, does not say yes either")
    void stopping() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        timeouts.stopping = true;
        peer.send(PRODUCER, "one");
        assertEquals(DeliveryState.MODIFIED_CODE, DeliveryState.outcomeOf(
                peer.last(Performative.Disposition.class).state()).code());
        assertEquals(0, replication.registry().waitingWrites());
    }

    // -- a sender that settles in two phases ---------------------------------------------------

    @Test
    @DisplayName("a resend of something only this broker has waits as the first one did")
    void aResendWaitsToo() throws Exception {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), true);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        timeouts.runOut();
        peer.thread.settle(peer.connection);
        Performative.Disposition first = peer.last(Performative.Disposition.class);
        assertEquals(DeliveryState.MODIFIED_CODE, DeliveryState.outcomeOf(first.state()).code());
        assertEquals(Boolean.FALSE, first.settled(), "the claim stands, for it to ask again");

        peer.forget();
        long again = peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        assertEquals(List.of(), answers(), "being recognised is not being replicated");

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        Performative.Disposition answer = peer.last(Performative.Disposition.class);
        assertEquals(again, answer.first().longValue());
        assertEquals("accepted", FramePeer.name(answer.state()));
        assertEquals(Boolean.FALSE, answer.settled());
        assertEquals(1, depth(), "one message, however often it was sent");

        // Now that the replica has it there is nothing to wait for.
        peer.forget();
        peer.sendAhead(PRODUCER, "one");
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Disposition.class).state()));
    }

    @Test
    @DisplayName("a link that comes back is told accepted only of what the replicas have")
    void theUnsettledMap() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), true);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        peer.drop();

        peer = connect("second");
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), true);
        var unsettled = peer.last(Performative.Attach.class).unsettled();
        assertEquals(Set.of(FramePeer.binary("one")), unsettled.keySet());
        assertNull(unsettled.get(FramePeer.binary("one")), "held, and how it went is not known");
        peer.drop();

        replicaCatchesUp();
        peer = connect("third");
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), true);
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Attach.class).unsettled()
                .get(FramePeer.binary("one"))));
    }

    // -- transactions --------------------------------------------------------------------------

    @Test
    @DisplayName("a transaction waits once, at its commit")
    void aCommitWaits() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        Binary txn = peer.begin(COORDINATOR);
        peer.send(PRODUCER, "one", Transactions.transactionalState(txn, null), null);
        assertEquals(0, replication.registry().waitingWrites(),
                "accepted into the transaction, which promises nothing yet");

        peer.forget();
        peer.dischargeAhead(COORDINATOR, txn, false);
        untilWaitingForReplicas(1);
        assertEquals(1, depth());
        assertEquals(List.of(), answers());

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Disposition.class).state()));
    }

    @Test
    @DisplayName("a commit whose replicas were too slow is neither accepted nor rolled back")
    void aCommitInDoubt() throws Exception {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        Binary txn = peer.begin(COORDINATOR);
        peer.send(PRODUCER, "one", Transactions.transactionalState(txn, null), null);
        peer.forget();
        peer.dischargeAhead(COORDINATOR, txn, false);
        untilWaitingForReplicas(1);
        timeouts.runOut();
        peer.thread.settle(peer.connection);

        assertEquals(List.of(), answers(), "there is no outcome that says it");
        Performative.Detach detach = peer.last(Performative.Detach.class);
        assertEquals(COORDINATOR, detach.handle().longValue());
        assertEquals(String.valueOf(AmqpError.INTERNAL_ERROR), condition(detach.error()));
        assertTrue(detach.error().description().contains("committed on this broker's disk"),
                detach.error().description());
        assertFalse(peer.isClosed(), "the producer on this session has done nothing wrong");

        // The client answers the detach and starts again.
        peer.detach(COORDINATOR, true);
        Binary next = peer.begin(COORDINATOR);
        peer.dischargeAhead(COORDINATOR, next, true);
        peer.thread.settle(peer.connection);
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Disposition.class).state()));
    }

    @Test
    @DisplayName("a commit is refused before it is written if there is no replica, and is rolled back")
    void aCommitRefusedUpFront() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        Binary txn = peer.begin(COORDINATOR);
        peer.send(PRODUCER, "one", Transactions.transactionalState(txn, null), null);
        replication.registry().forget("replica");

        assertEquals("rejected " + Transactions.ROLLBACK, FramePeer.name(peer.commit(COORDINATOR, txn)));
        assertEquals(0, depth());
        assertEquals("rejected " + Transactions.UNKNOWN_ID,
                FramePeer.name(peer.commit(COORDINATOR, txn)));
    }

    // -- what may happen meanwhile -------------------------------------------------------------

    @Test
    @DisplayName("a broker that stops leading closes the connection, and leaves the deliveries unsettled")
    void leadershipEnds() throws Exception {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        Binary txn = peer.begin(COORDINATOR);
        peer.send(PRODUCER, "in the transaction", Transactions.transactionalState(txn, null), null);
        peer.forget();
        peer.sendAhead(PRODUCER, "one");
        peer.dischargeAhead(COORDINATOR, txn, false);
        untilWaitingForReplicas(2);

        manager.demote("other");
        replication.registry().leadershipLost();
        peer.thread.settle(peer.connection);

        assertEquals(List.of(), answers());
        assertEquals(List.of(COORDINATOR), peer.all(Performative.Detach.class).stream()
                .map(detach -> detach.handle().longValue()).toList(), "for the commit in doubt");
        AmqpError why = peer.last(Performative.Close.class).error();
        assertEquals(String.valueOf(AmqpError.CONNECTION_FORCED), condition(why));
        assertTrue(why.description().contains("other"), "it says who leads: " + why.description());
    }

    /** A commit that is on this broker's queue and waits for the replica. */
    private void commitAhead() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        Binary txn = peer.begin(COORDINATOR);
        peer.send(PRODUCER, "one", Transactions.transactionalState(txn, null), null);
        peer.forget();
        peer.dischargeAhead(COORDINATOR, txn, false);
        untilWaitingForReplicas(1);
    }

    /** That the client was told, once and before the end, that nobody knows about its commit. */
    private void assertLeftInDoubt(Class<? extends Performative> end) {
        assertEquals(List.of(), answers());
        List<Performative> last = peer.all(Performative.class).stream()
                .filter(said -> !(said instanceof Performative.Flow)).toList();
        assertEquals(List.of(Performative.Detach.class, end),
                last.stream().map(Object::getClass).toList());
        Performative.Detach detach = (Performative.Detach) last.get(0);
        assertEquals(COORDINATOR, detach.handle().longValue());
        assertTrue(detach.error().description().contains("not known whether the transaction committed"),
                detach.error().description());

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals(List.of(), answers(), "it has been said");
        assertEquals(1, peer.all(Performative.Detach.class).size());
        assertEquals(1, depth(), "and the commit stands");
    }

    @Test
    @DisplayName("a connection closed over something else leaves a waiting commit in doubt too")
    void closedOverSomethingElse() {
        commitAhead();
        peer.sendAhead(99, "on a link that was never attached");
        assertLeftInDoubt(Performative.Close.class);
    }

    @Test
    @DisplayName("and so does a session that is ended")
    void sessionEndedOverSomethingElse() {
        commitAhead();
        peer.performAhead(new Performative.Disposition(Boolean.TRUE, UInt.ZERO, UInt.ZERO,
                Boolean.TRUE, Transactions.transactionalState(FramePeer.binary("no such"),
                        DeliveryState.ACCEPTED), null));
        assertLeftInDoubt(Performative.End.class);
    }

    @Test
    @DisplayName("and one whose coordinator was closed already, and was to be told after the answer")
    void closedAfterItsCoordinator() {
        commitAhead();
        // What a coordinator cannot answer, for which it is closed.
        peer.sendAhead(COORDINATOR, "sent as settled", null, Boolean.TRUE);
        assertEquals(List.of(), peer.all(Performative.Detach.class), "the commit comes first");
        peer.sendAhead(99, "on a link that was never attached");
        assertLeftInDoubt(Performative.Close.class);
    }

    @Test
    @DisplayName("a resend to a broker that stops leading while it waits is not accepted")
    void leadershipEndsUnderAResend() throws Exception {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), true);
        peer.sendAhead(PRODUCER, "one");
        peer.sendAhead(PRODUCER, "two");
        untilWaitingForReplicas(2);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(3);

        manager.demote("");
        manager.assumeLeadership(manager.epoch() + 1, "leader");
        replication.registry().leadershipLost();
        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals(List.of(), answers(), "it leads again, and that is another leadership");
        assertTrue(peer.isClosed());
    }

    @Test
    @DisplayName("an answer that finds its session or its connection gone is dropped, and is not owed")
    void theClientIsGone() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        peer.performAhead(new Performative.End(null));
        peer.performAhead(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024),
                UInt.of(16), null, null, null));
        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals(List.of(), answers(), "the session on this channel now is another one");

        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        peer.sendAhead(PRODUCER, "two");
        untilWaitingForReplicas(1);
        peer.connection.onDisconnect();
        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals(List.of(), answers());
        assertEquals(0, peer.connection.writesInFlight());
        assertEquals(2, depth(), "what was sent stands, whoever was told");
    }

    @Test
    @DisplayName("a client that detaches its sender while an answer is waiting still gets both")
    void aDetachWhileWaiting() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);
        peer.performAhead(new Performative.Detach(UInt.of(PRODUCER), Boolean.TRUE, null));
        assertNull(peer.last(Performative.Detach.class).error());
        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals("accepted", FramePeer.name(peer.last(Performative.Disposition.class).state()));
    }

    @Test
    @DisplayName("a link the broker closes is closed after what was sent on it has been answered")
    void aLinkClosedByTheBrokerWaitsForItsAnswers() throws Exception {
        Path rules = Files.writeString(tempDir.resolve("policy"), "app:*:put\n");
        AccessPolicy policy = AccessPolicy.load(rules);
        peer.drop();
        SecurityConfig security = new SecurityConfig(
                credentials -> new Principal("app", Set.of("app")), policy, null, true);
        peer = new FramePeer(manager, security, links, "second", "shop", writeConcern);
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        peer.sendAhead(PRODUCER, "one");
        untilWaitingForReplicas(1);

        Files.writeString(rules, "somebody-else:*:put\n");
        policy.reload();
        peer.sendAhead(PRODUCER, "two");
        assertEquals(List.of(), peer.all(Performative.Detach.class));

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals(List.of("rejected " + AmqpError.UNAUTHORIZED_ACCESS, "accepted"),
                answers().stream().map(said -> FramePeer.name(said.state())).toList());
        assertEquals(String.valueOf(AmqpError.UNAUTHORIZED_ACCESS),
                condition(peer.last(Performative.Detach.class).error()));
    }

    /** Sends for as long as there is credit, as any client does, and says how many that was. */
    private int sendAllThatIsAllowed(int before) {
        int sent = before;
        while (sent < allowed()) {
            assertTrue(sent - before < 5_000, "nothing holds this sender back");
            peer.sendAhead(PRODUCER, "message-" + sent++);
        }
        return sent - before;
    }

    private long allowed() {
        List<Performative.Flow> flows = peer.all(Performative.Flow.class).stream()
                .filter(flow -> flow.handle() != null).toList();
        Performative.Flow credit = flows.get(flows.size() - 1);
        return credit.deliveryCount().longValue() + credit.linkCredit().longValue();
    }

    @Test
    @DisplayName("a sender with a thousand answers outstanding gets no more credit until it has some")
    void creditIsHeldBack() throws Exception {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        int first = sendAllThatIsAllowed(0);
        assertTrue(first >= 1_000 && first < 1_200, "sent " + first);
        untilWaitingForReplicas(first);
        assertEquals(first, allowed(), "being on this broker's disk gives it no more");

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        assertEquals(first, answers().size());
        assertTrue(allowed() > first, "it may go on once they are answered");

        // And whatever the answer is, or a client whose replicas are too slow would stop for good.
        int second = sendAllThatIsAllowed(first);
        assertTrue(second >= 1_000 && second < 1_200, "sent " + second);
        untilWaitingForReplicas(second);
        timeouts.runOut();
        peer.thread.settle(peer.connection);
        assertEquals(first + second, answers().size());
        assertEquals(DeliveryState.MODIFIED_CODE, DeliveryState.outcomeOf(
                peer.last(Performative.Disposition.class).state()).code());
        assertTrue(allowed() > first + second);
        assertEquals(0, replication.registry().waitingWrites());
    }

    @Test
    @DisplayName("credit is given for what has arrived, whether or not the replicas have it")
    void creditGoesOn() {
        peer.sendOn(PRODUCER, "orders", FramePeer.to(ORDERS), false);
        int sent = 120;
        for (int i = 0; i < sent; i++) {
            peer.sendAhead(PRODUCER, "message-" + i);
        }
        untilWaitingForReplicas(sent);
        Performative.Flow credit = peer.last(Performative.Flow.class);
        assertTrue(credit.deliveryCount().longValue() + credit.linkCredit().longValue() > sent,
                "a sender with 120 answers outstanding may go on: " + credit);

        replicaCatchesUp();
        peer.thread.settle(peer.connection);
        // In whatever order the disk had them, which AMQP leaves open, and each of them once.
        assertEquals(LongStream.range(0, sent).boxed().toList(),
                answers().stream().map(said -> said.first().longValue()).sorted().toList());
    }
}
