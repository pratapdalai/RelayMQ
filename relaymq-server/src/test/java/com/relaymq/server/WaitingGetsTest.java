package com.relaymq.server;

import com.relaymq.api.selector.Selector;
import com.relaymq.core.QueueManager;
import com.relaymq.core.QueueManager.Delivery;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.replication.ReplicationService;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A waiting get that gives up in the instant its message is found, one that is left with a broker that
 * stops leading, and what is kept about a queue once nobody is waiting on it.
 *
 * <p>The rest of what a waiting get does is in {@code LongPollTest}, over a socket. These are what no
 * client can bring about when a test wants it, or see.
 */
@Timeout(60)
class WaitingGetsTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    /** Keeps the end of the wait for the test to bring about. */
    private static final class Timeouts extends ScheduledThreadPoolExecutor {

        private Callable<?> timeout;

        Timeouts() {
            super(1);
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> ending, long delay, TimeUnit unit) {
            timeout = ending;
            return super.schedule(ending, 1, TimeUnit.HOURS);
        }
    }

    /** A clock that does something the next time it is read, which taking a message does. */
    private static final class Interrupting extends Clock {

        private Runnable once;

        @Override
        public Instant instant() {
            Runnable now = once;
            once = null;
            if (now != null) {
                now.run();
            }
            return Instant.ofEpochMilli(1_700_000_000_000L);
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }

    @Test
    @DisplayName("a message taken for a get that has just given up goes back as if it had not been")
    void givenUpAsItsMessageIsFound() throws Exception {
        Interrupting clock = new Interrupting();
        Deque<Runnable> workers = new ArrayDeque<>();
        Timeouts timeouts = new Timeouts();
        try (QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), clock)) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            CommandHandler handler = new CommandHandler(manager, SecurityConfig.insecureDevelopment());
            CommandDispatcher dispatcher = new CommandDispatcher(manager, handler, workers::add,
                    Runnable::run, timeouts, 60_000, ReplicationService.standalone(manager));
            Session session = new Session();
            assertInstanceOf(Response.Connected.class,
                    handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "app")));
            manager.put(ORDERS, new byte[] {1});
            workers.clear();

            CompletableFuture<Response> answer =
                    dispatcher.dispatch(session, new Command.Get(ORDERS, 30_000, ""));
            clock.once = () -> {
                // On a thread of its own, as it would be. That one goes on to wait for this one.
                CompletableFuture.supplyAsync(() -> {
                    try {
                        return timeouts.timeout.call();
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    }
                }, task -> Thread.ofPlatform().daemon().start(task));
                while (!answer.isDone()) {
                    Thread.onSpinWait();
                }
            };
            while (!workers.isEmpty()) {
                workers.poll().run();
            }

            assertEquals(new Response.NoMessage(), answer.join());
            assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(), "at once, not at its lease");
            handler.onDisconnect(session);
            Delivery next = manager.take(ORDERS, Selector.ALL).orElseThrow();
            assertEquals(0, next.message().redeliveryCount(), "nobody has failed to deal with it");
            assertEquals(0, next.message().abandonedCount(), "or walked away from it");
            manager.release(next.leased());
            dispatcher.close();
        } finally {
            timeouts.shutdownNow();
        }
        assertTrue(timeouts.awaitTermination(10, TimeUnit.SECONDS));
    }

    @Test
    @DisplayName("gets that found nothing are asked for again, and refused, when the broker stops leading")
    void refusedByABrokerThatStandsDown() throws Exception {
        Deque<Runnable> workers = new ArrayDeque<>();
        Timeouts timeouts = new Timeouts();
        try (QueueManager manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(),
                Clock.systemUTC())) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.defineQueue(QueueConfig.persistent("INVOICES"));
            CommandHandler handler = new CommandHandler(manager, SecurityConfig.insecureDevelopment());
            CommandDispatcher dispatcher = new CommandDispatcher(manager, handler, workers::add,
                    Runnable::run, timeouts, 60_000, ReplicationService.standalone(manager));
            Session session = new Session();
            handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "app"));

            List<CompletableFuture<Response>> parked = List.of(
                    dispatcher.dispatch(session, new Command.Get(ORDERS, 30_000, "colour = 'red'")),
                    dispatcher.dispatch(session, new Command.Get(ORDERS, 30_000, "")),
                    dispatcher.dispatch(session, new Command.Get(ORDERS, 30_000, "")),
                    dispatcher.dispatch(session, new Command.Get("INVOICES", 30_000, "")));
            while (!workers.isEmpty()) {
                workers.poll().run();
            }
            assertEquals(4, dispatcher.parkedRequests());

            manager.demote("another");
            while (!workers.isEmpty()) {
                workers.poll().run();
            }
            for (CompletableFuture<Response> get : parked) {
                assertTrue(get.isDone());
                assertEquals(ErrorCode.NOT_LEADER,
                        assertInstanceOf(Response.Error.class, get.join()).errorCode());
            }
            assertEquals(0, dispatcher.parkedRequests());
            dispatcher.close();
        } finally {
            timeouts.shutdownNow();
        }
    }

    // ------------------------------------------------- queues nobody is waiting on any more

    /** Waiting gets over queues that hold what a test puts in them, with the passes left to the test. */
    private static final class Queues implements AutoCloseable {

        final Map<String, Deque<Long>> messages = new ConcurrentHashMap<>();
        final BlockingQueue<Runnable> passes = new LinkedBlockingQueue<>();
        final Timeouts timeouts = new Timeouts();
        /** Done once, in the middle of a pass that is about to look for a message. */
        volatile Runnable whileLooking;
        final WaitingGets waiting = new WaitingGets(this::take, (session, queue, id) -> { },
                passes::add, timeouts, 60_000);

        private Response take(Session session, String queue, String selector) {
            Runnable now = whileLooking;
            whileLooking = null;
            if (now != null) {
                now.run();
            }
            Long id = messages.getOrDefault(queue, new ArrayDeque<>()).poll();
            return id == null ? new Response.NoMessage() : new Response.Delivered(id, queue, (byte) 4,
                    0L, 0L, 0, 0, Map.of(), new byte[0]);
        }

        void put(String queue, long id) {
            messages.computeIfAbsent(queue, name -> new ArrayDeque<>()).add(id);
            waiting.onQueueActivity(queue);
        }

        void runPasses() {
            for (Runnable pass = passes.poll(); pass != null; pass = passes.poll()) {
                pass.run();
            }
        }

        @Override
        public void close() {
            waiting.close();
            timeouts.shutdownNow();
        }
    }

    private static Command.Get waitOn(String queue) {
        return new Command.Get(queue, 30_000, "");
    }

    @Test
    @DisplayName("nothing is kept about a queue once nobody waits on it, however the waiting ended")
    void aQueueNobodyWaitsOnIsForgotten() throws Exception {
        try (Queues queues = new Queues()) {
            CompletableFuture<Response> served = queues.waiting.await(new Session(), waitOn("SERVED"));
            queues.runPasses();
            assertEquals(1, queues.waiting.queueCount());
            queues.put("SERVED", 1);
            queues.runPasses();
            assertInstanceOf(Response.Delivered.class, served.join());
            assertEquals(0, queues.waiting.queueCount(), "served");

            CompletableFuture<Response> tired = queues.waiting.await(new Session(), waitOn("TIRED"));
            queues.timeouts.timeout.call();
            assertEquals(new Response.NoMessage(), tired.join());
            assertEquals(0, queues.waiting.queueCount(), "gave up");

            Session gone = new Session();
            CompletableFuture<Response> first = queues.waiting.await(gone, waitOn("SHARED"));
            CompletableFuture<Response> second = queues.waiting.await(new Session(), waitOn("SHARED"));
            queues.waiting.cancelFor(gone);
            assertTrue(first.isDone());
            assertEquals(1, queues.waiting.queueCount(), "somebody else is still there");
            assertEquals(1, queues.waiting.parkedCount());
            queues.put("SHARED", 2);
            queues.runPasses();
            assertInstanceOf(Response.Delivered.class, second.join());
            assertEquals(0, queues.waiting.queueCount(), "disconnected");

            queues.put("NOBODY", 3);
            queues.runPasses();
            assertEquals(0, queues.waiting.queueCount(), "never waited on");
        }
        try (Queues queues = new Queues()) {
            queues.waiting.await(new Session(), waitOn("CLOSED"));
            queues.waiting.close();
            queues.runPasses();
            assertEquals(0, queues.waiting.queueCount(), "closed, with a pass still to come");
        }
    }

    @Test
    @DisplayName("a consumer that joins a queue as its last one leaves is still found by the next message")
    void joiningAsTheLastOneLeaves() throws Exception {
        try (Queues queues = new Queues()) {
            CompletableFuture<Response> leaving = queues.waiting.await(new Session(), waitOn(ORDERS));
            CompletableFuture<CompletableFuture<Response>> joining = new CompletableFuture<>();
            queues.messages.put(ORDERS, new ArrayDeque<>(List.of(1L)));
            Thread joiner = Thread.ofPlatform().daemon().unstarted(() ->
                    joining.complete(queues.waiting.await(new Session(), waitOn(ORDERS))));
            // The pass that serves the last one has the queue's lock. The next has looked the queue up
            // and is waiting for that lock, and by the time it has it the queue has been forgotten.
            queues.whileLooking = () -> {
                joiner.start();
                while (joiner.getState() != Thread.State.BLOCKED) {
                    Thread.onSpinWait();
                }
            };
            queues.passes.take().run();
            assertInstanceOf(Response.Delivered.class, leaving.join());

            CompletableFuture<Response> joined = joining.join();
            assertEquals(1, queues.waiting.parkedCount());
            queues.put(ORDERS, 2);
            queues.runPasses();

            assertTrue(joined.isDone(), "told of the message, rather than left until its wait ran out");
            assertInstanceOf(Response.Delivered.class, joined.join());
            assertEquals(0, queues.waiting.queueCount());
        }
    }
}
