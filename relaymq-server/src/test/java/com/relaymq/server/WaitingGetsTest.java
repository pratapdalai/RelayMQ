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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A waiting get that gives up in the instant its message is found, and one that is left with a broker
 * that stops leading.
 *
 * <p>The rest of what a waiting get does is in {@code LongPollTest}, over a socket. These are what no
 * client can bring about when a test wants it: that a message has been taken off the queue and there is
 * no longer anybody to give it to, and that the queue has been looked at and nobody will look again.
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
}
