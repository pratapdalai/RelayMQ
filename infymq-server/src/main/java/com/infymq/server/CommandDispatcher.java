package com.infymq.server;

import com.infymq.core.QueueManager;
import com.infymq.protocol.Command;
import com.infymq.protocol.Response;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Routes a command either to an immediate answer or to a parked one.
 *
 * <p>Everything but a waiting {@code Get} is answered on the spot, so this exists almost entirely to
 * keep {@link CommandHandler} free of the asynchrony that one case needs. That handler stays a plain
 * command-in, response-out function, which is what makes it testable without a socket or a clock.
 */
final class CommandDispatcher implements AutoCloseable {

    private final CommandHandler commands;
    private final WaitingGets waiting;
    private final QueueManager manager;

    CommandDispatcher(QueueManager manager, CommandHandler commands, Executor workers,
                      ScheduledExecutorService timeouts, long maxWaitMillis) {
        this.manager = manager;
        this.commands = commands;
        this.waiting = new WaitingGets(
                (session, queue) -> commands.handle(session, Command.Get.immediate(queue)),
                this::returnMessage,
                workers, timeouts, maxWaitMillis);
        manager.addActivityListener(waiting);
    }

    /** Answers a command, perhaps later. */
    CompletableFuture<Response> dispatch(Session session, Command command) {
        if (command instanceof Command.Get get && get.wantsToWait() && session.isConnected()) {
            return waiting.await(session, get);
        }
        return CompletableFuture.completedFuture(commands.handle(session, command));
    }

    /** Releases everything a departing session held, parked requests included. */
    void onDisconnect(Session session) {
        waiting.cancelFor(session);
        commands.onDisconnect(session);
    }

    private void returnMessage(String queue, long messageId) {
        // Reached only when a message was taken for a waiter that timed out in the same instant.
        // Going through the normal path means the broker's own bookkeeping stays consistent.
        commands.handle(sessionlessReturn(), new Command.Nack(queue, messageId));
    }

    /**
     * A session used only to hand a message back.
     *
     * <p>The message is in flight to nobody, and {@code Nack} identifies it by queue and id rather
     * than by who holds it, so this needs no identity beyond being connected.
     *
     * <p>It connects as {@link com.infymq.server.security.Principal#system()}, because the broker is
     * finishing work it started: a consumer's timeout raced an arriving message, and the message has
     * to go back whatever that consumer was permitted. Making this subject to the consumer's own
     * permissions would mean a narrowly permitted client could drop a message by timing out.
     */
    private static Session sessionlessReturn() {
        Session session = new Session();
        session.markConnected("infymq-internal-return",
                com.infymq.server.security.Principal.system());
        return session;
    }

    int parkedRequests() {
        return waiting.parkedCount();
    }

    @Override
    public void close() {
        manager.removeActivityListener(waiting);
        waiting.close();
    }
}
