package com.relaymq.server;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import com.relaymq.server.replication.ReplicationService;
import com.relaymq.server.replication.WriteConcern;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Routes a command either to an immediate answer or to a parked one.
 *
 * <p>What is not answered on the spot is a waiting {@code Get}, a waiting replica fetch, and the
 * writes: those are answered when the record is on the disk, and after replicas have it where that is
 * promised. The list of branches in doubt waits for replicas too. Everything else is a lookup, so
 * this exists to keep {@link CommandHandler} free of the asynchrony those cases need. That handler
 * stays a plain command-in, response-out function, which is what makes it testable without a socket or
 * a clock.
 *
 * <p>Every wait is a registration rather than a blocked thread. The broker pins each connection to
 * one of its threads for that connection's lifetime, so a request that waited by blocking would
 * stall every other connection pinned to the same thread -- and the number of writes the broker
 * could have at the disk at once would be the size of its thread pool rather than the number of
 * clients writing.
 */
final class CommandDispatcher implements AutoCloseable {

    private final CommandHandler commands;
    private final WaitingGets waiting;
    private final QueueManager manager;
    private final ReplicationService replication;
    private final Executor workers;
    private final Executor applies;
    private final ScheduledExecutorService timeouts;
    private final long maxWaitMillis;
    private final WriteConcern writeConcern;

    /**
     * @param workers broker threads, which may block on a disk: where a parked request is retried
     * @param applies the apply pool, which must never block: where the in-memory half of a write
     *                runs. Deliberately not {@code workers} -- a purge, a delete or a close waits
     *                for applies by blocking a broker thread, so an apply queued behind one of those
     *                would be waiting for the thread that is waiting for it. See {@link RelayMqServer}.
     */
    CommandDispatcher(QueueManager manager, CommandHandler commands, Executor workers,
                      Executor applies, ScheduledExecutorService timeouts, long maxWaitMillis,
                      ReplicationService replication) {
        this.manager = manager;
        this.commands = commands;
        this.replication = replication;
        this.workers = workers;
        this.applies = applies;
        this.timeouts = timeouts;
        this.maxWaitMillis = maxWaitMillis;
        this.writeConcern = new WriteConcern(manager, replication, timeouts);
        this.waiting = new WaitingGets(
                (session, queue, selector) -> commands.handle(session,
                        new Command.Get(queue, Command.Get.NO_WAIT, selector)),
                this::returnMessage,
                workers, timeouts, maxWaitMillis);
        manager.addActivityListener(waiting);
    }

    /** The wait for replicas, for the listener that does not send its writes through here. */
    WriteConcern writeConcern() {
        return writeConcern;
    }

    /**
     * Answers a command on the thread that asks, however long that takes.
     *
     * <p>For the admin API and for nothing else. Its threads are its own and serve one request each, so
     * one that waits keeps nobody's connection waiting; a broker thread must never be in here.
     */
    Response answer(Session session, Command command) {
        return dispatch(session, command).join();
    }

    /** Answers a command, perhaps later. */
    CompletableFuture<Response> dispatch(Session session, Command command) {
        if (command instanceof Command.Get get && get.wantsToWait() && session.isConnected()) {
            Response refusal = commands.refuseGet(session, get);
            return refusal != null ? CompletableFuture.completedFuture(refusal)
                    : waiting.await(session, get);
        }
        if (command instanceof Command.FetchRecords fetch && fetch.waitMillis() > 0
                && session.isConnected()) {
            return fetchAndWait(session, fetch);
        }
        // The five commands whose cost is a disk force rather than a lookup. Each is written
        // without holding this thread across that force; the wait for replicas, where there is one,
        // is chained on to the answer rather than wrapped around it.
        if (command instanceof Command.Put put) {
            return whenReplicated(put, () -> commands.putAsync(session, put, applies));
        }
        if (command instanceof Command.Publish publish) {
            return whenReplicated(publish,
                    () -> commands.publishAsync(session, publish, applies));
        }
        if (command instanceof Command.Ack ack) {
            return commands.acknowledgeAsync(session, ack, applies);
        }
        if (command instanceof Command.Nack nack) {
            return commands.negativeAcknowledgeAsync(session, nack, applies);
        }
        if (command instanceof Command.CommitTransaction commit) {
            return whenReplicated(commit, () -> commands.commitAsync(session, commit, applies));
        }
        // The three of a two-phase commit are forced on this thread, which is one thread for the length
        // of one force. The replicas are another matter: a thread that waited for those could be the
        // one their fetches arrive on.
        if (command instanceof Command.PrepareTransaction) {
            return whenReplicated(command,
                    () -> CompletableFuture.completedFuture(commands.handle(session, command)));
        }
        Xid resolved = branchResolvedBy(command);
        if (resolved != null) {
            return resolve(session, command, resolved);
        }
        if (command instanceof Command.PreparedTransactions) {
            return listInDoubt(session, command);
        }
        // Not a disk force but a pair of them, each followed by a wait for a majority. It answers
        // when the cluster has actually changed, which is the only answer worth giving an operator,
        // and it holds no broker thread meanwhile -- the change runs on a thread of its own and this
        // is the future it completes.
        if (command instanceof Command.ChangeMembership change) {
            return commands.changeMembership(session, change);
        }
        return CompletableFuture.completedFuture(commands.handle(session, command));
    }

    /**
     * Holds a written answer until enough replicas have it, where that command's acknowledgement
     * promises as much.
     *
     * <p>Chained on to a continuation rather than wrapped around a blocking write. What the wait is
     * and how it can end is {@link WriteConcern}, which the AMQP listener has the same one of; this
     * says which commands it is for and what the client is told.
     */
    private CompletableFuture<Response> whenReplicated(Command command,
                                                       Supplier<CompletableFuture<Response>> write) {
        if (!needsReplicas(command)) {
            return write.get();
        }
        WriteConcern.Promise promise = writeConcern.beforeWriting();
        if (promise.asksForNothing()) {
            return write.get();
        }
        return write.get().thenCompose(response -> saysYes(command, response)
                ? onceKept(promise, command, response)
                : CompletableFuture.completedFuture(response));
    }

    /** That response when the replicas have what it says, and what is said instead if they do not. */
    private static CompletableFuture<Response> onceKept(WriteConcern.Promise promise, Command command,
                                                        Response response) {
        return promise.kept().thenApply(outcome -> switch (outcome) {
            case REPLICATED -> response;
            case TIMED_OUT -> notInTime(command);
            case LEADERSHIP_ENDED -> leadershipEnded(command, promise.epoch());
        });
    }

    /**
     * Commits or rolls back a prepared branch, and ends this session's claim on it with the answer.
     *
     * <p>With the answer and not with the commit. A client whose replicas were too slow is told to ask
     * again until there is no such branch, and by then there is none: that it prepared the one there was
     * is all that lets it ask without rights over the whole broker.
     */
    private CompletableFuture<Response> resolve(Session session, Command command, Xid branch) {
        long claimed = session.preparedHereAs(branch);
        return whenReplicated(command,
                () -> CompletableFuture.completedFuture(commands.handle(session, command)))
                .thenApply(answer -> {
                    if (saysYes(command, answer)) {
                        session.removePreparedBranch(branch, claimed);
                    }
                    return answer;
                });
    }

    /**
     * Lists the branches in doubt, once the replicas have what the list says.
     *
     * <p>A transaction manager acts on it. A branch that is there was prepared, so the other half is
     * committed somewhere else; one that is not there is over, and is forgotten. Neither can be taken
     * back, and after a failover both would be wrong of a change that only this broker had.
     *
     * <p>Without its replicas a leader says so at once, as it does to a write, unless they had
     * everything before they went. A follower names what its own log holds and can vouch for none of it;
     * whoever is deciding something has to ask the leader.
     */
    private CompletableFuture<Response> listInDoubt(Session session, Command command) {
        WriteConcern.Promise promise = writeConcern.beforeWriting();
        boolean led = manager.leadsEpoch(promise.epoch());
        Response list = commands.handle(session, command);
        if (list instanceof Response.Error || promise.asksForNothing()
                || (!led && !manager.role().isLeader())) {
            return CompletableFuture.completedFuture(list);
        }
        String refusal = promise.isKept() ? null : writeConcern.refusal();
        if (refusal != null) {
            return CompletableFuture.completedFuture(new Response.Error(ErrorCode.NOT_REPLICATED,
                    "which branches are in doubt cannot be said until the replicas have the same: "
                            + refusal));
        }
        return onceKept(promise, command, list);
    }

    /**
     * Whether this command's acknowledgement is a promise that replicas hold the write.
     *
     * <p>Puts outside a transaction, commits, and all three commands of a two-phase commit. Not
     * acknowledgements: an acknowledgement that does not reach a replica means the message comes back
     * after a failover, which at-least-once delivery already allows for, and making every ack wait for
     * a network round trip would double the cost of consuming for a guarantee nobody was given. Not
     * queue definitions either: a replica cannot receive a message without having received the
     * definition that precedes it in the log, so definitions catch up on their own.
     *
     * <p>A prepare is the promise that most depends on it. Whoever is told "prepared" goes on to commit
     * the other half somewhere else, and a leader that then died took this half with it. Rolling a
     * prepared branch back is held as well, although rolling back an ordinary transaction is not. That
     * one is rolled back by the next leader whether or not it ever hears of it, and a prepared one that
     * it has not heard the end of is in doubt, with nobody left who knows the answer.
     */
    private static boolean needsReplicas(Command command) {
        return (command instanceof Command.Put put && put.txnId() == Command.NO_TRANSACTION)
                || (command instanceof Command.Publish publish
                        && publish.txnId() == Command.NO_TRANSACTION)
                || command instanceof Command.CommitTransaction
                || command instanceof Command.PrepareTransaction
                || branchResolvedBy(command) != null;
    }

    /** The prepared branch a command commits or rolls back, or null if that is not what it does. */
    private static Xid branchResolvedBy(Command command) {
        return switch (command) {
            case Command.CommitPrepared c -> c.xid();
            case Command.RollbackPrepared c -> c.xid();
            default -> null;
        };
    }

    /**
     * Whether an answer tells the client that something is done.
     *
     * <p>An error does not, with one exception. "There is no such branch in doubt" is how a
     * transaction manager that asks a second time learns that the first time worked, and it has to be
     * as true after a failover as the first answer would have been.
     */
    private static boolean saysYes(Command command, Response response) {
        return !(response instanceof Response.Error error)
                || (branchResolvedBy(command) != null
                        && error.errorCode() == ErrorCode.UNKNOWN_TRANSACTION);
    }

    /**
     * What a client is told of a write that is on this broker's disk and did not reach its replicas in
     * time. Not that it did not happen: a client that may retry is right to, and one that prepared a
     * branch has to know that there is one.
     */
    private static Response notInTime(Command command) {
        Xid resolved = branchResolvedBy(command);
        String why;
        if (command instanceof Command.PrepareTransaction prepare) {
            why = "branch " + prepare.xid().canonical() + " is prepared on this broker's disk but did "
                    + "not reach the replicas it needs in time, so the prepare has not been "
                    + "acknowledged; the branch stays in doubt until it is committed or rolled back "
                    + "by that name";
        } else if (resolved != null) {
            why = "branch " + resolved.canonical() + " is no longer in doubt on this broker's disk, "
                    + "but that did not reach the replicas it needs in time, so it has not been "
                    + "acknowledged and the branch may be in doubt again after a failover; send the "
                    + "same request again, until the answer is that there is no such branch";
        } else if (command instanceof Command.PreparedTransactions) {
            why = "the list of branches in doubt says something that did not reach the replicas it "
                    + "needs in time, and that may not be so after a failover; ask again";
        } else {
            why = "the write is on this broker's disk but did not reach the replicas it needs in "
                    + "time, so it has not been acknowledged; retry it";
        }
        return new Response.Error(ErrorCode.NOT_REPLICATED, why);
    }

    private static Response leadershipEnded(Command command, long epoch) {
        String stopped = "this broker stopped leading epoch " + epoch + " before enough replicas had ";
        Xid resolved = branchResolvedBy(command);
        String why;
        if (command instanceof Command.PrepareTransaction prepare) {
            why = stopped + "the prepare, so it has not been acknowledged; branch "
                    + prepare.xid().canonical() + " is in doubt or has been discarded, and the broker "
                    + "that leads now can list the ones in doubt";
        } else if (resolved != null) {
            why = stopped + "the outcome of branch " + resolved.canonical() + ", so it has not been "
                    + "acknowledged and the branch may still be in doubt; send the same request to "
                    + "the broker that leads now";
        } else if (command instanceof Command.PreparedTransactions) {
            why = stopped + "what its list of branches in doubt says; ask the broker that leads now";
        } else {
            why = stopped + "the write, so it has not been acknowledged and may have been discarded; "
                    + "retry it";
        }
        return new Response.Error(ErrorCode.NOT_REPLICATED, why);
    }

    /**
     * Answers a replica's fetch, holding it open while the leader has nothing new.
     *
     * <p>The read is attempted first and the request parked only if it came back empty, so a replica
     * that is behind is never made to wait. Parking after the read leaves a race — a record can land
     * between the two — and it is resolved in the replica's favour: {@code parkFetch} refuses to park
     * if the log has already moved, and the empty answer sends the replica straight back with a new
     * request.
     */
    private CompletableFuture<Response> fetchAndWait(Session session, Command.FetchRecords fetch) {
        Command.FetchRecords now = fetch.withoutWaiting();
        Response immediate = commands.handle(session, now);
        if (!(immediate instanceof Response.Records records) || !records.records().isEmpty()) {
            return CompletableFuture.completedFuture(immediate);
        }

        CompletableFuture<Response> answer = new CompletableFuture<>();
        // Capped at the broker's own limit, the same one a waiting Get is held to, so no client can
        // pin a request open for as long as it likes.
        long wait = Math.min(fetch.waitMillis(), maxWaitMillis);
        Runnable wake = () -> workers.execute(() -> {
            if (!answer.isDone()) {
                answer.complete(commands.handle(session, now));
            }
        });
        if (!replication.parkFetch(fetch.fromSequence(), wake)) {
            return CompletableFuture.completedFuture(immediate);
        }
        ScheduledFuture<?> timeout = timeouts.schedule(() -> {
            replication.unparkFetch(wake);
            // Completed with the answer already in hand rather than by reading again: the log cannot
            // have grown without waking this fetch, and a read here would run on the timeout
            // scheduler, which must not block on the queue manager's lock.
            answer.complete(immediate);
        }, wait, TimeUnit.MILLISECONDS);
        answer.whenComplete((response, failure) -> {
            timeout.cancel(false);
            replication.unparkFetch(wake);
        });
        return answer;
    }

    /** Whether the user of a session is still the one it was opened for; see {@link UsersReloaded}. */
    boolean isCurrent(Session session) {
        return commands.isCurrent(session);
    }

    /** Releases everything a departing session held, parked requests included. */
    void onDisconnect(Session session) {
        waiting.cancelFor(session);
        commands.onDisconnect(session);
    }

    /** Reached only when a message was taken for a waiter that timed out in the same instant. */
    private void returnMessage(Session session, String queue, long messageId) {
        try {
            commands.takeBackUnsent(session, queue, messageId);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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
