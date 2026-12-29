package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import com.relaymq.server.replication.ReplicationService;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Routes a command either to an immediate answer or to a parked one.
 *
 * <p>Five commands are not answered on the spot: a waiting {@code Get}, a waiting replica fetch,
 * and the three writes -- a {@code Put}, an {@code Ack} and a {@code CommitTransaction} -- each
 * answered when its record is on the disk, and after replicas have it where that is promised.
 * Everything else is a lookup, so this exists to keep {@link CommandHandler} free of the asynchrony
 * those cases need. That handler stays a plain command-in, response-out function, which is
 * what makes it testable without a socket or a clock.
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
        this.waiting = new WaitingGets(
                (session, queue, selector) -> commands.handle(session,
                        new Command.Get(queue, Command.Get.NO_WAIT, selector)),
                this::returnMessage,
                workers, timeouts, maxWaitMillis);
        manager.addActivityListener(waiting);
    }

    /** Answers a command, perhaps later. */
    CompletableFuture<Response> dispatch(Session session, Command command) {
        if (command instanceof Command.Get get && get.wantsToWait() && session.isConnected()) {
            return waiting.await(session, get);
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
     * <p>Chained on to a continuation rather than wrapped around a blocking write, which is why the
     * sequence is read when the answer arrives: by then the record is on this broker's disk, so the
     * log's next sequence is at or past it and waiting through it waits for at least this write.
     *
     * <p>The epoch is read before the write is made. Whatever number its record has means that record
     * only while this broker goes on leading the epoch it was written in.
     */
    private CompletableFuture<Response> whenReplicated(Command command,
                                                       Supplier<CompletableFuture<Response>> write) {
        if (!replication.writeConcernApplies() || !needsReplicas(command)) {
            return write.get();
        }
        long epoch = manager.epoch();
        return write.get().thenCompose(response -> awaitReplicas(response, epoch));
    }

    /**
     * Whether this command's acknowledgement is a promise that replicas hold the write.
     *
     * <p>Puts outside a transaction, and commits. Not acknowledgements: an acknowledgement that does
     * not reach a replica means the message comes back after a failover, which at-least-once delivery
     * already allows for, and making every ack wait for a network round trip would double the cost of
     * consuming for a guarantee nobody was given. Not queue definitions either: a replica cannot
     * receive a message without having received the definition that precedes it in the log, so
     * definitions catch up on their own.
     */
    private static boolean needsReplicas(Command command) {
        return (command instanceof Command.Put put && put.txnId() == Command.NO_TRANSACTION)
                || (command instanceof Command.Publish publish
                        && publish.txnId() == Command.NO_TRANSACTION)
                || command instanceof Command.CommitTransaction;
    }

    /**
     * Holds an answer the broker has already written until enough replicas hold it too.
     *
     * <p>Registered before the check, not after, so a replica's position advancing between the two
     * is caught rather than missed. The write itself is already on this broker's disk by then; a
     * timeout here means the client was not told it happened, not that it did not happen, and the
     * client is right to retry.
     *
     * <p>Whether this broker still leads is asked last. If it does, then the log has not been cut
     * back since the write, no other leader's records are in it, and the positions that were just
     * counted were reported to this leadership. If it stops leading later, the registry says so.
     */
    private CompletableFuture<Response> awaitReplicas(Response response, long epoch) {
        if (response instanceof Response.Error) {
            return CompletableFuture.completedFuture(response);
        }

        long sequence = manager.nextSequence();
        CompletableFuture<Response> answer = new CompletableFuture<>();
        Runnable replicated = () -> answer.complete(response);
        replication.awaitReplication(sequence, replicated,
                () -> answer.complete(leadershipEnded(epoch)));
        boolean alreadyThere = replication.isReplicated(sequence);
        if (!manager.leadsEpoch(epoch)) {
            replication.cancelReplicationWait(replicated);
            return CompletableFuture.completedFuture(leadershipEnded(epoch));
        }
        if (alreadyThere) {
            replication.cancelReplicationWait(replicated);
            return CompletableFuture.completedFuture(response);
        }
        ScheduledFuture<?> timeout = timeouts.schedule(
                () -> answer.complete(new Response.Error(
                        ErrorCode.NOT_REPLICATED,
                        "the write is on this broker's disk but did not reach the replicas it needs "
                                + "in time, so it has not been acknowledged; retry it")),
                replication.writeConcernTimeoutMillis(), TimeUnit.MILLISECONDS);
        answer.whenComplete((ignored, failure) -> {
            timeout.cancel(false);
            replication.cancelReplicationWait(replicated);
        });
        return answer;
    }

    private static Response leadershipEnded(long epoch) {
        return new Response.Error(ErrorCode.NOT_REPLICATED,
                "this broker stopped leading epoch " + epoch + " before enough replicas had the "
                        + "write, so it has not been acknowledged and may have been discarded; "
                        + "retry it");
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
     * <p>It connects as {@link com.relaymq.server.security.Principal#system()}, because the broker is
     * finishing work it started: a consumer's timeout raced an arriving message, and the message has
     * to go back whatever that consumer was permitted. Making this subject to the consumer's own
     * permissions would mean a narrowly permitted client could drop a message by timing out.
     */
    private static Session sessionlessReturn() {
        Session session = new Session();
        session.markConnected("relaymq-internal-return",
                com.relaymq.server.security.Principal.system());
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
