package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Holds consumers' {@code Get} requests open until there is something to give them.
 *
 * <p>Without this a consumer asks in a loop, which costs a round trip per attempt and adds half the
 * poll interval to every message's latency. With it an idle consumer costs one parked request and a
 * message is handed over the moment it arrives.
 *
 * <h2>One delivery loop per queue</h2>
 *
 * <p>Every attempt to satisfy a waiter goes through {@link #drain}, which holds that queue's lock,
 * so attempts for one queue never overlap. The alternative — letting each waiter retry for itself —
 * means two threads can take two messages for what should be one delivery, and reconciling that
 * afterwards is far harder than serialising in the first place.
 *
 * <p>Waiters are registered <em>before</em> the first attempt is made, so a message arriving in the
 * instant between registering and asking wakes the waiter rather than being missed.
 *
 * <h2>A queue is here only while somebody waits on it</h2>
 *
 * <p>Every non-durable subscription has a queue with a name of its own, so an entry kept for each name
 * ever waited on is one for each subscriber the broker has ever had. An entry goes when its last waiter
 * does, and what must not happen is that somebody joins a deque in the instant it is taken out of the
 * map: no activity would find them, and they would hang until their wait ran out. Two rules see to it:
 *
 * <ol>
 *   <li>An entry is taken out only by {@link #remove}, which every waiter comes to however its wait
 *       ended, holding the deque's lock, once the deque is empty.
 *   <li>A waiter is added only by {@link #register}, holding the same lock, once the map has been seen
 *       to hold that very deque. If it does not, the deque is one that has gone, and the current one is
 *       looked up again.
 * </ol>
 *
 * <p>So a deque that has gone is empty for ever, and one with a waiter in it is in the map for as long
 * as the waiter is in it. A pass that arrives at a deque that has gone, having looked it up a moment
 * before, finds nobody, and has not missed anybody: whoever is on the queue by now registered after that
 * pass was asked for, so after the message that asked for it could be taken, and registering is followed
 * by a pass of its own. Two passes can be running for one queue at such a moment, and they still never
 * overlap, because the one with the deque that has gone has nobody to deliver to.
 */
final class WaitingGets implements QueueManager.ActivityListener, AutoCloseable {

    private static final Logger LOG = Logger.getLogger(WaitingGets.class.getName());

    /**
     * One consumer parked on one queue.
     *
     * <p>The selector is the consumer's, not the queue's: two consumers parked on the same queue may
     * be waiting for different messages, and a message that answers one of them does not answer the
     * other.
     */
    private record Waiter(Session session, String queue, String selector,
                          CompletableFuture<Response> answer) {

        boolean hasSelector() {
            return !selector.isEmpty();
        }
    }

    /** Takes one message matching a selector for a session, or reports that there was none. */
    @FunctionalInterface
    interface Delivery {
        Response tryTake(Session session, String queue, String selector);
    }

    /** Hands a message back when nobody could be given it. */
    @FunctionalInterface
    interface Return {
        void give(Session session, String queue, long messageId);
    }

    // The deque is also its queue's lock. Entries are made in register and taken out in remove, and
    // nowhere else; the class comment has why.
    private final Map<String, Deque<Waiter>> waitersByQueue = new ConcurrentHashMap<>();

    private final Delivery delivery;
    private final Return returnMessage;
    private final Executor workers;
    private final ScheduledExecutorService timeouts;
    private final long maxWaitMillis;

    WaitingGets(Delivery delivery, Return returnMessage, Executor workers,
                ScheduledExecutorService timeouts, long maxWaitMillis) {
        this.delivery = delivery;
        this.returnMessage = returnMessage;
        this.workers = workers;
        this.timeouts = timeouts;
        this.maxWaitMillis = maxWaitMillis;
    }

    /**
     * Parks a request until a message arrives or the wait runs out.
     *
     * <p>The wait is capped at the server's own limit, so a client cannot hold a request open
     * indefinitely by asking for a very long one.
     */
    CompletableFuture<Response> await(Session session, Command.Get get) {
        long waitMillis = Math.min(get.waitMillis(), maxWaitMillis);
        CompletableFuture<Response> answer = new CompletableFuture<>();
        Waiter waiter = new Waiter(session, get.queue(), get.selector(), answer);

        register(waiter);

        ScheduledFuture<?> timeout = timeouts.schedule(
                () -> answer.complete(new Response.NoMessage()), waitMillis, TimeUnit.MILLISECONDS);
        answer.whenComplete((response, failure) -> {
            timeout.cancel(false);
            // Leave the deque the moment this is settled, however it settled. Relying on the next
            // delivery pass to sweep dead waiters would mean a queue nobody ever posts to collects
            // one for every consumer that ever timed out on it.
            remove(waiter);
        });

        // The queue may already have something, and this waiter is now registered to receive it.
        drainLater(get.queue());
        return answer;
    }

    @Override
    public void onQueueActivity(String queue) {
        // Called with the queue manager's lock held, so this must only hand the news to a worker.
        drainLater(queue);
    }

    /** Has every parked request made again, and so refused, which tells its client to look elsewhere. */
    @Override
    public void onSteppedDown() {
        waitersByQueue.keySet().forEach(this::drainLater);
    }

    private void drainLater(String queue) {
        Deque<Waiter> waiters = waitersByQueue.get(queue);
        if (waiters == null || waiters.isEmpty()) {
            return;
        }
        try {
            workers.execute(() -> drain(queue));
        } catch (RuntimeException e) {
            // The executor is shutting down. Parked requests will time out, which is the right
            // outcome for a broker that is stopping anyway.
            LOG.log(Level.FINE, "could not schedule a delivery pass for " + queue, e);
        }
    }

    /**
     * Gives messages to whoever is waiting, oldest waiter first, until one or the other runs out.
     */
    private void drain(String queue) {
        Deque<Waiter> waiters = waitersByQueue.get(queue);
        if (waiters == null) {
            return;   // everybody has gone since this was asked for
        }
        synchronized (waiters) {
            // Restarted after every successful delivery, because the deque has changed and the
            // oldest waiter is again the one with first claim.
            while (deliverOneRound(queue, waiters)) {
                // keep going while something was handed over
            }
        }
    }

    /**
     * Offers the queue to each parked waiter in turn, oldest first.
     *
     * <p>Walked rather than drained from the front, because a waiter that gets nothing is not
     * necessarily the end of the matter. Without selectors it was: if the oldest consumer could not
     * be given a message, the queue was empty and nobody else could be either. A selector breaks
     * that. The oldest consumer may be waiting for something the queue has not got while the next
     * one along is waiting for something sitting at the head of it, and stopping at the first
     * disappointed waiter would let one consumer with a rare selector starve every consumer behind
     * it -- on a queue that is not even empty.
     *
     * <p>So a waiter with a selector that matched nothing is stepped over and left parked, and only
     * a waiter with <em>no</em> selector finding nothing ends the round: that one does mean the
     * queue is empty, and there is then nothing for anybody.
     *
     * @return true if a message was handed over, so the round should be run again
     */
    private boolean deliverOneRound(String queue, Deque<Waiter> waiters) {
        for (Iterator<Waiter> each = waiters.iterator(); each.hasNext(); ) {
            Waiter waiter = each.next();
            if (waiter.answer().isDone()) {
                // Timed out, or its connection went away. Drop it and look at the next.
                each.remove();
                continue;
            }

            Response response;
            try {
                response = delivery.tryTake(waiter.session(), queue, waiter.selector());
            } catch (RuntimeException e) {
                each.remove();
                waiter.answer().completeExceptionally(e);
                continue;
            }

            if (response instanceof Response.NoMessage) {
                if (waiter.hasSelector()) {
                    continue;   // nothing for this one; somebody behind it may still be served
                }
                return false;   // the queue is empty, so there is nothing for anybody
            }

            each.remove();
            if (!waiter.answer().complete(response)) {
                // It timed out in the instant between the check above and now, so this message
                // was taken for nobody. Hand it back rather than leave it leased to a request
                // that no longer exists.
                giveBack(waiter.session(), queue, response);
            }
            return true;
        }
        return false;
    }

    private void giveBack(Session session, String queue, Response response) {
        if (response instanceof Response.Delivered delivered) {
            try {
                returnMessage.give(session, queue, delivered.messageId());
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "could not return message " + delivered.messageId()
                        + " on " + queue + " after its waiter timed out; its lease will lapse", e);
            }
        }
    }

    /**
     * Releases a departing session's parked requests.
     *
     * <p>Without this a consumer that disconnects leaves a waiter that would be handed the next
     * message to arrive, which would then have to wait out a lease before anyone else could have it.
     */
    void cancelFor(Session session) {
        // Whoever was parked before this began is found, in whichever deque they are: theirs has been in
        // the map since before the walk started, and stays there while they are in it.
        for (Deque<Waiter> waiters : waitersByQueue.values()) {
            List<Waiter> owned = new ArrayList<>();
            synchronized (waiters) {
                waiters.removeIf(waiter -> {
                    if (waiter.session() == session) {
                        owned.add(waiter);
                        return true;
                    }
                    return false;
                });
            }
            owned.forEach(waiter -> waiter.answer().complete(new Response.NoMessage()));
        }
    }

    private void remove(Waiter waiter) {
        Deque<Waiter> waiters = waitersByQueue.get(waiter.queue());
        if (waiters == null) {
            return;
        }
        synchronized (waiters) {
            // Identity, not equality: two consumers on one queue are otherwise indistinguishable.
            waiters.removeIf(parked -> parked == waiter);
            if (waiters.isEmpty()) {
                // This deque and no other: it may have gone already, between being looked up and being
                // locked, and been replaced by one with somebody in it.
                waitersByQueue.remove(waiter.queue(), waiters);
            }
        }
    }

    /** Parks a waiter where every later pass will find it. */
    private void register(Waiter waiter) {
        while (true) {
            Deque<Waiter> waiters = waitersByQueue.computeIfAbsent(waiter.queue(),
                    name -> new ArrayDeque<>());
            synchronized (waiters) {
                // Asked again, now that nobody can take it out: it may have gone between being looked
                // up and being locked. Each time round means that somebody else's waiter has left, so
                // this is not a wait for anything.
                if (waitersByQueue.get(waiter.queue()) == waiters) {
                    waiters.addLast(waiter);
                    return;
                }
            }
        }
    }

    /** How many queues this is keeping anything about. */
    int queueCount() {
        return waitersByQueue.size();
    }

    /** How many requests are parked, across every queue. */
    int parkedCount() {
        int total = 0;
        for (Deque<Waiter> waiters : waitersByQueue.values()) {
            synchronized (waiters) {
                total += waiters.size();
            }
        }
        return total;
    }

    @Override
    public void close() {
        for (Deque<Waiter> waiters : waitersByQueue.values()) {
            List<Waiter> all;
            synchronized (waiters) {
                all = new ArrayList<>(waiters);
                waiters.clear();
            }
            all.forEach(waiter -> waiter.answer().complete(new Response.NoMessage()));
        }
    }
}
