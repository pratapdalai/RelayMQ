package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.core.QueueManager.Leased;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.logging.Logger;

/**
 * Links whose connections have gone but which may be resumed, and the deliveries being kept for them.
 *
 * <h2>Why this is not in the queue manager</h2>
 *
 * <p>The core holds the messages: a held delivery is one the queue is keeping in flight for nobody,
 * and the core knows how long for and what to do when that runs out. What the core does not know is
 * <em>who</em> it is being held for, because container ids, link names and delivery tags are AMQP's
 * vocabulary and no part of a queue. This maps the one to the other.
 *
 * <h2>Why this is not durable</h2>
 *
 * <p>Deliberately, and the reasoning is written down rather than assumed. Making it durable would
 * mean logging a record every time a message is handed to a consumer, which would make consuming as
 * expensive as producing -- and this broker's throughput work was about not paying for a disk flush
 * you do not need. What that cost would buy is resumption across a broker restart, and a consumer
 * already has a cheaper answer to that: {@code Message.id()} is stable across redeliveries, so it
 * can discard what it has already seen.
 *
 * <p>A producer has no such answer, which is why the producing direction <em>is</em> durable; see
 * {@code DeliveryKey}. The asymmetry is the point, not an oversight.
 */
public final class AmqpLinkRegistry {

    private static final Logger LOG = Logger.getLogger(AmqpLinkRegistry.class.getName());

    /**
     * The most links held at once.
     *
     * <p>There has to be a limit, because every held delivery is a message no other consumer can
     * have. Past this the oldest suspension is given up: the alternative is to refuse to suspend a
     * new one, which would punish the link that is behaving in order to protect the one that left.
     */
    public static final int MAX_SUSPENDED_LINKS = 1_000;

    /**
     * A link identified the way AMQP identifies one, by who holds it and what they call it, and by
     * the user and the queue or topic it was let in for.
     *
     * <p>The container id and the link name are whatever a client says they are, so by themselves
     * they prove nothing. Without the source, a link attached to one queue was handed messages
     * that were being kept for a link on another; without the user, somebody else's client could take over the
     * work of this one.
     */
    public record LinkId(String user, String containerId, String linkName, String source) {

        public LinkId {
            Objects.requireNonNull(user, "user");
            Objects.requireNonNull(containerId, "containerId");
            Objects.requireNonNull(linkName, "linkName");
            Objects.requireNonNull(source, "source");
        }

        @Override
        public String toString() {
            return containerId + "/" + linkName + " of " + user + " on " + source;
        }
    }

    /** One delivery being kept: what it was sent as, and the lease its message is held under. */
    public record HeldDelivery(Binary tag, Leased lease) {
    }

    /** Everything one suspended link is holding, and until when. */
    private record Suspension(List<HeldDelivery> deliveries, long expiresAtMillis) {
    }

    /** Insertion-ordered, so the oldest suspension is the one given up when the limit is reached. */
    private final Map<LinkId, Suspension> suspended = new LinkedHashMap<>();

    /**
     * Keeps a link's deliveries for it.
     *
     * @return the deliveries of any suspension this one displaced, which the caller must release;
     *         they belong to a link that will now never find them.
     */
    public synchronized List<HeldDelivery> suspend(LinkId link, List<HeldDelivery> deliveries,
                                            Duration hold, long nowMillis) {
        List<HeldDelivery> displaced = new ArrayList<>();
        Suspension previous = suspended.remove(link);
        if (previous != null) {
            // The same container reattached this link name and suspended it again. Whatever the
            // first suspension was holding is unreachable now, so it goes back on the queue.
            displaced.addAll(previous.deliveries());
        }
        if (deliveries.isEmpty()) {
            return displaced;
        }
        if (suspended.size() >= MAX_SUSPENDED_LINKS) {
            Map.Entry<LinkId, Suspension> oldest = suspended.entrySet().iterator().next();
            suspended.remove(oldest.getKey());
            displaced.addAll(oldest.getValue().deliveries());
            LOG.fine(() -> "gave up the suspension of link " + oldest.getKey()
                    + " to make room; " + MAX_SUSPENDED_LINKS + " links are already suspended");
        }
        suspended.put(link, new Suspension(List.copyOf(deliveries),
                nowMillis + Math.max(0, hold.toMillis())));
        LOG.fine(() -> "suspended link " + link + " holding " + deliveries.size()
                + " delivery/deliveries for " + hold.toSeconds() + "s");
        return displaced;
    }

    /**
     * Takes back what a link was holding, because it has reattached.
     *
     * <p>A suspension whose hold has run out is not returned, and the deliveries in it are not
     * reported either: the core will already have put those messages back on the queue, so claiming
     * to still hold them would be a lie the client would act on.
     */
    public synchronized List<HeldDelivery> resume(LinkId link, long nowMillis) {
        Suspension found = suspended.remove(link);
        if (found == null) {
            return List.of();
        }
        if (found.expiresAtMillis() <= nowMillis) {
            LOG.fine(() -> "link " + link + " reattached after its hold had run out");
            return List.of();
        }
        return found.deliveries();
    }

    /**
     * Forgets a link's suspension without resuming it, as when the link is closed for good.
     *
     * @return what it was holding, which the caller must release
     */
    public synchronized List<HeldDelivery> forget(LinkId link) {
        Suspension removed = suspended.remove(link);
        return removed == null ? List.of() : removed.deliveries();
    }

    /** Suspensions whose hold has run out, removed and returned so their messages can be released. */
    public synchronized List<HeldDelivery> sweep(long nowMillis) {
        List<HeldDelivery> expired = new ArrayList<>();
        suspended.entrySet().removeIf(entry -> {
            if (entry.getValue().expiresAtMillis() > nowMillis) {
                return false;
            }
            expired.addAll(entry.getValue().deliveries());
            return true;
        });
        return Collections.unmodifiableList(expired);
    }

    public synchronized int suspendedLinkCount() {
        return suspended.size();
    }
}
