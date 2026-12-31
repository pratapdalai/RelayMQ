package com.relaymq.core.topic;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.topic.TopicAddress;
import com.relaymq.api.topic.TopicFilter;

import java.util.Objects;

/**
 * One subscriber's standing interest in a part of the topic tree.
 *
 * <h2>A subscription is a queue</h2>
 *
 * <p>Every subscription has a queue of its own, named {@link #queueNameOf}, and a publication is
 * delivered by putting a copy of the message on the queue of every subscription that matches it.
 * That is the whole of the storage design, and it is worth saying why.
 *
 * <p>What JMS requires of a durable subscriber is, item by item, what a queue already provides: its
 * own acknowledgement state, its own redelivery counts, its own dead letter destiny, its own
 * visibility timeout, its own depth, its own selector. The alternative design -- one stored copy of
 * the message with a cursor or a reference count per subscription -- has to reinvent every one of
 * those as per-(message, subscription) state that is logged, recovered, replicated and pruned. That
 * is building the queue a second time, and worse. Here, a subscription inherits all of it, already
 * written and already tested, and every protocol that can read a queue can read a subscription.
 *
 * <p>It is also what the products do. IBM MQ delivers a publication into each subscription's
 * destination queue; Artemis binds one queue per subscription to a multicast address; RabbitMQ
 * routes an exchange to several queues. The cost is write amplification, which the README's known
 * limits state plainly.
 *
 * <h2>Durable and not</h2>
 *
 * <p>A <em>durable</em> subscription outlives the consumer that created it and the broker that
 * holds it: its queue is persistent and its existence is in the log, so a subscriber that
 * disconnects on Friday has Monday's messages waiting. A <em>non-durable</em> one is only in memory:
 * its queue holds nothing on disk, and a restart finds neither. That difference is exactly the
 * difference between a persistent and a non-persistent queue, which is why no new mechanism is needed
 * for it. Whether one ends sooner is for whoever made it to say: over AMQP it ends with its link, a
 * JMS consumer removes it on closing, and over the native protocol it stays until it is unsubscribed.
 *
 * <h2>Who owns the name</h2>
 *
 * <p>A subscription name is unique across the broker, and choosing one that is unique is the
 * client's job. JMS identifies a durable subscription by the pair (client identifier, subscription
 * name), so the JMS provider composes the two into the name used here. The broker does not know
 * about client identifiers and does not need to: it needs a key, and a key is what it is given.
 *
 * @param name     unique within the broker; the client's choice
 * @param filter   which topics this subscription wants
 * @param selector the selector text, or empty for all of them
 * @param durable  whether it outlives the broker that holds it
 */
public record Subscription(String name, TopicFilter filter, String selector, boolean durable) {

    /**
     * The prefix every subscription's queue name carries.
     *
     * <p>Reserved: a client may not define a queue beginning with it, because a queue that merely
     * shared a name with a subscription's backing store would let a consumer acknowledge away
     * another subscriber's messages, or a publication land on a queue nobody is subscribed to. The
     * refusal is in the queue manager, not here.
     */
    public static final String QUEUE_PREFIX = "RelayMQ.SUB.";

    /** The property a delivered message carries naming the topic it was published to. */
    public static final String TOPIC_PROPERTY = "RELAYMQ_Topic";

    /** The property naming the subscription a message was delivered through. */
    public static final String SUBSCRIPTION_PROPERTY = "RELAYMQ_Subscription";

    /** The longest a subscription name may be. */
    public static final int MAX_NAME_LENGTH = 256;

    public Subscription {
        Objects.requireNonNull(filter, "filter");
        name = requireValidName(name);
        selector = selector == null ? "" : selector;
    }

    /**
     * Checks a subscription name, returning it.
     *
     * @throws IllegalArgumentException if it is blank, too long, or would collide with the prefix
     *                                 its own queue is built from
     */
    public static String requireValidName(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("a subscription name must not be blank");
        }
        if (name.length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException("a subscription name must be at most "
                    + MAX_NAME_LENGTH + " characters, and this one is " + name.length());
        }
        if (name.startsWith(QUEUE_PREFIX)) {
            // Otherwise the subscription named 'RelayMQ.SUB.x' and the subscription named 'x' would
            // both want the queue 'RelayMQ.SUB.RelayMQ.SUB.x' -- no, they would not, but the name is
            // confusing enough to be worth refusing outright rather than reasoning about.
            throw new IllegalArgumentException("a subscription name must not begin with '"
                    + QUEUE_PREFIX + "', which is the prefix of the queue it is given");
        }
        return name;
    }

    /** The name of the queue backing the subscription called {@code name}. */
    public static String queueNameOf(String name) {
        return QUEUE_PREFIX + name;
    }

    /** Whether {@code queueName} is some subscription's backing queue rather than a real queue. */
    public static boolean isSubscriptionQueue(String queueName) {
        return queueName != null && queueName.startsWith(QUEUE_PREFIX);
    }

    /** The subscription a backing queue belongs to, or null if that is not what it is. */
    public static String subscriptionOfQueue(String queueName) {
        return isSubscriptionQueue(queueName) ? queueName.substring(QUEUE_PREFIX.length()) : null;
    }

    /** This subscription's queue. */
    public String queueName() {
        return queueNameOf(name);
    }

    /** Whether a publication to {@code topic} is for this subscription, selector aside. */
    public boolean covers(TopicAddress topic) {
        return filter.matches(topic);
    }

    public boolean hasSelector() {
        return !selector.isEmpty();
    }

    /**
     * The parsed selector, or {@link Selector#ALL}.
     *
     * <p>Parsed on demand rather than held, because a subscription is a value that goes in a log
     * record and comes back out of one, and the parsed form is a cache. The queue manager keeps the
     * compiled selector beside the subscription so this is not called per publication.
     */
    public Selector parsedSelector() {
        return Selector.parse(selector);
    }
}
