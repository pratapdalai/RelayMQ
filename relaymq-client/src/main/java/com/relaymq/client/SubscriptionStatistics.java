package com.relaymq.client;

/**
 * A point-in-time view of one topic subscription.
 *
 * <p>The depth and in-flight figures are the backing queue's, because that is what a subscription is:
 * see {@link #queue()}. They are repeated here rather than left to be looked up, since "how far
 * behind is this subscriber" is the question a subscription listing is asked, and answering it
 * otherwise means knowing the naming convention for the queue behind a subscription — which is the
 * broker's business and not a client's.
 *
 * @param name         the subscription's name, which is what a subscriber reattaches by
 * @param topicFilter  the filter it was created with, wildcards included
 * @param selector     the message selector applied at fan-out, or null when there is none. Null
 *                     rather than an empty string, so that "no selector" and "a selector nobody can
 *                     see" cannot be confused
 * @param durable      whether it accumulates while nobody is attached. A non-durable subscription
 *                     and its backlog go when its subscriber does
 * @param queue        the queue the broker keeps its messages on
 * @param depth        messages waiting for this subscriber
 * @param inFlight     messages handed to it and not yet acknowledged
 */
public record SubscriptionStatistics(
        String name,
        String topicFilter,
        String selector,
        boolean durable,
        String queue,
        int depth,
        int inFlight) {

    /** Whether a selector narrows what reaches this subscription. */
    public boolean hasSelector() {
        return selector != null && !selector.isEmpty();
    }
}
