package com.relaymq.client;

/**
 * A point-in-time view of one queue.
 *
 * @param queue              queue name
 * @param persistent         whether its messages survive a restart
 * @param depth              messages ready for delivery, which is the number an operator watches
 * @param inFlight           messages handed to consumers but not yet acknowledged
 * @param held               of those, the ones being kept for consumers whose connections have
 *                           gone, in case their links are resumed. A figure that stays up while
 *                           nothing is being consumed is a queue waiting on clients that are not
 *                           coming back, which is a different problem from a leaked lease and
 *                           wants a different answer
 * @param totalEnqueued      messages accepted since the broker last started
 * @param totalAcknowledged  messages acknowledged since the broker last started
 */
public record QueueStatistics(
        String queue,
        boolean persistent,
        int depth,
        int inFlight,
        int held,
        long totalEnqueued,
        long totalAcknowledged) {

    /** Messages accepted but not yet acknowledged: the work still outstanding. */
    public long outstanding() {
        return totalEnqueued - totalAcknowledged;
    }
}
