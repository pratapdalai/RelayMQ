package com.infymq.client;

/**
 * A point-in-time view of one queue.
 *
 * @param queue              queue name
 * @param persistent         whether its messages survive a restart
 * @param depth              messages ready for delivery, which is the number an operator watches
 * @param inFlight           messages handed to consumers but not yet acknowledged
 * @param totalEnqueued      messages accepted since the broker last started
 * @param totalAcknowledged  messages acknowledged since the broker last started
 */
public record QueueStatistics(
        String queue,
        boolean persistent,
        int depth,
        int inFlight,
        long totalEnqueued,
        long totalAcknowledged) {

    /** Messages accepted but not yet acknowledged: the work still outstanding. */
    public long outstanding() {
        return totalEnqueued - totalAcknowledged;
    }
}
