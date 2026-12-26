package com.relaymq.server;

/**
 * The few numbers that describe the server process rather than its queues.
 *
 * <p>Uptime and parked requests are facts about the listener, not the queue manager, so
 * {@link CommandHandler} cannot work them out. Passing them in as this narrow interface keeps the
 * handler free of any dependency on the network layer, which is the property that lets every
 * command be tested without a socket.
 */
public interface BrokerMetrics {

    /** How long the server has been accepting connections. */
    long uptimeMillis();

    /** How many {@code Get} requests are currently parked, waiting for a message to arrive. */
    int parkedRequests();

    /**
     * Zeroes, for a handler used without a server around it.
     *
     * <p>Honest rather than absent: a test exercising {@code BrokerInfo} should still get a
     * well-formed answer, and a zero uptime is plainly a figure from a handler with no server
     * behind it.
     */
    static BrokerMetrics standalone() {
        return new BrokerMetrics() {
            @Override
            public long uptimeMillis() {
                return 0;
            }

            @Override
            public int parkedRequests() {
                return 0;
            }

            @Override
            public String toString() {
                return "BrokerMetrics.standalone()";
            }
        };
    }
}
