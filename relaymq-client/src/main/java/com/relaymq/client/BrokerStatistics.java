package com.relaymq.client;

import java.time.Duration;

/**
 * What a broker reports about itself.
 *
 * <p>Taken in one answer, so the numbers are consistent with each other: a depth and a log size
 * read a moment apart would not add up, and anyone comparing them would be chasing a discrepancy
 * the broker invented.
 *
 * @param version                what the broker build calls itself
 * @param protocolVersion        the newest version of the wire protocol it speaks; what this
 *                               connection uses is {@link RelayMqClient#protocolVersion()}
 * @param uptime                 how long it has been accepting connections
 * @param queues                 how many queues it holds
 * @param totalDepth             messages waiting, across every queue
 * @param totalInFlight          messages leased to consumers, across every queue
 * @param openTransactions       transactions begun and not yet resolved
 * @param parkedRequests         consumers waiting on an empty queue
 * @param logSegments            segment files the log currently occupies
 * @param logBytes               disk the log currently occupies
 * @param nextLogSequence        the position the next log record will take
 * @param liveMessages           messages whose log records recovery would still have to read
 * @param unsettledDeliveries    deliveries a sender has claimed and not yet given up. Each one
 *                               pins the log record it was recorded in, so a figure that will not
 *                               come down is the explanation for a prune that will not reclaim
 * @param encrypted              whether the connection is over TLS
 * @param authenticationRequired whether the broker requires credentials
 * @param oldestProtocolVersion  the oldest version of the wire protocol it still speaks
 * @param logFormat              the format its log is written in. A replica that cannot read its
 *                               leader's is not served
 */
public record BrokerStatistics(
        String version,
        int protocolVersion,
        Duration uptime,
        int queues,
        long totalDepth,
        long totalInFlight,
        int openTransactions,
        int parkedRequests,
        int logSegments,
        long logBytes,
        long nextLogSequence,
        long liveMessages,
        int unsettledDeliveries,
        long bodyCacheBytes,
        long bodyCacheMaxBytes,
        long bodyCacheHits,
        long bodyCacheMisses,
        boolean encrypted,
        boolean authenticationRequired,
        int oldestProtocolVersion,
        int logFormat) {

    /**
     * How much of the log is records recovery no longer needs, as a fraction.
     *
     * <p>The number an operator actually wants before deciding whether a prune is worth running.
     * Reported as 0 for an empty log rather than left undefined.
     */
    public double redundantFraction() {
        if (nextLogSequence <= 0) {
            return 0;
        }
        return 1.0 - Math.min(1.0, (double) liveMessages / nextLogSequence);
    }

    /**
     * How often a delivery found the message's body already in memory, as a fraction.
     *
     * <p>A persistent body is read back from the log when it is not cached, so this is how often the
     * broker is paying for a disk read it could have avoided. A low rate is expected while a deep
     * backlog is draining -- the cache holds the newest bodies and a queue drains oldest first -- and
     * is worth looking at on a queue that is not deep.
     *
     * <p>Reported as 1 when nothing has been read at all, rather than left undefined: a broker that
     * has never needed a body has not missed one.
     */
    public double bodyCacheHitRate() {
        long reads = bodyCacheHits + bodyCacheMisses;
        if (reads <= 0) {
            return 1.0;
        }
        return (double) bodyCacheHits / reads;
    }
}
