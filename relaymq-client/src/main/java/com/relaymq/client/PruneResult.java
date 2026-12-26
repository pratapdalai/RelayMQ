package com.relaymq.client;

/**
 * What a prune removed, and what the log looks like afterwards.
 *
 * <p>{@code horizonSequence} is the position below which every record was redundant. It is
 * reported so that a prune which removed nothing is diagnosable rather than merely disappointing: a
 * horizon stuck near the start of the log means some very old message has never been acknowledged,
 * and that is the thing to go and look at.
 */
public record PruneResult(
        long horizonSequence,
        int segmentsRemoved,
        long bytesReclaimed,
        int segmentsRemaining,
        long bytesRemaining) {

    public boolean removedNothing() {
        return segmentsRemoved == 0;
    }
}
