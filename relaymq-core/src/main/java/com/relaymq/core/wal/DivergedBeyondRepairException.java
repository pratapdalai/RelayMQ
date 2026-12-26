package com.relaymq.core.wal;

import java.io.IOException;

/**
 * A replica's log cannot be made into a prefix of its leader's by truncation.
 *
 * <p>Repairing a diverged replica means discarding the records only it has. That works while the
 * records the leader and the replica agree on are still present. Once pruning has removed them,
 * there is nothing left to truncate back to, and the replica has to be rebuilt from an empty data
 * directory instead.
 *
 * <p>A distinct exception rather than a generic failure because the remedy is distinct, and because
 * it is the one replication fault an operator cannot fix by waiting.
 */
public class DivergedBeyondRepairException extends IOException {

    public DivergedBeyondRepairException(String message) {
        super(message);
    }
}
