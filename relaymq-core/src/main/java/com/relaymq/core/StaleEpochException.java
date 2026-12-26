package com.relaymq.core;

/**
 * Records arrived from a leader that has been superseded.
 *
 * <p>This is the fence. A leader that was partitioned away, and does not yet know a successor was
 * promoted, will keep trying to ship records; a replica that has seen the higher epoch refuses
 * them. Without that refusal the old leader's writes would be applied on top of the new leader's
 * and the two logs would describe different histories of the same queues.
 */
public class StaleEpochException extends IllegalStateException {

    private final long offeredEpoch;
    private final long currentEpoch;

    public StaleEpochException(long offeredEpoch, long currentEpoch) {
        super("records offered for epoch " + offeredEpoch + " but epoch " + currentEpoch
                + " is in force; the sender is no longer the leader");
        this.offeredEpoch = offeredEpoch;
        this.currentEpoch = currentEpoch;
    }

    public long offeredEpoch() {
        return offeredEpoch;
    }

    public long currentEpoch() {
        return currentEpoch;
    }
}
