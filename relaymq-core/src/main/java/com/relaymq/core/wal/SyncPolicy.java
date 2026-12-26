package com.relaymq.core.wal;

/**
 * How aggressively the log is forced to stable storage.
 *
 * <p>This is the single knob that trades durability for throughput, so it is stated explicitly
 * rather than buried in a config file default. Only {@link #ALWAYS} gives the assured delivery
 * guarantee that a message acknowledged as persistent survives the loss of power.
 */
public enum SyncPolicy {

    /**
     * {@code fsync} before any append is reported as durable. A committed persistent message
     * survives power loss. This is the only policy that may be used for assured delivery.
     */
    ALWAYS,

    /**
     * {@code fsync} on a timer. Bounded data loss on power failure, materially higher throughput.
     * Acceptable where the producer can replay, never where the broker is the system of record.
     */
    INTERVAL,

    /**
     * Never force; rely on the operating system page cache. Survives a process crash but not a
     * machine crash. Intended for tests and for queues explicitly marked non-persistent.
     */
    NEVER
}
