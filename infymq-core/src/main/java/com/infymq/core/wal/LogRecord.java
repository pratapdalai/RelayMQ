package com.infymq.core.wal;

import java.util.Map;

/**
 * A single logical entry in the write-ahead log.
 *
 * <p>Every state change to a persistent queue is expressed as one of these records and is durable
 * on disk <em>before</em> the change becomes visible in memory. Recovery is therefore a pure replay:
 * the in-memory queue state is always a deterministic function of the log.
 *
 * <p>Records carrying a {@code txnId} of {@link #AUTOCOMMIT} take effect the moment they are read
 * during replay. Any other {@code txnId} buffers the record until a matching
 * {@link TxnCommit} is seen; a {@link TxnRollback} — or the end of the log — discards it.
 */
public sealed interface LogRecord {

    /** Transaction id reserved for records that are not part of an explicit transaction. */
    long AUTOCOMMIT = 0L;

    /** The transaction this record belongs to, or {@link #AUTOCOMMIT}. */
    long txnId();

    /**
     * A message was enqueued. The body is owned by the record and must not be mutated by callers.
     */
    record Put(
            long txnId,
            long messageId,
            String queue,
            byte priority,
            long enqueueTime,
            long expiryTime,
            int redeliveryCount,
            Map<String, String> properties,
            byte[] body) implements LogRecord {
    }

    /**
     * A message was consumed and acknowledged, and may be dropped from the queue.
     */
    record Ack(long txnId, String queue, long messageId) implements LogRecord {
    }

    /**
     * A delivery attempt failed or its lease expired, so the message returned to the ready set with
     * an incremented count. Persisted so that a broker restart cannot reset a poison message's
     * backout count and send it round the redelivery loop forever.
     */
    record Redeliver(String queue, long messageId, int redeliveryCount) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** All records sharing this transaction id are now durable and must be applied. */
    record TxnCommit(long txnId) implements LogRecord {
    }

    /** All records sharing this transaction id must be discarded. */
    record TxnRollback(long txnId) implements LogRecord {
    }

    /**
     * Every message on a queue was discarded by an administrator.
     *
     * <p>One record, whatever the depth. The alternative — an acknowledgement per message — would
     * make purging a deep queue cost as much as filling it did, and would be the slowest operation
     * in the broker precisely when someone is reaching for it to recover from a flood.
     *
     * <p>Replay is ordered, so this needs no watermark: whatever was put before it is cleared, and
     * whatever was put after it is not.
     */
    record QueuePurge(String queue) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** A queue and everything on it was removed. */
    record QueueDelete(String queue) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }

    /** A queue was created, along with the configuration it was created with. */
    record QueueDefine(
            String queue,
            int maxRedelivery,
            String deadLetterQueue,
            long visibilityTimeoutMillis) implements LogRecord {
        @Override
        public long txnId() {
            return AUTOCOMMIT;
        }
    }
}
