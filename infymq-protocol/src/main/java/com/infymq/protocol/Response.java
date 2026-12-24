package com.infymq.protocol;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An answer from the server.
 *
 * <p>Exactly one response is sent per command, carrying that command's correlation id. Response
 * codes have their high bit set, so a frame seen on its own is obviously an answer rather than a
 * request.
 *
 * <p>There is deliberately no "accepted, will confirm later" response. A client that has been told
 * its persistent put succeeded has been told the message is on disk, and nothing weaker is
 * reported as success.
 */
public sealed interface Response {

    byte CODE_CONNECTED = (byte) 0x81;
    byte CODE_OK = (byte) 0x82;
    byte CODE_PUT_ACCEPTED = (byte) 0x83;
    byte CODE_DELIVERED = (byte) 0x84;
    byte CODE_NO_MESSAGE = (byte) 0x85;
    byte CODE_TRANSACTION_BEGUN = (byte) 0x86;
    byte CODE_STATS = (byte) 0x87;
    byte CODE_PONG = (byte) 0x88;
    byte CODE_PURGED = (byte) 0x89;
    byte CODE_BROKER_INFO = (byte) 0x8A;
    byte CODE_PRUNED = (byte) 0x8B;
    byte CODE_ERROR = (byte) 0x8F;

    byte code();

    /** The session is open and the version agreed. */
    record Connected(int protocolVersion, String sessionId) implements Response {
        @Override
        public byte code() {
            return CODE_CONNECTED;
        }
    }

    /** The command succeeded and has nothing to return. */
    record Ok() implements Response {
        @Override
        public byte code() {
            return CODE_OK;
        }
    }

    /** The message was accepted, and is durable unless it was transactional. */
    record PutAccepted(long messageId) implements Response {
        @Override
        public byte code() {
            return CODE_PUT_ACCEPTED;
        }
    }

    /** A message, now leased to this client until it is acknowledged or the lease lapses. */
    record Delivered(
            long messageId,
            String queue,
            byte priority,
            long enqueueTime,
            long expiryTime,
            int redeliveryCount,
            Map<String, String> properties,
            byte[] body) implements Response {

        public Delivered {
            properties = Map.copyOf(properties);
            body = body.clone();
        }

        @Override
        public byte[] body() {
            return body.clone();
        }

        @Override
        public byte code() {
            return CODE_DELIVERED;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Delivered d
                    && messageId == d.messageId
                    && priority == d.priority
                    && enqueueTime == d.enqueueTime
                    && expiryTime == d.expiryTime
                    && redeliveryCount == d.redeliveryCount
                    && queue.equals(d.queue)
                    && properties.equals(d.properties)
                    && Arrays.equals(body, d.body);
        }

        @Override
        public int hashCode() {
            return Objects.hash(messageId, queue, priority, enqueueTime, expiryTime,
                    redeliveryCount, properties, Arrays.hashCode(body));
        }
    }

    /**
     * The queue had nothing ready.
     *
     * <p>Distinct from {@link Ok} so a client can tell "nothing to do" from "your request was
     * accepted", and distinct from an error because an empty queue is not a failure.
     */
    record NoMessage() implements Response {
        @Override
        public byte code() {
            return CODE_NO_MESSAGE;
        }
    }

    record TransactionBegun(long txnId) implements Response {
        @Override
        public byte code() {
            return CODE_TRANSACTION_BEGUN;
        }
    }

    /** One queue's counters. */
    record QueueDepth(
            String queue,
            boolean persistent,
            int depth,
            int inFlight,
            long totalEnqueued,
            long totalAcknowledged) {
    }

    record Stats(List<QueueDepth> queues) implements Response {

        public Stats {
            queues = List.copyOf(queues);
        }

        @Override
        public byte code() {
            return CODE_STATS;
        }
    }

    record Pong() implements Response {
        @Override
        public byte code() {
            return CODE_PONG;
        }
    }

    /**
     * A purge or a delete finished, and this is how much went.
     *
     * <p>The count is reported rather than left to be inferred, because it is the only evidence the
     * operator has of what a destructive command actually did: a purge that reports nothing removed
     * is a useful answer, and silence is not.
     */
    record Purged(long messagesRemoved) implements Response {
        @Override
        public byte code() {
            return CODE_PURGED;
        }
    }

    /**
     * What the broker is and what it is holding.
     *
     * <p>One response rather than several so that the numbers are consistent with each other: a
     * depth and a log size read a moment apart would not add up, and an operator comparing them
     * would be chasing a discrepancy the broker invented.
     */
    record BrokerInfo(
            String version,
            int protocolVersion,
            long uptimeMillis,
            int queues,
            long totalDepth,
            long totalInFlight,
            int openTransactions,
            int parkedRequests,
            int logSegments,
            long logBytes,
            long nextLogSequence,
            long liveMessages,
            boolean encrypted,
            boolean authenticationRequired) implements Response {
        @Override
        public byte code() {
            return CODE_BROKER_INFO;
        }
    }

    /** What a prune removed, and what the log looks like now. */
    record Pruned(
            long horizonSequence,
            int segmentsRemoved,
            long bytesReclaimed,
            int segmentsRemaining,
            long bytesRemaining) implements Response {
        @Override
        public byte code() {
            return CODE_PRUNED;
        }
    }

    /** The command failed. The code is the contract; the text is for logs. */
    record Error(ErrorCode errorCode, String message) implements Response {
        @Override
        public byte code() {
            return CODE_ERROR;
        }
    }
}
