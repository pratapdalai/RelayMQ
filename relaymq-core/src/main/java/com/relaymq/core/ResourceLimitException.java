package com.relaymq.core;

/**
 * Thrown when a write is refused because taking it would cross a limit an operator set.
 *
 * <p>A refusal, not a failure. Nothing was written and nothing is wrong with the broker: it has
 * been told how much it may hold and it is holding that much. The message says which limit, how far
 * along it is, and what would make room, because a producer that is told only "no" retries in a
 * loop and a producer that is told "the queue is full, a consumer has to take some" can wait.
 *
 * <p>It extends {@link IllegalStateException} for the reason {@link NotLeaderException} does: that is
 * what the queue manager already throws for "not now", so every caller that handles a refusal
 * handles this one, and the callers that want to say <em>which</em> refusal test for it first.
 */
public final class ResourceLimitException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    /** Which limit was reached. */
    public enum Limit {
        /** One queue holds as many messages as a queue may. Other queues are unaffected. */
        QUEUE_DEPTH,
        /** The volume holding the log is too close to full for the broker to take more onto it. */
        FREE_SPACE
    }

    private final Limit limit;

    public ResourceLimitException(Limit limit, String message) {
        super(message);
        this.limit = java.util.Objects.requireNonNull(limit, "limit");
    }

    public Limit limit() {
        return limit;
    }
}
