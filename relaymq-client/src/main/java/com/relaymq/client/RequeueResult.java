package com.relaymq.client;

import com.relaymq.protocol.Response;

/**
 * What {@link RelayMqClient#requeue} moved, and why the rest stayed. What stayed is where it was.
 *
 * @param moved         messages that are on another queue now
 * @param inFlight      messages on the dead letter queue that a consumer or an unresolved transaction has
 * @param noSource      messages that do not say which queue they came from, because a client put them
 *                      where they are
 * @param noQueue       messages from a queue that no longer exists
 * @param notAuthorized messages from a queue this user may not write to
 * @param queueFull     messages for a queue that is holding as many as it may
 * @param faulty        messages that could not be moved, for a reason that is in the broker's log
 */
public record RequeueResult(long moved, int inFlight, int noSource, int noQueue, int notAuthorized,
                            int queueFull, int faulty) {

    /** This and what the next part did. The ones in flight are those that are now. */
    RequeueResult and(Response.Requeued part) {
        return new RequeueResult(moved + part.moved(), part.inFlight(), noSource + part.noSource(),
                noQueue + part.noQueue(), notAuthorized + part.notAuthorized(),
                queueFull + part.queueFull(), faulty + part.faulty());
    }

    /** How many messages were looked at and left. Those in flight are not among them. */
    public int stayed() {
        return noSource + noQueue + notAuthorized + queueFull + faulty;
    }
}
