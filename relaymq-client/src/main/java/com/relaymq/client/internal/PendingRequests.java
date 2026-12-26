package com.relaymq.client.internal;

import com.relaymq.protocol.Response;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The requests sent but not yet answered, keyed by correlation id.
 *
 * <p>This is what makes pipelining work: a caller registers a future before writing, and the
 * channel handler completes it when the matching answer arrives, so several requests may be
 * outstanding on one connection at once.
 *
 * <h2>Nothing may be left waiting</h2>
 *
 * <p>Every registered future must eventually complete. A connection that drops with requests
 * outstanding would otherwise leave callers blocked until their timeouts, and a caller blocked on a
 * broker it has already lost is the worst of both worlds — so {@link #failAll} is called from every
 * path that ends a connection.
 */
public final class PendingRequests {

    private final Map<Integer, CompletableFuture<Response>> inFlight = new ConcurrentHashMap<>();

    /** Registers a request and returns the future its answer will complete. */
    public CompletableFuture<Response> register(int correlationId) {
        CompletableFuture<Response> future = new CompletableFuture<>();
        CompletableFuture<Response> previous = inFlight.putIfAbsent(correlationId, future);
        if (previous != null) {
            // Correlation ids come from a counter, so this means the counter wrapped onto a request
            // still outstanding. Failing is better than quietly handing one request's answer to
            // another caller.
            throw new IllegalStateException(
                    "correlation id " + correlationId + " is already outstanding");
        }
        return future;
    }

    /**
     * Delivers an answer.
     *
     * @return false if nothing was waiting for it, which means either a late answer to a request
     *         that already timed out, or a connection-level error the broker sent without a
     *         correlation id
     */
    public boolean complete(int correlationId, Response response) {
        CompletableFuture<Response> future = inFlight.remove(correlationId);
        if (future == null) {
            return false;
        }
        future.complete(response);
        return true;
    }

    /** Abandons a request whose caller has stopped waiting, so its id is not held forever. */
    public void forget(int correlationId) {
        inFlight.remove(correlationId);
    }

    /** Fails everything outstanding. Called whenever a connection ends, for any reason. */
    public void failAll(Throwable cause) {
        List<CompletableFuture<Response>> abandoned = new ArrayList<>(inFlight.values());
        inFlight.clear();
        for (CompletableFuture<Response> future : abandoned) {
            future.completeExceptionally(cause);
        }
    }

    public int outstanding() {
        return inFlight.size();
    }
}
