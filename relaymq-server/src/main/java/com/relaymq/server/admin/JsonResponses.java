package com.relaymq.server.admin;

import com.relaymq.api.json.Json;
import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Response;

import java.util.List;

/**
 * Turns a {@link Response} into JSON, and does nothing else.
 *
 * <p>Separate from {@link AdminApi} so that the router stays a routing table. This is the only place
 * that knows field names, which matters because those names are a published interface: a dashboard
 * or a script written against them should not have to change because a route moved.
 *
 * <h2>Names, and why they are not the wire's names</h2>
 *
 * <p>The wire format is positional and terse because it is read by code. This is read by people and
 * by scripts that people write, so the names are spelled out -- {@code messagesRemoved} rather than
 * a bare number -- and the units are in the name wherever a number has any: {@code uptimeMillis},
 * {@code logBytes}, {@code millisSinceContact}. A number whose unit has to be looked up is a number
 * somebody will eventually read as the wrong one.
 *
 * <p>Every response this broker can answer an administrative command with is handled. A response
 * that reaches the default case is a programming error rather than a client's mistake -- the router
 * sent a command whose answer nobody taught this class to render -- so it says so plainly rather
 * than returning an empty object that would look like a broker with nothing to report.
 */
final class JsonResponses {

    private static final java.util.HexFormat HEX = java.util.HexFormat.of();

    private JsonResponses() {
    }

    static String of(Response response) {
        return switch (response) {
            case Response.Ok ignored -> Json.object("ok", Json.bool(true));
            case Response.Stats r -> Json.object("queues",
                    Json.array(r.queues().stream().map(JsonResponses::queue).toList()));
            case Response.Subscriptions r -> Json.object("subscriptions",
                    Json.array(r.subscriptions().stream().map(JsonResponses::subscription).toList()));
            case Response.Purged r -> Json.object("messagesRemoved", Json.number(r.messagesRemoved()));
            case Response.Requeued r -> Json.object(
                    "moved", Json.number(r.moved()),
                    "waiting", Json.number(r.waiting()),
                    "inFlight", Json.number(r.inFlight()),
                    "noSource", Json.number(r.noSource()),
                    "noQueue", Json.number(r.noQueue()),
                    "notAuthorized", Json.number(r.notAuthorized()),
                    "queueFull", Json.number(r.queueFull()),
                    "faulty", Json.number(r.faulty()),
                    "next", Json.string(r.next()));
            case Response.Pruned r -> Json.object(
                    "horizonSequence", Json.number(r.horizonSequence()),
                    "segmentsRemoved", Json.number(r.segmentsRemoved()),
                    "bytesReclaimed", Json.number(r.bytesReclaimed()),
                    "segmentsRemaining", Json.number(r.segmentsRemaining()),
                    "bytesRemaining", Json.number(r.bytesRemaining()));
            case Response.Promoted r -> Json.object(
                    "epoch", Json.number(r.epoch()),
                    "nextSequence", Json.number(r.nextSequence()));
            case Response.BrokerInfo r -> broker(r);
            case Response.Replication r -> replication(r);
            case Response.PreparedTransactions r -> Json.object("transactions",
                    Json.array(r.branches().stream().map(JsonResponses::branch).toList()));
            case Response.Membership r -> Json.object(
                    "succeeded", Json.bool(r.succeeded()),
                    "detail", Json.string(r.detail()),
                    "members", Json.strings(r.members()),
                    "membersLeaving", Json.strings(r.membersLeaving()),
                    "joint", Json.bool(r.isJoint()));
            default -> throw new IllegalStateException(
                    "no JSON rendering for " + response.getClass().getSimpleName()
                            + "; a route asked for a command whose answer this API cannot render");
        };
    }

    /**
     * A single queue, which is a {@link Response.Stats} of one.
     *
     * <p>{@code GET /queues/{name}} answers the same object a listing element is, rather than a
     * flatter one, so that a client can read either and not care which it asked for.
     */
    static String single(Response.QueueDepth queue) {
        return queue(queue);
    }

    private static String queue(Response.QueueDepth queue) {
        return Json.object(
                "queue", Json.string(queue.queue()),
                "persistent", Json.bool(queue.persistent()),
                "depth", Json.number(queue.depth()),
                "inFlight", Json.number(queue.inFlight()),
                "held", Json.number(queue.held()),
                "inDoubt", Json.number(queue.inDoubt()),
                "totalEnqueued", Json.number(queue.totalEnqueued()),
                "totalAcknowledged", Json.number(queue.totalAcknowledged()));
    }

    /**
     * One branch in doubt.
     *
     * <p>The canonical text, and the three fields it is made of. The text because that is what an
     * operator reads, pastes into the command that resolves it, and matches against their
     * transaction manager's own log; the fields because a client that has a real transaction manager
     * behind it should not have to parse the text to find out which global transaction this is.
     */
    private static String branch(Xid xid) {
        return Json.object(
                "xid", Json.string(xid.canonical()),
                "formatId", Json.number(xid.formatId()),
                "globalTransactionId", Json.string(HEX.formatHex(xid.globalTransactionId())),
                "branchQualifier", Json.string(HEX.formatHex(xid.branchQualifier())));
    }

    private static String subscription(Response.SubscriptionInfo subscription) {
        return Json.object(
                "name", Json.string(subscription.name()),
                "topicFilter", Json.string(subscription.topicFilter()),
                // Absent rather than empty when there is none: a UI that renders an empty string
                // shows a blank cell that reads as "a selector nobody can see".
                "selector", subscription.selector() == null || subscription.selector().isEmpty()
                        ? Json.nothing() : Json.string(subscription.selector()),
                "durable", Json.bool(subscription.durable()),
                "queue", Json.string(subscription.queue()),
                "depth", Json.number(subscription.depth()),
                "inFlight", Json.number(subscription.inFlight()));
    }

    private static String broker(Response.BrokerInfo r) {
        return Json.object(
                "version", Json.string(r.version()),
                "protocolVersion", Json.number(r.protocolVersion()),
                "oldestProtocolVersion", Json.number(r.oldestProtocolVersion()),
                "logFormat", Json.number(r.logFormat()),
                "uptimeMillis", Json.number(r.uptimeMillis()),
                "queues", Json.number(r.queues()),
                "totalDepth", Json.number(r.totalDepth()),
                "totalInFlight", Json.number(r.totalInFlight()),
                "openTransactions", Json.number(r.openTransactions()),
                "parkedRequests", Json.number(r.parkedRequests()),
                "logSegments", Json.number(r.logSegments()),
                "logBytes", Json.number(r.logBytes()),
                "nextLogSequence", Json.number(r.nextLogSequence()),
                "liveMessages", Json.number(r.liveMessages()),
                "unsettledDeliveries", Json.number(r.unsettledDeliveries()),
                "bodyCache", Json.object(
                        "bytes", Json.number(r.bodyCacheBytes()),
                        "maxBytes", Json.number(r.bodyCacheMaxBytes()),
                        "hits", Json.number(r.bodyCacheHits()),
                        "misses", Json.number(r.bodyCacheMisses()),
                        // Computed here rather than left to the caller, because every caller would
                        // compute it and one of them would divide by zero on a broker that has
                        // delivered nothing yet.
                        "hitRate", hitRate(r.bodyCacheHits(), r.bodyCacheMisses())),
                "encrypted", Json.bool(r.encrypted()),
                "authenticationRequired", Json.bool(r.authenticationRequired()));
    }

    private static String hitRate(long hits, long misses) {
        long looks = hits + misses;
        return looks == 0 ? Json.nothing() : Json.number((double) hits / looks);
    }

    private static String replication(Response.Replication r) {
        List<String> replicas = r.replicas().stream().map(replica -> Json.object(
                "replicaId", Json.string(replica.replicaId()),
                "acknowledgedSequence", Json.number(replica.acknowledgedSequence()),
                "millisSinceContact", Json.number(replica.millisSinceContact()),
                "caughtUp", Json.bool(replica.caughtUp()))).toList();
        return Json.object(
                "role", Json.string(r.role()),
                "state", Json.string(r.state()),
                "epoch", Json.number(r.epoch()),
                "lastEpoch", Json.number(r.lastEpoch()),
                "leaderId", Json.string(r.leaderId()),
                "votedFor", Json.string(r.votedFor()),
                "nextSequence", Json.number(r.nextSequence()),
                "acceptingWrites", Json.bool(r.acceptingWrites()),
                "minimumReplicas", Json.number(r.minimumReplicas()),
                "clusterSize", Json.number(r.clusterSize()),
                "quorum", Json.number(r.quorum()),
                "replicas", Json.array(replicas));
    }
}
