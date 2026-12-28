package com.relaymq.server.admin;

import com.relaymq.api.json.Json;
import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import com.relaymq.server.CommandHandler;
import com.relaymq.server.Session;

import java.util.List;

/**
 * The administration API: every route is a command this broker already answers.
 *
 * <h2>One gate, not two</h2>
 *
 * <p>This does not touch {@link com.relaymq.core.QueueManager}. It builds a {@link Command}, marks a
 * {@link Session} with the principal the request authenticated as, and hands both to the same
 * {@link CommandHandler#handle} the wire protocol uses.
 *
 * <p>That is the whole design, and it is worth saying why, because calling the manager directly
 * would be less code. Every administrative command carries more than its own work: a permission
 * check against the policy, a leadership check so a follower does not purge a queue it does not own,
 * an audit entry, and a refusal written in words a human can act on. A second path to the same
 * operations would have to repeat all four, and the repetition is not hypothetical -- this broker
 * has already had the bug where commands that bypassed the dispatcher were not refused the way the
 * ones that went through it were, and the test that pins it down
 * ({@code SecurityIntegrationTest}) exists because of it. An HTTP route that reached past the
 * handler would be that bug again, with a browser in front of it.
 *
 * <p>So the mapping here is deliberately dull: a path and a method become a command, a response
 * becomes JSON, and an {@link Response.Error} becomes a status code. There is no administrative
 * logic in this class at all, and there should never be any. If a route needs something the wire
 * protocol cannot say, the answer is a new command -- which is also what gives the CLI and every
 * other client the same new thing.
 *
 * <h2>Why a status code and not a 200 with an error in it</h2>
 *
 * <p>Each {@link ErrorCode} maps onto the status that means the same thing. An API that answers 200
 * and puts the failure in the body makes every client write its own error handling and makes every
 * dashboard, proxy and log look as though nothing went wrong -- and a purge that was refused looks
 * exactly like one that happened.
 */
public final class AdminApi {

    /** Everything lives under one prefix, so a proxy can route or refuse the whole API at once. */
    public static final String PREFIX = "/api/v1/";

    private final CommandHandler commands;
    private final AdminConfig.Access access;

    /**
     * @param commands the one dispatcher every client's commands go through
     * @param access   whether this deployment offers the writing half, which the index reports so
     *                 that a console does not show buttons for routes the endpoint will refuse
     */
    public AdminApi(CommandHandler commands, AdminConfig.Access access) {
        this.commands = commands;
        this.access = access;
    }

    /** What a route did: a status and a JSON body, and nothing about HTTP beyond that. */
    public record Result(int status, String json) {
    }

    /** Whether a route changes anything, which is what a read-only deployment withholds. */
    public enum Access { READ, WRITE }

    /**
     * Answers one request.
     *
     * @param method the HTTP method, upper case
     * @param path   the path, including {@link #PREFIX}
     * @param query  the raw query string, or null
     * @param session a session already marked with the authenticated principal
     */
    public Result handle(String method, String path, String query, Session session) {
        if (!path.startsWith(PREFIX)) {
            return error(404, "no such path: " + path);
        }
        String route = path.substring(PREFIX.length());
        List<String> segments = segmentsOf(route);
        if (segments.isEmpty()) {
            return only(method, "GET", () -> new Result(200, index()));
        }
        return switch (segments.get(0)) {
            case "queues" -> queues(method, segments, query, session);
            case "subscriptions" -> subscriptions(method, segments, session);
            case "broker" -> only(method, "GET", () -> dispatch(new Command.BrokerInfo(), session));
            case "replication" -> replication(method, segments, session);
            case "transactions" -> transactions(method, segments, session);
            case "log" -> log(method, segments, session);
            case "security" -> security(method, segments, session);
            default -> error(404, "no such resource: " + segments.get(0));
        };
    }

    private static List<String> segmentsOf(String route) {
        List<String> segments = new java.util.ArrayList<>();
        for (String segment : route.split("/", -1)) {
            if (!segment.isEmpty()) {
                // Decoded per segment, after the split: decoding first would let an encoded '/' in a
                // queue name invent a path segment that was never sent.
                segments.add(java.net.URLDecoder.decode(segment, java.nio.charset.StandardCharsets.UTF_8));
            }
        }
        return segments;
    }

    private Result queues(String method, List<String> segments, String query, Session session) {
        if (segments.size() == 1) {
            return only(method, "GET", () -> dispatch(new Command.QueueStats(null), session));
        }
        String queue = segments.get(1);
        if (segments.size() == 2) {
            return switch (method) {
                case "GET" -> dispatch(new Command.QueueStats(queue), session);
                case "DELETE" -> dispatch(new Command.DeleteQueue(queue), session);
                case "PUT" -> define(queue, query, session);
                default -> error(405, "a queue answers GET, PUT and DELETE");
            };
        }
        if (segments.size() == 3 && "purge".equals(segments.get(2))) {
            return only(method, "POST", () -> dispatch(new Command.PurgeQueue(queue), session));
        }
        return error(404, "no such queue route: " + String.join("/", segments));
    }

    private Result subscriptions(String method, List<String> segments, Session session) {
        if (segments.size() == 1) {
            return only(method, "GET", () -> dispatch(new Command.SubscriptionStats(), session));
        }
        if (segments.size() == 2) {
            return only(method, "DELETE",
                    () -> dispatch(new Command.Unsubscribe(segments.get(1)), session));
        }
        return error(404, "no such subscription route: " + String.join("/", segments));
    }

    /**
     * The branches this broker has prepared and not resolved, and the two ways to resolve one.
     *
     * <p>The branch identifier is a path segment, in the canonical text form the listing reports.
     * It is hex and colons, so it needs no escaping to be a segment -- but it is decoded like every
     * other segment all the same, because a client that percent-encodes the colons is not wrong.
     *
     * <p>Resolving is a {@code POST} to {@code commit} or {@code rollback} rather than a method on
     * the branch itself, because the two are different decisions and a deployment that exposes the
     * read half and withholds the write half should not have to tell them apart by verb alone.
     */
    private Result transactions(String method, List<String> segments, Session session) {
        if (segments.size() == 1) {
            return only(method, "GET",
                    () -> dispatch(new Command.PreparedTransactions(), session));
        }
        if (segments.size() == 3) {
            Xid xid;
            try {
                xid = Xid.parse(segments.get(1));
            } catch (IllegalArgumentException e) {
                // 400 rather than 404: the path does not name a branch at all, which is a different
                // mistake from naming one this broker does not hold.
                return error(400, e.getMessage());
            }
            return switch (segments.get(2)) {
                case "commit" -> only(method, "POST",
                        () -> dispatch(new Command.CommitPrepared(xid), session));
                case "rollback" -> only(method, "POST",
                        () -> dispatch(new Command.RollbackPrepared(xid), session));
                default -> error(404, "a prepared transaction answers commit or rollback");
            };
        }
        return error(404, "no such transaction route: " + String.join("/", segments));
    }

    private Result replication(String method, List<String> segments, Session session) {
        if (segments.size() == 1) {
            return only(method, "GET", () -> dispatch(new Command.ReplicationStatus(), session));
        }
        if (segments.size() == 2 && "promote".equals(segments.get(1))) {
            return only(method, "POST", () -> dispatch(new Command.Promote(false), session));
        }
        return error(404, "no such replication route: " + String.join("/", segments));
    }

    private Result log(String method, List<String> segments, Session session) {
        if (segments.size() == 2 && "prune".equals(segments.get(1))) {
            return only(method, "POST", () -> dispatch(new Command.PruneLog(), session));
        }
        return error(404, "the log answers only " + PREFIX + "log/prune");
    }

    private Result security(String method, List<String> segments, Session session) {
        if (segments.size() == 2 && "reload".equals(segments.get(1))) {
            return only(method, "POST", () -> dispatch(new Command.ReloadSecurity(), session));
        }
        return error(404, "security answers only " + PREFIX + "security/reload");
    }

    private Result define(String queue, String query, Session session) {
        return error(501, "defining a queue over HTTP is not implemented yet");
    }

    private Result only(String method, String allowed, java.util.function.Supplier<Result> route) {
        return allowed.equals(method) ? route.get() : error(405, "this route answers " + allowed);
    }

    private Result dispatch(Command command, Session session) {
        Response response = commands.handle(session, command);
        if (response instanceof Response.Error failed) {
            return new Result(statusOf(failed.errorCode()),
                    Json.object("error", Json.string(failed.errorCode().name()),
                            "message", Json.string(failed.message())));
        }
        return new Result(200, JsonResponses.of(response));
    }

    /**
     * The status that means what an {@link ErrorCode} means.
     *
     * <p>{@code NOT_LEADER} is a 409 rather than a 503: the request reached a broker that is working
     * perfectly and simply is not the one that may answer it, and a client that reads 503 retries
     * the same address while 409 tells it to go and look up who leads.
     */
    private static int statusOf(ErrorCode code) {
        return switch (code) {
            case NOT_AUTHORIZED -> 403;
            case AUTHENTICATION_FAILED -> 401;
            case UNKNOWN_QUEUE -> 404;
            case NOT_LEADER -> 409;
            case INTERNAL_ERROR -> 500;
            default -> 400;
        };
    }

    private static Result error(int status, String message) {
        return new Result(status, Json.object("error", Json.string("REQUEST"),
                "message", Json.string(message)));
    }

    /**
     * What this API offers, so that opening the prefix in a browser is not a dead end.
     *
     * <p>{@code writesAllowed} is here rather than discovered by trying one, because there is no
     * harmless write to try: finding out whether purging is permitted by purging something is not a
     * question anybody gets to ask twice. It describes the deployment, not the caller -- a principal
     * without {@code admin:write} is still refused by the policy on a read-write endpoint -- so it
     * is an upper bound on what may be possible and never a promise that it is.
     */
    private String index() {
        boolean writes = access == AdminConfig.Access.READ_WRITE;
        return Json.object(
                "queues", Json.string(PREFIX + "queues"),
                "subscriptions", Json.string(PREFIX + "subscriptions"),
                "broker", Json.string(PREFIX + "broker"),
                "replication", Json.string(PREFIX + "replication"),
                "transactions", Json.string(PREFIX + "transactions"),
                "console", Json.string("/"),
                "access", Json.string(writes ? "read-write" : "read-only"),
                "writesAllowed", Json.bool(writes));
    }
}
