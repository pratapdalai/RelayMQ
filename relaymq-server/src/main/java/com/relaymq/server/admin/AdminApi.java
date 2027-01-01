package com.relaymq.server.admin;

import com.relaymq.api.json.Json;
import com.relaymq.api.txn.Xid;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.Session;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

/**
 * The administration API: every route is a command this broker already answers.
 *
 * <h2>One gate, not two</h2>
 *
 * <p>This does not touch {@link com.relaymq.core.QueueManager}. It builds a {@link Command}, marks a
 * {@link Session} with the principal the request authenticated as, and hands both to the same
 * dispatcher the wire protocol uses. The dispatcher and not the handler behind it, which it was up to
 * 0.3.4: what waits for replicas is the dispatcher, so a branch committed here was said to be
 * committed when only one disk knew.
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

    private final BiFunction<Session, Command, Response> commands;
    private final AdminConfig.Access access;

    /**
     * @param commands the one dispatcher every client's commands go through. It may take as long as a
     *                 write waits for its replicas, on the thread that is answering the request
     * @param access   whether this deployment offers the writing half, which the index reports so
     *                 that a console does not show buttons for routes the endpoint will refuse
     */
    public AdminApi(BiFunction<Session, Command, Response> commands, AdminConfig.Access access) {
        this.commands = commands;
        this.access = access;
    }

    /** What a route did: a status and a JSON body, and nothing about HTTP beyond that. */
    public record Result(int status, String json) {
    }

    /** Whether a route changes anything, which is what a read-only deployment withholds. */
    public enum Access { READ, WRITE }

    /** What a queue can be created with, as the query string of its {@code PUT} spells it. */
    private static final Set<String> QUEUE_SETTINGS = Set.of("persistent", "maxRedelivery",
            "maxAbandoned", "deadLetterQueue", "noDeadLetterQueue", "visibilityTimeoutSeconds");
    private static final Set<String> REQUEUE_ARGUMENTS = Set.of("to", "max", "after");

    /** A request that cannot be read, with what is wrong with it in words for whoever sent it. */
    private static final class BadRequestException extends Exception {
        BadRequestException(String message) {
            super(message, null, false, false);
        }
    }

    /**
     * Answers one request.
     *
     * @param method the HTTP method, upper case
     * @param path   the path as it was sent, still percent-encoded, including {@link #PREFIX}
     * @param query  the raw query string, or null
     * @param session a session already marked with the authenticated principal
     */
    public Result handle(String method, String path, String query, Session session) {
        if (!path.startsWith(PREFIX)) {
            return error(404, "no such path: " + path);
        }
        List<String> segments;
        try {
            segments = segmentsOf(path.substring(PREFIX.length()));
        } catch (BadRequestException e) {
            return error(400, e.getMessage());
        }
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

    private static List<String> segmentsOf(String route) throws BadRequestException {
        List<String> segments = new ArrayList<>();
        for (String segment : route.split("/", -1)) {
            if (!segment.isEmpty()) {
                // Decoded per segment, after the split: decoding first would let an encoded '/' in a
                // queue name invent a path segment that was never sent.
                segments.add(decode(segment, "the path"));
            }
        }
        return segments;
    }

    /**
     * Undoes percent-encoding, once.
     *
     * <p>Not {@link java.net.URLDecoder}, which is for what an HTML form sends and reads a plus sign as
     * a space. A route that deletes things has to be about the queue that was named and not one with a
     * name like it, so nothing here is guessed at either: bytes that are not UTF-8, which a lenient
     * decoder makes the same replacement character of, are refused, and so is a character that should
     * have been encoded and was not.
     *
     * @param what what the text is, for the refusal to say
     */
    private static String decode(String text, String what) throws BadRequestException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '%') {
                if (i + 2 >= text.length() || !HexFormat.isHexDigit(text.charAt(i + 1))
                        || !HexFormat.isHexDigit(text.charAt(i + 2))) {
                    throw notEncoded(what);
                }
                bytes.write(HexFormat.fromHexDigits(text, i + 1, i + 3));
                i += 2;
            } else if (c > ' ' && c < 0x7F) {
                bytes.write(c);
            } else {
                throw notEncoded(what);
            }
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .decode(ByteBuffer.wrap(bytes.toByteArray())).toString();
        } catch (CharacterCodingException e) {
            throw notEncoded(what);
        }
    }

    private static BadRequestException notEncoded(String what) {
        return new BadRequestException(what + " is not percent-encoded UTF-8");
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
        if (segments.size() == 3 && "requeue".equals(segments.get(2))) {
            return only(method, "POST", () -> requeue(queue, query, session));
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
     *
     * <p>All three can be a 503, the listing as well: it is acted on, so a leader answers when its
     * replicas have the same.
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

    /**
     * Moves dead letters: {@code to} says where, if not where each came from, and {@code max} how many.
     *
     * <p>Answers with what one command did, which is a part of a long queue. While there is more,
     * {@code next} is what to give as {@code after} the next time, and it is empty at the end.
     */
    private Result requeue(String queue, String query, Session session) {
        try {
            Map<String, String> given = argumentsOf(query, REQUEUE_ARGUMENTS, "argument", "a requeue has");
            String to = given.getOrDefault("to", "");
            if (given.containsKey("to") && to.isBlank()) {
                // What a script sends whose variable is not set, and it means some other queue than the
                // ones these messages failed on.
                throw new BadRequestException("to has no queue in it; leave it out to send each message"
                        + " back where it came from");
            }
            return dispatch(new Command.Requeue(queue, to, number(given, "max", 1, Integer.MAX_VALUE),
                    given.getOrDefault("after", "")), session);
        } catch (BadRequestException e) {
            return error(400, e.getMessage());
        }
    }

    /**
     * Creates a queue, with whatever settings the query string gives and the CLI's defaults for the
     * rest.
     *
     * <p>In the query string because every other argument this API takes is in the address, and no route
     * reads a body. What cannot be understood is refused by name rather than passed over: a queue keeps
     * the settings it was created with, so one created without a setting somebody misspelled has to be
     * deleted to be put right.
     */
    private Result define(String queue, String query, Session session) {
        Command.DefineQueue command;
        try {
            Map<String, String> given = argumentsOf(query, QUEUE_SETTINGS, "setting", "a queue has");
            boolean persistent = flag(given, "persistent", true);
            command = new Command.DefineQueue(queue, persistent,
                    number(given, "maxRedelivery", 0, 5),
                    number(given, "maxAbandoned", 0, Protocol.DEFAULT_MAX_ABANDONED),
                    deadLetterQueue(given, persistent ? queue + ".DLQ" : ""),
                    TimeUnit.SECONDS.toMillis(number(given, "visibilityTimeoutSeconds", 1, 30)));
        } catch (BadRequestException e) {
            return error(400, e.getMessage());
        }
        Result result = dispatch(command, session);
        return result.status() == 200 ? new Result(201, result.json()) : result;
    }

    /**
     * What a query string has in it, decoded once and by name. One that is not known, given twice or not
     * understood is refused and not passed over: a misspelled setting would be left at its default.
     */
    private static Map<String, String> argumentsOf(String query, Set<String> known, String what,
                                                   String whoseTheyAre) throws BadRequestException {
        Map<String, String> settings = new HashMap<>();
        for (String setting : query == null ? new String[0] : query.split("&")) {
            if (setting.isEmpty()) {
                continue;
            }
            int equals = setting.indexOf('=');
            String name = decode(equals < 0 ? setting : setting.substring(0, equals),
                    "the name of " + (what.equals("argument") ? "an " : "a ") + what);
            String value = equals < 0 ? "" : setting.substring(equals + 1);
            if (!known.contains(name)) {
                throw new BadRequestException("there is no " + what + " called '" + name + "'; "
                        + whoseTheyAre + " " + String.join(", ", known.stream().sorted().toList()));
            }
            if (value.indexOf('+') >= 0) {
                // Half of what writes a query string means a space by it and the rest means a plus
                // sign, and nothing in the request says which. In a path there is no such custom.
                throw new BadRequestException(name + " has a '+' in it, which can be read two ways; "
                        + "write %2B for a plus sign and %20 for a space");
            }
            if (settings.put(name, decode(value, name)) != null) {
                throw new BadRequestException(name + " was given more than once");
            }
        }
        return settings;
    }

    /**
     * The dead letter queue that was asked for, empty for none.
     *
     * <p>To have none has to be said in so many words. A blank name is what a script sends whose variable
     * is not set, and the queue would throw away every message it gave up on.
     */
    private static String deadLetterQueue(Map<String, String> given, String otherwise)
            throws BadRequestException {
        String name = given.get("deadLetterQueue");
        boolean none = flag(given, "noDeadLetterQueue", false);
        if (name != null && none) {
            throw new BadRequestException("deadLetterQueue and noDeadLetterQueue contradict each other");
        }
        if (name != null && name.isBlank()) {
            throw new BadRequestException("deadLetterQueue has no queue in it; "
                    + "noDeadLetterQueue=true is how to have none");
        }
        return none ? "" : name != null ? name : otherwise;
    }

    private static boolean flag(Map<String, String> given, String name, boolean otherwise)
            throws BadRequestException {
        String value = given.get(name);
        if (value == null) {
            return otherwise;
        }
        return switch (value) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new BadRequestException(name + " is true or false, not '" + value + "'");
        };
    }

    private static int number(Map<String, String> given, String name, int least, int otherwise)
            throws BadRequestException {
        String value = given.get(name);
        if (value == null) {
            return otherwise;
        }
        try {
            int number = Integer.parseInt(value);
            if (number >= least) {
                return number;
            }
        } catch (NumberFormatException e) {
            // Said below, along with a number that is out of range.
        }
        throw new BadRequestException(name + " is a whole number from " + least + " to "
                + Integer.MAX_VALUE + ", not '" + value + "'");
    }

    private Result only(String method, String allowed, java.util.function.Supplier<Result> route) {
        return allowed.equals(method) ? route.get() : error(405, "this route answers " + allowed);
    }

    private Result dispatch(Command command, Session session) {
        Response response = commands.apply(session, command);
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
     * the same address while 409 tells it to go and look up who leads. {@code QUEUE_EXISTS} is one too,
     * and the code in the body tells the two apart.
     *
     * <p>{@code STORAGE_FAILURE} is a 500, because nothing was wrong with the request: the disk did not
     * take it. Not a 503 either, which asks for the same again shortly. A log that has failed a write
     * takes no more until the broker is restarted.
     *
     * <p>{@code NOT_REPLICATED} is the 503: the request was right, and the same broker may well be able
     * to answer it shortly. A 400 would say that nothing had been done, which is not known.
     */
    private static int statusOf(ErrorCode code) {
        return switch (code) {
            case NOT_AUTHORIZED -> 403;
            case AUTHENTICATION_FAILED -> 401;
            case UNKNOWN_QUEUE -> 404;
            case NOT_LEADER, QUEUE_EXISTS -> 409;
            case NOT_REPLICATED -> 503;
            case INTERNAL_ERROR, STORAGE_FAILURE -> 500;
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
