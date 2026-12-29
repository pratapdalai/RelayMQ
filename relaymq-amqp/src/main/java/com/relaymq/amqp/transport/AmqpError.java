package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.Symbol;

import java.util.Map;

/**
 * Why a link, session or connection is being torn down.
 *
 * <p>The {@code condition} is a symbol from a fixed vocabulary so a client can act on it without
 * parsing English; the {@code description} is for whoever reads the log. Both are sent, because a
 * condition alone rarely says which queue or which setting was the problem.
 */
public record AmqpError(Symbol condition, String description, Map<Symbol, Object> info) {

    public static final long CODE = 0x1DL;

    // The conditions this broker raises. Names are from the specification and clients match on them.
    public static final Symbol INTERNAL_ERROR = Symbol.of("amqp:internal-error");
    public static final Symbol NOT_FOUND = Symbol.of("amqp:not-found");
    public static final Symbol UNAUTHORIZED_ACCESS = Symbol.of("amqp:unauthorized-access");
    public static final Symbol DECODE_ERROR = Symbol.of("amqp:decode-error");
    public static final Symbol RESOURCE_LIMIT_EXCEEDED = Symbol.of("amqp:resource-limit-exceeded");
    public static final Symbol NOT_ALLOWED = Symbol.of("amqp:not-allowed");
    public static final Symbol INVALID_FIELD = Symbol.of("amqp:invalid-field");
    public static final Symbol NOT_IMPLEMENTED = Symbol.of("amqp:not-implemented");
    public static final Symbol FRAME_SIZE_TOO_SMALL = Symbol.of("amqp:frame-size-too-small");
    public static final Symbol CONNECTION_FORCED = Symbol.of("amqp:connection:forced");
    public static final Symbol LINK_DETACH_FORCED = Symbol.of("amqp:link:detach-forced");
    public static final Symbol MESSAGE_SIZE_EXCEEDED = Symbol.of("amqp:link:message-size-exceeded");

    public static AmqpError of(Symbol condition, String description) {
        return new AmqpError(condition, description, null);
    }

    @Override
    public String toString() {
        return condition + (description == null ? "" : ": " + description);
    }
}
