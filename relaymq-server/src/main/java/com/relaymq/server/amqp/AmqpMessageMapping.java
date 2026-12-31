package com.relaymq.server.amqp;

import com.relaymq.api.PropertyValue;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.queue.Message;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Turns an AMQP message into one RelayMQ can store, and back again.
 *
 * <h2>The problem this solves, and the one it refuses to pretend away</h2>
 *
 * <p>An RelayMQ message is a byte body and a map of string to string. An AMQP message is a sequence
 * of described sections with a type system behind it. Something has to give, and there are only two
 * honest answers:
 *
 * <ul>
 *   <li><b>Store the encoding.</b> Keep the bytes the sender put on the wire and hand them back
 *       unchanged. Nothing is lost, and an AMQP receiver gets exactly what an AMQP sender sent —
 *       but a native RelayMQ or JMS consumer reading the same queue gets an opaque blob.</li>
 *   <li><b>Project it.</b> Pull the body out, flatten the properties into the map, and rebuild an
 *       AMQP message on the way out. The queue stays readable by every client this broker has —
 *       but a message whose shape does not fit the projection comes back subtly different, which
 *       is worse than either.</li>
 * </ul>
 *
 * <p>So this does both, and lets the message decide. A message that fits the projection
 * <em>exactly</em> is projected, which is the common case: one data or string body, scalar
 * application properties, no footer. Anything else — a footer, delivery annotations, an
 * {@code amqp-sequence}, a map-valued property, a section from a newer peer — is stored as its
 * encoding under {@link #ENCODED}, and is readable only over AMQP.
 *
 * <p>The test of a projection is not that it round-trips something; it is that it round-trips
 * <em>byte for byte</em> what the peer sent, or declines. A projection that is nearly right is how
 * a footer checksum comes to fail at the far end of a chain of three brokers, with nothing in any
 * log to say which one did it.
 *
 * <h2>Where the fields go</h2>
 *
 * <p>Application properties are written into the map under their own names, as readable strings, so
 * a native consumer sees {@code retries=3} and not a type tag. Their AMQP types are recorded
 * separately in {@link #TYPES}, which is what lets the AMQP side give back an int where an int was
 * sent — qpid-jms checks, and a widened property is a {@code MessageFormatException} at the client.
 * Everything that belongs to AMQP rather than to the application lives under the {@code amqp.}
 * prefix, including the message annotations, which is where JMS-over-AMQP keeps the message type.
 */
public final class AmqpMessageMapping {

    /** Marks a body that is a whole encoded AMQP message rather than a projected one. */
    public static final String ENCODED = "amqp.encoded";

    /** Namespace for everything belonging to AMQP rather than to the application. */
    public static final String PREFIX = "amqp.";

    /** What the body was: {@code data}, {@code text}, {@code binary} or {@code empty}. */
    public static final String BODY = "amqp.body";

    /** AMQP types of the application properties, as {@code name=code} pairs. */
    public static final String TYPES = "amqp.types";

    /** Namespace for the message annotations. */
    public static final String ANNOTATION = "amqp.annotation.";

    private static final String MESSAGE_ID = "amqp.message-id";
    private static final String MESSAGE_ID_TYPE = "amqp.message-id-type";
    private static final String CORRELATION_ID = "amqp.correlation-id";
    private static final String CORRELATION_ID_TYPE = "amqp.correlation-id-type";
    private static final String USER_ID = "amqp.user-id";
    private static final String TO = "amqp.to";
    private static final String SUBJECT = "amqp.subject";
    private static final String REPLY_TO = "amqp.reply-to";
    private static final String CONTENT_TYPE = "amqp.content-type";
    private static final String CONTENT_ENCODING = "amqp.content-encoding";
    private static final String ABSOLUTE_EXPIRY = "amqp.absolute-expiry-time";
    private static final String CREATION_TIME = "amqp.creation-time";
    private static final String GROUP_ID = "amqp.group-id";
    private static final String GROUP_SEQUENCE = "amqp.group-sequence";
    private static final String REPLY_TO_GROUP_ID = "amqp.reply-to-group-id";
    private static final String FIRST_ACQUIRER = "amqp.first-acquirer";

    /** The most milliseconds a header's ttl can say, being 32 bits without a sign: seven weeks. */
    private static final long LONGEST_TTL = 0xFFFF_FFFFL;

    private static final String BODY_DATA = "data";
    private static final String BODY_TEXT = "text";
    private static final String BODY_BINARY = "binary";
    private static final String BODY_EMPTY = "empty";

    private AmqpMessageMapping() {
    }

    /** A message ready to be put: a body, a property map, and the options that go with it. */
    public record Stored(byte[] body, Map<String, PropertyValue> properties, byte priority,
                         Duration timeToLive) {

        public QueueManager.PutOptions putOptions(long txnId) {
            return putOptions(txnId, null);
        }

        /**
         * @param deliveryKey the sender's own name for this delivery, when the link is one that can
         *                    be resumed, so that a resend is recognised rather than stored twice;
         *                    null on every other link.
         */
        public QueueManager.PutOptions putOptions(long txnId, DeliveryKey deliveryKey) {
            return new QueueManager.PutOptions(priority, properties, timeToLive, txnId, deliveryKey);
        }
    }

    /**
     * Prepares an arriving AMQP message for storage.
     *
     * @param encoded the bytes exactly as the peer sent them, which is what gets stored when the
     *                message does not fit the projection
     * @param decoded the same message, decoded, which is what decides whether it does
     */
    public static Stored toStored(byte[] encoded, AmqpMessage decoded) {
        AmqpMessage.Header header = decoded.headerOrEmpty();
        byte priority = (byte) Math.max(Message.MIN_PRIORITY,
                Math.min(Message.MAX_PRIORITY, header.priorityOrDefault()));
        Duration ttl = header.timeToLiveMillis() == null
                ? Duration.ZERO
                : Duration.ofMillis(header.timeToLiveMillis().longValue());

        Map<String, PropertyValue> projected = project(decoded);
        if (projected == null) {
            Map<String, PropertyValue> opaque = new LinkedHashMap<>();
            opaque.put(ENCODED, PropertyValue.of("1"));
            return new Stored(encoded, opaque, priority, ttl);
        }
        return new Stored(bodyBytes(decoded), projected, priority, ttl);
    }

    /**
     * Projects a message's non-body sections into a property map, or returns null if it does not fit.
     *
     * <p>Null, not a best effort. See the class comment: a partial projection is the one outcome
     * worse than refusing to project at all.
     */
    private static Map<String, PropertyValue> project(AmqpMessage message) {
        if (notEmpty(message.deliveryAnnotations()) || notEmpty(message.footer())) {
            return null;
        }
        String bodyKind = bodyKind(message);
        if (bodyKind == null) {
            return null;
        }

        Map<String, PropertyValue> out = new LinkedHashMap<>();
        out.put(BODY, PropertyValue.of(bodyKind));

        if (message.applicationProperties() != null) {
            StringBuilder types = new StringBuilder();
            for (Map.Entry<Object, Object> entry : message.applicationProperties().entrySet()) {
                if (!(entry.getKey() instanceof String key)
                        || key.isEmpty() || key.indexOf(',') >= 0 || key.indexOf('=') >= 0
                        || key.startsWith(PREFIX)) {
                    // A key that collides with this broker's own namespace, or that cannot be
                    // written into the type list unambiguously, is not projectable.
                    return null;
                }
                PropertyValue native_ = asPropertyValue(entry.getValue());
                if (native_ != null) {
                    // An AMQP type this broker also has a property type for. Stored as itself, with
                    // no entry in the type list: the property carries its own type now, and a second
                    // record of it could only disagree. This is what lets a selector ask
                    // "retries > 2" of a message an AMQP sender produced.
                    out.put(key, native_);
                    continue;
                }
                char code = typeCode(entry.getValue());
                if (code == 0) {
                    return null;
                }
                // One of the AMQP types with no property-type counterpart -- a symbol, a UUID, an
                // unsigned integer, a timestamp. Kept as text under its AMQP code, as before, so it
                // rebuilds byte for byte. A selector sees it as the text it is.
                out.put(key, PropertyValue.of(asText(entry.getValue())));
                if (!types.isEmpty()) {
                    types.append(',');
                }
                types.append(key).append('=').append(code);
            }
            if (!types.isEmpty()) {
                out.put(TYPES, PropertyValue.of(types.toString()));
            }
        }

        if (message.messageAnnotations() != null) {
            for (Map.Entry<Symbol, Object> entry : message.messageAnnotations().entrySet()) {
                char code = typeCode(entry.getValue());
                if (code == 0) {
                    return null;
                }
                out.put(ANNOTATION + entry.getKey().value(),
                        PropertyValue.of(code + ":" + asText(entry.getValue())));
            }
        }

        AmqpMessage.Properties properties = message.properties();
        if (properties != null && !putProperties(properties, out)) {
            return null;
        }
        if (Boolean.FALSE.equals(message.headerOrEmpty().firstAcquirer())) {
            out.put(FIRST_ACQUIRER, PropertyValue.of("false"));
        }
        return out;
    }

    private static boolean putProperties(AmqpMessage.Properties properties,
                                         Map<String, PropertyValue> out) {
        if (!putIdentifier(properties.messageId(), MESSAGE_ID, MESSAGE_ID_TYPE, out)) {
            return false;
        }
        if (!putIdentifier(properties.correlationId(), CORRELATION_ID, CORRELATION_ID_TYPE, out)) {
            return false;
        }
        if (properties.userId() != null) {
            out.put(USER_ID, PropertyValue.of(Base64.getEncoder().encodeToString(properties.userId().bytes())));
        }
        put(out, TO, properties.to());
        put(out, SUBJECT, properties.subject());
        put(out, REPLY_TO, properties.replyTo());
        if (properties.contentType() != null) {
            out.put(CONTENT_TYPE, PropertyValue.of(properties.contentType().value()));
        }
        if (properties.contentEncoding() != null) {
            out.put(CONTENT_ENCODING, PropertyValue.of(properties.contentEncoding().value()));
        }
        if (properties.absoluteExpiryTime() != null) {
            out.put(ABSOLUTE_EXPIRY, PropertyValue.of(Long.toString(properties.absoluteExpiryTime().millis())));
        }
        if (properties.creationTime() != null) {
            out.put(CREATION_TIME, PropertyValue.of(Long.toString(properties.creationTime().millis())));
        }
        put(out, GROUP_ID, properties.groupId());
        if (properties.groupSequence() != null) {
            out.put(GROUP_SEQUENCE, PropertyValue.of(Long.toString(properties.groupSequence().longValue())));
        }
        put(out, REPLY_TO_GROUP_ID, properties.replyToGroupId());
        return true;
    }

    /**
     * Projects a message-id or correlation-id, which may legally be one of four types.
     *
     * <p>The type goes in a field of its own rather than a prefix on the value, so that an operator
     * reading the queue sees the identifier and not an encoding of it.
     */
    private static boolean putIdentifier(Object id, String key, String typeKey,
                                         Map<String, PropertyValue> out) {
        if (id == null) {
            return true;
        }
        switch (id) {
            case String text -> {
                out.put(key, PropertyValue.of(text));
                out.put(typeKey, PropertyValue.of("s"));
            }
            case UUID uuid -> {
                out.put(key, PropertyValue.of(uuid.toString()));
                out.put(typeKey, PropertyValue.of("u"));
            }
            case ULong value -> {
                out.put(key, PropertyValue.of(Long.toUnsignedString(value.value())));
                out.put(typeKey, PropertyValue.of("l"));
            }
            case Binary binary -> {
                out.put(key, PropertyValue.of(Base64.getEncoder().encodeToString(binary.bytes())));
                out.put(typeKey, PropertyValue.of("n"));
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    private static void put(Map<String, PropertyValue> out, String key, String value) {
        if (value != null) {
            out.put(key, PropertyValue.of(value));
        }
    }

    private static boolean notEmpty(Map<?, ?> map) {
        return map != null && !map.isEmpty();
    }

    /** What kind of body this is, or null if it is one the projection cannot rebuild. */
    private static String bodyKind(AmqpMessage message) {
        List<Object> sections = message.bodySections();
        if (sections == null || sections.isEmpty()) {
            return BODY_EMPTY;
        }
        boolean allData = sections.stream().allMatch(section ->
                section instanceof Described described && described.code() == AmqpMessage.DATA_CODE);
        if (allData) {
            // Several data sections join into one body, which is the shape a fragmented message
            // arrives in, and rebuilding it as a single section loses nothing a receiver can see.
            return BODY_DATA;
        }
        if (sections.size() == 1 && sections.get(0) instanceof Described described
                && described.code() == AmqpMessage.AMQP_VALUE_CODE) {
            if (described.value() instanceof String) {
                return BODY_TEXT;
            }
            if (described.value() instanceof Binary) {
                return BODY_BINARY;
            }
        }
        return null;
    }

    private static byte[] bodyBytes(AmqpMessage message) {
        List<Object> sections = message.bodySections();
        if (sections == null || sections.isEmpty()) {
            return new byte[0];
        }
        Described first = (Described) sections.get(0);
        if (first.code() == AmqpMessage.AMQP_VALUE_CODE) {
            return first.value() instanceof String text
                    ? text.getBytes(StandardCharsets.UTF_8)
                    : ((Binary) first.value()).bytes();
        }
        byte[] joined = message.dataBody();
        return joined == null ? new byte[0] : joined;
    }

    // ----------------------------------------------------------------------------------------
    // Back out
    // ----------------------------------------------------------------------------------------

    /**
     * Rebuilds the AMQP message to hand to a receiver.
     *
     * <p>A message stored as its encoding is returned as those exact bytes. A projected one is
     * rebuilt from the map, with its delivery count taken from the broker's redelivery count so
     * that a client can tell a redelivery from a first attempt — which is the one field AMQP wants
     * that RelayMQ keeps rather than the sender.
     */
    public static byte[] toWire(Message message) {
        if (message.properties().containsKey(ENCODED)) {
            return message.bodyNoCopy();
        }
        ByteBuf out = Unpooled.buffer(message.bodyLength() + 128);
        try {
            rebuild(message).encode(out);
            byte[] bytes = new byte[out.readableBytes()];
            out.readBytes(bytes);
            return bytes;
        } finally {
            out.release();
        }
    }

    private static AmqpMessage rebuild(Message message) {
        Map<String, PropertyValue> stored = message.properties();
        // Everything under the amqp. prefix is this broker's own bookkeeping and was always text.
        // A text view of the whole map is the convenient way to read it; the application properties
        // below are read from the typed map instead, because their types are the point.
        Map<String, String> text = PropertyValue.toText(stored);
        Map<String, Character> types = parseTypes(text.get(TYPES));

        Map<Object, Object> applicationProperties = new LinkedHashMap<>();
        Map<Symbol, Object> annotations = new LinkedHashMap<>();
        for (Map.Entry<String, PropertyValue> entry : stored.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith(ANNOTATION)) {
                String name = key.substring(ANNOTATION.length());
                String value = entry.getValue().text();
                int colon = value.indexOf(':');
                if (colon == 1) {
                    annotations.put(Symbol.of(name),
                            fromText(value.charAt(0), value.substring(2)));
                }
            } else if (!key.startsWith(PREFIX)) {
                Character code = types.get(key);
                applicationProperties.put(key, code == null
                        // No code: the property carries its own type, either because an AMQP sender
                        // sent one of the eight types this broker also has, or because it was put by
                        // a JMS or native client. Either way the type is already right, and this is
                        // how an int set by a JMS producer reaches an AMQP receiver as an int.
                        ? entry.getValue().boxed()
                        : fromText(code, entry.getValue().text()));
            }
        }

        long ttl = message.expiryTime() == Message.NEVER_EXPIRES
                ? 0
                : Math.max(1, message.expiryTime() - message.enqueueTime());
        if (ttl > LONGEST_TTL) {
            // Left out, not cut down to what fits. A receiver may count a ttl for itself, from when
            // the message reaches it, and throw the message away or pass it on with that ttl; told
            // seven weeks of a message good for a year, it would lose one this broker holds to be
            // live. Without one it has no reason to, and this broker still expires what it has kept.
            ttl = 0;
        }
        AmqpMessage.Header header = new AmqpMessage.Header(
                message.persistent() ? Boolean.TRUE : null,
                message.priority() == Message.DEFAULT_PRIORITY
                        ? null : UByte.of(message.priority()),
                ttl == 0 ? null : UInt.of(ttl),
                "false".equals(text.get(FIRST_ACQUIRER)) ? Boolean.FALSE : null,
                // Both counts. AMQP's delivery-count is the number of prior delivery attempts that
                // did not succeed, which is what a receiver reads to decide whether this might be a
                // duplicate -- and a delivery whose consumer vanished was an attempt even though
                // nobody reported failing at it.
                message.deliveryAttempts() == 0 ? null : UInt.of(message.deliveryAttempts()));

        AmqpMessage.Properties properties = rebuildProperties(text);

        return new AmqpMessage(header, null,
                annotations.isEmpty() ? null : annotations,
                properties,
                applicationProperties.isEmpty() ? null : applicationProperties,
                List.of(rebuildBody(text.get(BODY), message)),
                null);
    }

    private static Described rebuildBody(String kind, Message message) {
        if (BODY_TEXT.equals(kind)) {
            return new Described(ULong.of(AmqpMessage.AMQP_VALUE_CODE),
                    new String(message.bodyNoCopy(), StandardCharsets.UTF_8));
        }
        if (BODY_BINARY.equals(kind)) {
            return new Described(ULong.of(AmqpMessage.AMQP_VALUE_CODE),
                    new Binary(message.body()));
        }
        // Both 'data' and a message that arrived over another protocol entirely, which is a body of
        // bytes and nothing else. Handing that to an AMQP receiver as a data section is the only
        // reading of it there is.
        return new Described(ULong.of(AmqpMessage.DATA_CODE), new Binary(message.body()));
    }

    private static AmqpMessage.Properties rebuildProperties(Map<String, String> stored) {
        Object messageId = identifier(stored.get(MESSAGE_ID), stored.get(MESSAGE_ID_TYPE));
        Object correlationId = identifier(stored.get(CORRELATION_ID), stored.get(CORRELATION_ID_TYPE));
        String userId = stored.get(USER_ID);
        String contentType = stored.get(CONTENT_TYPE);
        String contentEncoding = stored.get(CONTENT_ENCODING);
        String expiry = stored.get(ABSOLUTE_EXPIRY);
        String created = stored.get(CREATION_TIME);
        String groupSequence = stored.get(GROUP_SEQUENCE);

        AmqpMessage.Properties properties = new AmqpMessage.Properties(
                messageId,
                userId == null ? null : new Binary(Base64.getDecoder().decode(userId)),
                stored.get(TO),
                stored.get(SUBJECT),
                stored.get(REPLY_TO),
                correlationId,
                contentType == null ? null : Symbol.of(contentType),
                contentEncoding == null ? null : Symbol.of(contentEncoding),
                expiry == null ? null : new AmqpCodec.Timestamp(Long.parseLong(expiry)),
                created == null ? null : new AmqpCodec.Timestamp(Long.parseLong(created)),
                stored.get(GROUP_ID),
                groupSequence == null ? null : UInt.of(Long.parseLong(groupSequence)),
                stored.get(REPLY_TO_GROUP_ID));
        return properties.equals(AmqpMessage.Properties.EMPTY) ? null : properties;
    }

    private static Object identifier(String value, String type) {
        if (value == null) {
            return null;
        }
        return switch (type == null ? "s" : type) {
            case "u" -> UUID.fromString(value);
            case "l" -> ULong.of(Long.parseUnsignedLong(value));
            case "n" -> new Binary(Base64.getDecoder().decode(value));
            default -> value;
        };
    }

    private static Map<String, Character> parseTypes(String types) {
        if (types == null || types.isEmpty()) {
            return Map.of();
        }
        Map<String, Character> out = new LinkedHashMap<>();
        for (String pair : types.split(",")) {
            int equals = pair.lastIndexOf('=');
            if (equals > 0 && equals == pair.length() - 2) {
                out.put(pair.substring(0, equals), pair.charAt(equals + 1));
            }
        }
        return out;
    }

    // ----------------------------------------------------------------------------------------
    // The scalar type table
    // ----------------------------------------------------------------------------------------

    /**
     * A one-character code for an AMQP scalar, or {@code 0} for anything else.
     *
     * <p>Zero for a map, a list, an array or a described value: those are exactly the cases where a
     * flattened string would not rebuild, so returning zero is what sends the whole message down
     * the encoded path.
     */
    private static char typeCode(Object value) {
        return switch (value) {
            case null -> '0';
            case String ignored -> 's';
            case Symbol ignored -> 'y';
            case Boolean ignored -> 'z';
            case Byte ignored -> 'b';
            case Short ignored -> 'h';
            case Integer ignored -> 'i';
            case Long ignored -> 'l';
            case Float ignored -> 'f';
            case Double ignored -> 'd';
            case Character ignored -> 'c';
            case UUID ignored -> 'u';
            case UByte ignored -> 'B';
            case UShort ignored -> 'H';
            case UInt ignored -> 'I';
            case ULong ignored -> 'L';
            case Binary ignored -> 'n';
            case AmqpCodec.Timestamp ignored -> 't';
            default -> 0;
        };
    }

    /**
     * The property value for an AMQP value of a type this broker also has, or null for one of the
     * AMQP types it does not.
     *
     * <p>The eight here are exactly the property types: AMQP's string, boolean, the four signed
     * integers and the two floats. They are stored as themselves, so their types survive without the
     * type list and a selector can compare them.
     *
     * <p>A {@code Symbol} is deliberately not among them even though it holds text. AMQP distinguishes
     * a symbol from a string, and storing one as a string would hand a receiver back the wrong type
     * -- the projection's rule is byte for byte or not at all. The same goes for the unsigned
     * integers, a character, a UUID, a timestamp and binary: all keep their AMQP code.
     */
    private static PropertyValue asPropertyValue(Object value) {
        return switch (value) {
            case String v -> PropertyValue.of(v);
            case Boolean v -> PropertyValue.of(v.booleanValue());
            case Byte v -> PropertyValue.of(v.byteValue());
            case Short v -> PropertyValue.of(v.shortValue());
            case Integer v -> PropertyValue.of(v.intValue());
            case Long v -> PropertyValue.of(v.longValue());
            case Float v -> PropertyValue.of(v.floatValue());
            case Double v -> PropertyValue.of(v.doubleValue());
            case null, default -> null;
        };
    }

    private static String asText(Object value) {
        return switch (value) {
            case null -> "";
            case Binary binary -> Base64.getEncoder().encodeToString(binary.bytes());
            case AmqpCodec.Timestamp timestamp -> Long.toString(timestamp.millis());
            case UByte value1 -> Integer.toString(value1.intValue());
            case UShort value1 -> Integer.toString(value1.intValue());
            case UInt value1 -> Long.toString(value1.longValue());
            case ULong value1 -> Long.toUnsignedString(value1.value());
            default -> String.valueOf(value);
        };
    }

    private static Object fromText(char code, String text) {
        return switch (code) {
            case '0' -> null;
            case 'y' -> Symbol.of(text);
            case 'z' -> Boolean.valueOf(text);
            case 'b' -> Byte.valueOf(text);
            case 'h' -> Short.valueOf(text);
            case 'i' -> Integer.valueOf(text);
            case 'l' -> Long.valueOf(text);
            case 'f' -> Float.valueOf(text);
            case 'd' -> Double.valueOf(text);
            case 'c' -> text.isEmpty() ? ' ' : text.charAt(0);
            case 'u' -> UUID.fromString(text);
            case 'B' -> UByte.of(Integer.parseInt(text));
            case 'H' -> UShort.of(Integer.parseInt(text));
            case 'I' -> UInt.of(Long.parseLong(text));
            case 'L' -> ULong.of(Long.parseUnsignedLong(text));
            case 'n' -> new Binary(Base64.getDecoder().decode(text));
            case 't' -> new AmqpCodec.Timestamp(Long.parseLong(text));
            default -> text;
        };
    }
}
