package com.relaymq.amqp.message;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import io.netty.buffer.ByteBuf;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * An AMQP 1.0 message: a sequence of described sections.
 *
 * <pre>
 *   header                  durability, priority, time to live
 *   delivery-annotations    for the next hop; strippable
 *   message-annotations     for the broker; travels with the message
 *   properties              to, subject, message-id, content-type, timestamps
 *   application-properties   the sender's own key/value pairs
 *   body                    data | amqp-sequence | amqp-value, one or more
 *   footer                  checksums and the like
 * </pre>
 *
 * <p>Every section is optional, they arrive in that order, and a peer may send sections this one has
 * never heard of. So decoding reads sections until the bytes run out and keeps what it recognises.
 *
 * <h2>Why the encoded bytes are kept</h2>
 *
 * <p>This broker stores a message as bytes and hands it back unchanged. Re-encoding a decoded message
 * would be a round trip through two codecs, and a message that comes back almost the same is not the
 * same: a footer holding a checksum over the body would stop verifying, an annotation this version
 * does not model would vanish, and a signature would break. So the whole encoded form is what is
 * stored, and the decoded view is only ever used to answer questions about it \u2014 which queue it is
 * addressed to, whether it is durable, what its time to live is.
 */
public record AmqpMessage(
        Header header,
        Map<Symbol, Object> deliveryAnnotations,
        Map<Symbol, Object> messageAnnotations,
        Properties properties,
        Map<Object, Object> applicationProperties,
        List<Object> bodySections,
        Map<Object, Object> footer) {

    public static final long HEADER_CODE = 0x70L;
    public static final long DELIVERY_ANNOTATIONS_CODE = 0x71L;
    public static final long MESSAGE_ANNOTATIONS_CODE = 0x72L;
    public static final long PROPERTIES_CODE = 0x73L;
    public static final long APPLICATION_PROPERTIES_CODE = 0x74L;
    public static final long DATA_CODE = 0x75L;
    public static final long AMQP_SEQUENCE_CODE = 0x76L;
    public static final long AMQP_VALUE_CODE = 0x77L;
    public static final long FOOTER_CODE = 0x78L;

    /** Delivery concerns: what the broker should do with the message, as opposed to what is in it. */
    public record Header(Boolean durable, UByte priority, UInt timeToLiveMillis,
            Boolean firstAcquirer, UInt deliveryCount) {

        public static final Header EMPTY = new Header(null, null, null, null, null);

        public boolean isDurable() {
            return Boolean.TRUE.equals(durable);
        }

        /** Priority, defaulting to 4 as the specification says when the field is absent. */
        public int priorityOrDefault() {
            return priority == null ? 4 : priority.intValue();
        }
    }

    /** The standard envelope. {@code to} is the address, which for this broker is the queue. */
    public record Properties(
            Object messageId,
            Binary userId,
            String to,
            String subject,
            String replyTo,
            Object correlationId,
            Symbol contentType,
            Symbol contentEncoding,
            AmqpCodec.Timestamp absoluteExpiryTime,
            AmqpCodec.Timestamp creationTime,
            String groupId,
            UInt groupSequence,
            String replyToGroupId) {

        public static final Properties EMPTY = new Properties(null, null, null, null, null, null,
                null, null, null, null, null, null, null);
    }

    public Header headerOrEmpty() {
        return header == null ? Header.EMPTY : header;
    }

    public Properties propertiesOrEmpty() {
        return properties == null ? Properties.EMPTY : properties;
    }

    /**
     * The body as bytes, when it is one or more {@code data} sections.
     *
     * <p>Returns null for a body that is an {@code amqp-value} or {@code amqp-sequence}, which have
     * no byte-string form. Callers that only want to show a body to someone use
     * {@link #bodyAsText()} instead.
     */
    public byte[] dataBody() {
        int total = 0;
        List<byte[]> parts = new ArrayList<>();
        for (Object section : bodySections) {
            if (!(section instanceof Described described) || described.code() != DATA_CODE) {
                return null;
            }
            if (!(described.value() instanceof Binary binary)) {
                return null;
            }
            parts.add(binary.bytes());
            total += binary.length();
        }
        if (parts.isEmpty()) {
            return null;
        }
        byte[] joined = new byte[total];
        int at = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, joined, at, part.length);
            at += part.length;
        }
        return joined;
    }

    /** A readable rendering of the body, for a log line or an administrator's screen. */
    public String bodyAsText() {
        byte[] data = dataBody();
        if (data != null) {
            return new String(data, java.nio.charset.StandardCharsets.UTF_8);
        }
        for (Object section : bodySections) {
            if (section instanceof Described described && described.code() == AMQP_VALUE_CODE) {
                Object value = described.value();
                return value instanceof Binary binary
                        ? new String(binary.bytes(), java.nio.charset.StandardCharsets.UTF_8)
                        : String.valueOf(value);
            }
        }
        return "";
    }

    // ------------------------------------------------------------------------------------------

    /** A message carrying one {@code data} section and nothing else. */
    public static AmqpMessage ofData(byte[] body) {
        return new AmqpMessage(null, null, null, null, null,
                List.of(new Described(ULong.of(DATA_CODE), new Binary(body))), null);
    }

    /**
     * Reads every section present, stopping when the bytes run out.
     *
     * <p>Sections it does not recognise are skipped rather than refused, and anything that is not a
     * described type at all is treated as a body: a bare value where a section was expected is what
     * a few older senders produce, and it is recoverable.
     */
    public static AmqpMessage decode(ByteBuf in) {
        Header header = null;
        Map<Symbol, Object> deliveryAnnotations = null;
        Map<Symbol, Object> messageAnnotations = null;
        Properties properties = null;
        Map<Object, Object> applicationProperties = null;
        List<Object> body = new ArrayList<>(1);
        Map<Object, Object> footer = null;

        while (in.isReadable()) {
            Object section = AmqpCodec.read(in);
            if (!(section instanceof Described described)) {
                body.add(section);
                continue;
            }
            long code = described.code();
            if (code == HEADER_CODE) {
                header = decodeHeader(listOf(described.value()));
            } else if (code == DELIVERY_ANNOTATIONS_CODE) {
                deliveryAnnotations = symbolKeyed(described.value());
            } else if (code == MESSAGE_ANNOTATIONS_CODE) {
                messageAnnotations = symbolKeyed(described.value());
            } else if (code == PROPERTIES_CODE) {
                properties = decodeProperties(listOf(described.value()));
            } else if (code == APPLICATION_PROPERTIES_CODE) {
                applicationProperties = mapOf(described.value());
            } else if (code == DATA_CODE || code == AMQP_SEQUENCE_CODE || code == AMQP_VALUE_CODE) {
                body.add(described);
            } else if (code == FOOTER_CODE) {
                footer = mapOf(described.value());
            }
            // Anything else is a section from a newer peer: already consumed, deliberately dropped
            // from the decoded view. The stored bytes still have it, which is what gets handed on.
        }
        return new AmqpMessage(header, deliveryAnnotations, messageAnnotations, properties,
                applicationProperties, List.copyOf(body), footer);
    }

    /** Writes the sections that are present, in the order the specification requires. */
    public void encode(ByteBuf out) {
        if (header != null) {
            AmqpCodec.write(out, new Described(ULong.of(HEADER_CODE), List.of(
                    orNull(header.durable()), orNull(header.priority()),
                    orNull(header.timeToLiveMillis()), orNull(header.firstAcquirer()),
                    orNull(header.deliveryCount())).stream().map(AmqpMessage::unwrap).toList()));
        }
        if (deliveryAnnotations != null && !deliveryAnnotations.isEmpty()) {
            AmqpCodec.write(out, new Described(ULong.of(DELIVERY_ANNOTATIONS_CODE), deliveryAnnotations));
        }
        if (messageAnnotations != null && !messageAnnotations.isEmpty()) {
            AmqpCodec.write(out, new Described(ULong.of(MESSAGE_ANNOTATIONS_CODE), messageAnnotations));
        }
        if (properties != null) {
            AmqpCodec.write(out, new Described(ULong.of(PROPERTIES_CODE), List.of(
                    orNull(properties.messageId()), orNull(properties.userId()),
                    orNull(properties.to()), orNull(properties.subject()),
                    orNull(properties.replyTo()), orNull(properties.correlationId()),
                    orNull(properties.contentType()), orNull(properties.contentEncoding()),
                    orNull(properties.absoluteExpiryTime()), orNull(properties.creationTime()),
                    orNull(properties.groupId()), orNull(properties.groupSequence()),
                    orNull(properties.replyToGroupId())).stream().map(AmqpMessage::unwrap).toList()));
        }
        if (applicationProperties != null && !applicationProperties.isEmpty()) {
            AmqpCodec.write(out,
                    new Described(ULong.of(APPLICATION_PROPERTIES_CODE), applicationProperties));
        }
        if (bodySections != null) {
            // Guarded like every other section: a message with no body at all is legal, and a
            // broker that cannot encode one would fall over on a delivery it is only relaying.
            for (Object section : bodySections) {
                AmqpCodec.write(out, section);
            }
        }
        if (footer != null && !footer.isEmpty()) {
            AmqpCodec.write(out, new Described(ULong.of(FOOTER_CODE), footer));
        }
    }

    /** A placeholder so {@code List.of} can hold an absent field; see the codec's own Absent. */
    private enum Absent {
        VALUE
    }

    private static Object orNull(Object value) {
        return value == null ? Absent.VALUE : value;
    }

    private static Object unwrap(Object value) {
        return value == Absent.VALUE ? null : value;
    }

    private static Header decodeHeader(List<Object> f) {
        return new Header(bool(f, 0), ubyte(f, 1), uint(f, 2), bool(f, 3), uint(f, 4));
    }

    private static Properties decodeProperties(List<Object> f) {
        return new Properties(at(f, 0), binary(f, 1), string(f, 2), string(f, 3), string(f, 4),
                at(f, 5), symbol(f, 6), symbol(f, 7), timestamp(f, 8), timestamp(f, 9),
                string(f, 10), uint(f, 11), string(f, 12));
    }

    private static List<Object> listOf(Object value) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof List<?> list) {
            @SuppressWarnings("unchecked")
            List<Object> cast = (List<Object>) list;
            return cast;
        }
        throw new AmqpDecodeException("a message section must be a list, not "
                + value.getClass().getSimpleName());
    }

    private static Map<Object, Object> mapOf(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> map) {
            @SuppressWarnings("unchecked")
            Map<Object, Object> cast = (Map<Object, Object>) map;
            return cast;
        }
        throw new AmqpDecodeException("a message section must be a map, not "
                + value.getClass().getSimpleName());
    }

    private static Map<Symbol, Object> symbolKeyed(Object value) {
        Map<Object, Object> raw = mapOf(value);
        if (raw == null) {
            return null;
        }
        Map<Symbol, Object> keyed = new LinkedHashMap<>();
        for (Map.Entry<Object, Object> entry : raw.entrySet()) {
            Object key = entry.getKey();
            if (key instanceof Symbol symbol) {
                keyed.put(symbol, entry.getValue());
            } else if (key instanceof String text) {
                keyed.put(Symbol.of(text), entry.getValue());
            } else if (key instanceof ULong code) {
                // Annotation keys may be reserved ulong codes as well as symbols.
                keyed.put(Symbol.of(code.toString()), entry.getValue());
            }
        }
        return keyed;
    }

    private static Object at(List<Object> f, int index) {
        return index < f.size() ? f.get(index) : null;
    }

    private static Boolean bool(List<Object> f, int index) {
        return at(f, index) instanceof Boolean b ? b : null;
    }

    private static UByte ubyte(List<Object> f, int index) {
        Object value = at(f, index);
        return switch (value) {
            case UByte u -> u;
            case Integer i -> UByte.of(i);
            case null, default -> null;
        };
    }

    private static UInt uint(List<Object> f, int index) {
        Object value = at(f, index);
        return switch (value) {
            case UInt u -> u;
            case Integer i when i >= 0 -> UInt.of(i);
            case Long l when l >= 0 -> UInt.of(l);
            case ULong u -> UInt.of(u.value());
            case null, default -> null;
        };
    }

    private static String string(List<Object> f, int index) {
        Object value = at(f, index);
        return switch (value) {
            case String s -> s;
            case Symbol s -> s.value();
            case null, default -> null;
        };
    }

    private static Symbol symbol(List<Object> f, int index) {
        Object value = at(f, index);
        return switch (value) {
            case Symbol s -> s;
            case String s -> Symbol.of(s);
            case null, default -> null;
        };
    }

    private static Binary binary(List<Object> f, int index) {
        return at(f, index) instanceof Binary b ? b : null;
    }

    private static AmqpCodec.Timestamp timestamp(List<Object> f, int index) {
        Object value = at(f, index);
        return switch (value) {
            case AmqpCodec.Timestamp t -> t;
            case Long l -> new AmqpCodec.Timestamp(l);
            case null, default -> null;
        };
    }
}
