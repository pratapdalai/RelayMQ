package com.relaymq.protocol;

import com.relaymq.api.PropertyType;
import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;
import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Reads and writes the primitive types the protocol is built from.
 *
 * <h2>Why every read is bounds-checked</h2>
 *
 * <p>Each length on the wire is a number a client chose, and a client may be hostile or simply
 * broken. A length of {@code Integer.MAX_VALUE} must not cause an allocation of that size, and a
 * length longer than the frame must not read into the frame behind it. So every length is checked
 * against the bytes actually present before it is used, and a failure raises
 * {@link ProtocolException} rather than {@code IndexOutOfBoundsException} — the difference between
 * a client that gets a usable error and one that gets a dropped connection.
 *
 * <p>Strings are length-prefixed UTF-8, matching the log's encoding, so a message body or property
 * does not acquire a 64 KiB ceiling on its way through the protocol.
 */
public final class WireFormat {

    /**
     * Smallest a property can be: a zero-length name (four bytes of length prefix), a type code, and
     * the narrowest value any type has, which is the single byte a boolean or a byte occupies.
     */
    private static final int MIN_PROPERTY_BYTES = 6;

    private WireFormat() {
    }

    public static void writeString(ByteBuf out, String value) {
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.writeBytes(utf8);
    }

    public static String readString(ByteBuf in, String field) {
        int length = readLength(in, field, in.readableBytes());
        byte[] utf8 = new byte[length];
        in.readBytes(utf8);
        return new String(utf8, StandardCharsets.UTF_8);
    }

    public static void writeBytes(ByteBuf out, byte[] value) {
        out.writeInt(value.length);
        out.writeBytes(value);
    }

    public static byte[] readBytes(ByteBuf in, String field, int maxLength) {
        int length = readLength(in, field, Math.min(maxLength, in.readableBytes()));
        byte[] value = new byte[length];
        in.readBytes(value);
        return value;
    }

    /**
     * Writes a transaction branch: its format identifier, then each of its two byte identifiers.
     *
     * <p>The fields rather than the text form, so that an identifier a transaction manager handed
     * this client arrives at the broker as the same bytes it left as. See {@link Xid}.
     */
    public static void writeXid(ByteBuf out, Xid xid) {
        out.writeInt(xid.formatId());
        writeBytes(out, xid.globalTransactionId());
        writeBytes(out, xid.branchQualifier());
    }

    /**
     * Reads a transaction branch.
     *
     * <p>The length caps are {@link Xid#MAX_ID_LENGTH} rather than whatever is left in the buffer:
     * XA fixes both identifiers at 64 bytes, so a frame claiming more is malformed and is better
     * refused here than allocated for. {@link Xid}'s own rules are applied on top, which is what
     * refuses an empty global identifier.
     *
     * @throws ProtocolException if the frame does not hold a usable branch identifier
     */
    public static Xid readXid(ByteBuf in, String field) {
        require(in, Integer.BYTES, field + ".formatId");
        int formatId = in.readInt();
        byte[] global = readBytes(in, field + ".globalTransactionId", Xid.MAX_ID_LENGTH);
        byte[] branch = readBytes(in, field + ".branchQualifier", Xid.MAX_ID_LENGTH);
        try {
            return new Xid(formatId, global, branch);
        } catch (IllegalArgumentException e) {
            throw new ProtocolException(field + " is not a usable branch identifier: "
                    + e.getMessage());
        }
    }

    /**
     * Writes message properties: a count, then each name, its type code and its value.
     *
     * <p>The type code is on the wire rather than inferred, for the reason {@link PropertyType}
     * gives: the broker evaluates selectors against these values, so a property's type has to
     * survive the trip. A value is written in its natural width -- one byte for a boolean, eight for
     * a long -- rather than as text, which is both shorter and exact for the floating point types.
     */
    public static void writeProperties(ByteBuf out, Map<String, PropertyValue> properties) {
        out.writeInt(properties.size());
        for (Map.Entry<String, PropertyValue> entry : properties.entrySet()) {
            writeString(out, entry.getKey());
            PropertyValue value = entry.getValue();
            out.writeByte(value.type().code());
            switch (value) {
                case PropertyValue.BooleanValue v -> out.writeBoolean(v.value());
                case PropertyValue.ByteValue v -> out.writeByte(v.value());
                case PropertyValue.ShortValue v -> out.writeShort(v.value());
                case PropertyValue.IntValue v -> out.writeInt(v.value());
                case PropertyValue.LongValue v -> out.writeLong(v.value());
                case PropertyValue.FloatValue v -> out.writeFloat(v.value());
                case PropertyValue.DoubleValue v -> out.writeDouble(v.value());
                case PropertyValue.StringValue v -> writeString(out, v.value());
            }
        }
    }

    public static Map<String, PropertyValue> readProperties(ByteBuf in, String field) {
        int count = in.readInt();
        if (count < 0) {
            throw new ProtocolException(field + ": negative entry count " + count);
        }
        // A count the remaining bytes could not possibly satisfy is rejected before anything is
        // allocated for it, so a frame claiming two billion properties costs a comparison.
        long smallestPossible = (long) count * MIN_PROPERTY_BYTES;
        if (smallestPossible > in.readableBytes()) {
            throw new ProtocolException(field + ": claims " + count + " entries, which needs at least "
                    + smallestPossible + " bytes, but only " + in.readableBytes() + " remain");
        }
        Map<String, PropertyValue> properties = new LinkedHashMap<>(Math.max(4, count * 2));
        for (int i = 0; i < count; i++) {
            String name = readString(in, field + ".key");
            properties.put(name, readPropertyValue(in, field + "." + name));
        }
        return properties;
    }

    private static PropertyValue readPropertyValue(ByteBuf in, String field) {
        require(in, Byte.BYTES, field + ".type");
        byte code = in.readByte();
        PropertyType type;
        try {
            type = PropertyType.ofCode(code);
        } catch (IllegalArgumentException e) {
            // Translated rather than propagated: an unknown code is a malformed frame, which this
            // protocol answers with an error to the client, not an unchecked exception up the stack.
            throw new ProtocolException(field + ": unknown property type code " + code);
        }
        return switch (type) {
            case BOOLEAN -> {
                require(in, Byte.BYTES, field);
                yield PropertyValue.of(in.readBoolean());
            }
            case BYTE -> {
                require(in, Byte.BYTES, field);
                yield PropertyValue.of(in.readByte());
            }
            case SHORT -> {
                require(in, Short.BYTES, field);
                yield PropertyValue.of(in.readShort());
            }
            case INT -> {
                require(in, Integer.BYTES, field);
                yield PropertyValue.of(in.readInt());
            }
            case LONG -> {
                require(in, Long.BYTES, field);
                yield PropertyValue.of(in.readLong());
            }
            case FLOAT -> {
                require(in, Float.BYTES, field);
                yield PropertyValue.of(in.readFloat());
            }
            case DOUBLE -> {
                require(in, Double.BYTES, field);
                yield PropertyValue.of(in.readDouble());
            }
            case STRING -> PropertyValue.of(readString(in, field));
        };
    }

    public static void writeBoolean(ByteBuf out, boolean value) {
        out.writeByte(value ? 1 : 0);
    }

    public static boolean readBoolean(ByteBuf in) {
        return in.readByte() != 0;
    }

    /** Reads a length prefix and checks it could actually be satisfied. */
    private static int readLength(ByteBuf in, String field, int limit) {
        if (in.readableBytes() < Integer.BYTES) {
            throw new ProtocolException(field + ": frame ended before its length prefix");
        }
        int length = in.readInt();
        if (length < 0) {
            throw new ProtocolException(field + ": negative length " + length);
        }
        if (length > limit) {
            throw new ProtocolException(field + ": declares " + length
                    + " bytes but only " + limit + " are available");
        }
        return length;
    }

    /** Checks a frame has at least the bytes a fixed-width field needs. */
    public static void require(ByteBuf in, int bytes, String field) {
        if (in.readableBytes() < bytes) {
            throw new ProtocolException(field + ": frame ended early, needed " + bytes
                    + " more bytes but " + in.readableBytes() + " remain");
        }
    }
}
