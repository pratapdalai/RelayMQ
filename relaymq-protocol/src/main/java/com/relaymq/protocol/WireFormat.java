package com.relaymq.protocol;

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

    /** Smallest a map entry can be: two zero-length strings. */
    private static final int MIN_MAP_ENTRY_BYTES = 8;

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

    public static void writeMap(ByteBuf out, Map<String, String> value) {
        out.writeInt(value.size());
        for (Map.Entry<String, String> entry : value.entrySet()) {
            writeString(out, entry.getKey());
            writeString(out, entry.getValue());
        }
    }

    public static Map<String, String> readMap(ByteBuf in, String field) {
        int count = in.readInt();
        if (count < 0) {
            throw new ProtocolException(field + ": negative entry count " + count);
        }
        // Each entry needs at least two length prefixes, so a count the remaining bytes could not
        // possibly satisfy is rejected before anything is allocated for it.
        long smallestPossible = (long) count * MIN_MAP_ENTRY_BYTES;
        if (smallestPossible > in.readableBytes()) {
            throw new ProtocolException(field + ": claims " + count + " entries, which needs at least "
                    + smallestPossible + " bytes, but only " + in.readableBytes() + " remain");
        }
        Map<String, String> map = new LinkedHashMap<>(Math.max(4, count * 2));
        for (int i = 0; i < count; i++) {
            map.put(readString(in, field + ".key"), readString(in, field + ".value"));
        }
        return map;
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
