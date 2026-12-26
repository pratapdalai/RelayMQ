package com.relaymq.amqp.codec;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Reads and writes AMQP 1.0's primitive type system.
 *
 * <h2>The shape of an encoding</h2>
 *
 * <p>Every value is a one-byte <em>constructor</em> followed by however many bytes that constructor
 * implies. The top nibble says how wide the value is — {@code 0x4n} is empty, {@code 0x5n} one byte,
 * {@code 0x6n} two, {@code 0x7n} four, {@code 0x8n} eight, {@code 0x9n} sixteen, {@code 0xAn} and
 * {@code 0xBn} are variable with a one- and four-byte length, {@code 0xCn}/{@code 0xDn} compound,
 * {@code 0xEn}/{@code 0xFn} arrays. So a decoder can skip a value it does not understand purely from
 * its constructor, which is what lets the protocol carry fields a peer has never heard of.
 *
 * <p>Several types have more than one encoding: {@code 0x43} is a {@code uint} of zero in one byte,
 * {@code 0x52} a {@code uint} that fits in one byte, {@code 0x70} the full four. A writer may choose
 * any of them; a reader must accept all of them. Most interoperability failures in AMQP are a reader
 * that only accepts what its own writer produces, so the decoder here takes every form the spec
 * defines and the encoder uses the small forms, which is what real clients send.
 *
 * <h2>Java representation</h2>
 *
 * <p>Signed numbers, {@code String}, {@code UUID}, {@code List} and {@code Map} map to their obvious
 * Java counterparts. The types Java has no counterpart for get one: {@link Symbol}, {@link Binary},
 * {@link UByte}, {@link UShort}, {@link UInt}, {@link ULong} and {@link Described}. Nothing is
 * decoded into a type that loses which AMQP type it was, because this broker has to re-encode
 * application properties it did not write and hand them to a client that did not send them.
 */
public final class AmqpCodec {

    // Fixed width, zero bytes of value.
    public static final int NULL = 0x40;
    public static final int BOOLEAN_TRUE = 0x41;
    public static final int BOOLEAN_FALSE = 0x42;
    public static final int UINT_0 = 0x43;
    public static final int ULONG_0 = 0x44;
    public static final int LIST_0 = 0x45;

    // One byte of value.
    public static final int BOOLEAN = 0x56;
    public static final int UBYTE = 0x50;
    public static final int BYTE = 0x51;
    public static final int SMALL_UINT = 0x52;
    public static final int SMALL_ULONG = 0x53;
    public static final int SMALL_INT = 0x54;
    public static final int SMALL_LONG = 0x55;

    // Two bytes.
    public static final int USHORT = 0x60;
    public static final int SHORT = 0x61;

    // Four bytes.
    public static final int UINT = 0x70;
    public static final int INT = 0x71;
    public static final int FLOAT = 0x72;
    public static final int CHAR = 0x73;
    public static final int DECIMAL32 = 0x74;

    // Eight bytes.
    public static final int ULONG = 0x80;
    public static final int LONG = 0x81;
    public static final int DOUBLE = 0x82;
    public static final int TIMESTAMP = 0x83;
    public static final int DECIMAL64 = 0x84;

    // Sixteen bytes.
    public static final int DECIMAL128 = 0x94;
    public static final int UUID_TYPE = 0x98;

    // Variable width.
    public static final int BINARY_8 = 0xA0;
    public static final int STRING_8 = 0xA1;
    public static final int SYMBOL_8 = 0xA3;
    public static final int BINARY_32 = 0xB0;
    public static final int STRING_32 = 0xB1;
    public static final int SYMBOL_32 = 0xB3;

    // Compound.
    public static final int LIST_8 = 0xC0;
    public static final int MAP_8 = 0xC1;
    public static final int LIST_32 = 0xD0;
    public static final int MAP_32 = 0xD1;
    public static final int ARRAY_8 = 0xE0;
    public static final int ARRAY_32 = 0xF0;

    public static final int DESCRIBED = 0x00;

    private AmqpCodec() {
    }

    // ------------------------------------------------------------------------------------------
    // Writing
    // ------------------------------------------------------------------------------------------

    /** Writes any value this codec knows how to represent. */
    public static void write(ByteBuf out, Object value) {
        switch (value) {
            case null -> out.writeByte(NULL);
            case Boolean b -> out.writeByte(b ? BOOLEAN_TRUE : BOOLEAN_FALSE);
            case UByte v -> {
                out.writeByte(UBYTE);
                out.writeByte(v.value());
            }
            case UShort v -> {
                out.writeByte(USHORT);
                out.writeShort(v.value());
            }
            case UInt v -> writeUint(out, v);
            case ULong v -> writeUlong(out, v);
            case Byte v -> {
                out.writeByte(BYTE);
                out.writeByte(v);
            }
            case Short v -> {
                out.writeByte(SHORT);
                out.writeShort(v);
            }
            case Integer v -> {
                if (v >= -128 && v <= 127) {
                    out.writeByte(SMALL_INT);
                    out.writeByte(v);
                } else {
                    out.writeByte(INT);
                    out.writeInt(v);
                }
            }
            case Long v -> {
                if (v >= -128 && v <= 127) {
                    out.writeByte(SMALL_LONG);
                    out.writeByte((int) (long) v);
                } else {
                    out.writeByte(LONG);
                    out.writeLong(v);
                }
            }
            case Float v -> {
                out.writeByte(FLOAT);
                out.writeFloat(v);
            }
            case Double v -> {
                out.writeByte(DOUBLE);
                out.writeDouble(v);
            }
            case Character v -> {
                out.writeByte(CHAR);
                out.writeInt(v);
            }
            case UUID v -> {
                out.writeByte(UUID_TYPE);
                out.writeLong(v.getMostSignificantBits());
                out.writeLong(v.getLeastSignificantBits());
            }
            case Binary v -> writeBinary(out, v.bytes());
            case byte[] v -> writeBinary(out, v);
            case String v -> writeString(out, v);
            case Symbol v -> writeSymbol(out, v);
            case SymbolArray v -> writeSymbolArray(out, v.symbols());
            case List<?> v -> writeList(out, v);
            case Map<?, ?> v -> writeMap(out, v);
            case Described v -> {
                out.writeByte(DESCRIBED);
                write(out, v.descriptor());
                write(out, v.value());
            }
            case Timestamp v -> {
                out.writeByte(TIMESTAMP);
                out.writeLong(v.millis());
            }
            default -> throw new IllegalArgumentException(
                    "no AMQP encoding for " + value.getClass().getName());
        }
    }

    /** An AMQP {@code timestamp}: milliseconds since the epoch, signed. */
    public record Timestamp(long millis) {
    }

    /**
     * An array of symbols, which is not the same thing as a list of them.
     *
     * <p>Several fields -- a link's {@code outcomes} and {@code capabilities}, a connection's
     * locales -- are declared {@code multiple} in the specification, which means one bare value or
     * an <em>array</em>. A list is neither. Proton, the AMQP implementation behind most of the
     * clients in the world, answers a list in one of those fields with {@code amqp:decode-error}
     * and "Incorrect type used", then hangs up -- and the frame reads perfectly well in a trace,
     * which is what makes the failure expensive to find.
     *
     * <p>So an array is a type here rather than a list that happens to be written as one. Symbols
     * only, because those are the only arrays this broker has reason to write: a general array
     * writer would need a rule for choosing one shared element constructor for arbitrary values,
     * and guessing is what produced this bug in the first place.
     */
    public record SymbolArray(List<Symbol> symbols) {

        public SymbolArray {
            symbols = List.copyOf(symbols);
        }

        public static SymbolArray of(Symbol... symbols) {
            return new SymbolArray(List.of(symbols));
        }
    }

    /**
     * Writes an array of symbols: one element constructor, then that many bare values.
     *
     * <p>The constructor is chosen for the <em>widest</em> element rather than per element, because
     * an array has exactly one. Choosing per element is how an array of a hundred short symbols and
     * one long one comes out unreadable.
     */
    public static void writeSymbolArray(ByteBuf out, List<Symbol> symbols) {
        boolean wide = symbols.stream().anyMatch(symbol -> symbol.value().length() > 255);
        out.writeByte(ARRAY_32);
        int sizeIndex = out.writerIndex();
        out.writeInt(0);
        out.writeInt(symbols.size());
        out.writeByte(wide ? SYMBOL_32 : SYMBOL_8);
        for (Symbol symbol : symbols) {
            byte[] bytes = symbol.value().getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            if (wide) {
                out.writeInt(bytes.length);
            } else {
                out.writeByte(bytes.length);
            }
            out.writeBytes(bytes);
        }
        // The size counts every byte after itself, the count field included.
        out.setInt(sizeIndex, out.writerIndex() - sizeIndex - Integer.BYTES);
    }

    public static void writeUint(ByteBuf out, UInt value) {
        long widened = value.longValue();
        if (widened == 0) {
            out.writeByte(UINT_0);
        } else if (widened <= 255) {
            out.writeByte(SMALL_UINT);
            out.writeByte((int) widened);
        } else {
            out.writeByte(UINT);
            out.writeInt(value.value());
        }
    }

    public static void writeUlong(ByteBuf out, ULong value) {
        long raw = value.value();
        if (raw == 0) {
            out.writeByte(ULONG_0);
        } else if (raw > 0 && raw <= 255) {
            out.writeByte(SMALL_ULONG);
            out.writeByte((int) raw);
        } else {
            out.writeByte(ULONG);
            out.writeLong(raw);
        }
    }

    public static void writeString(ByteBuf out, String value) {
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        if (utf8.length <= 255) {
            out.writeByte(STRING_8);
            out.writeByte(utf8.length);
        } else {
            out.writeByte(STRING_32);
            out.writeInt(utf8.length);
        }
        out.writeBytes(utf8);
    }

    public static void writeSymbol(ByteBuf out, Symbol value) {
        // ASCII by definition; anything outside it would not be a symbol.
        byte[] ascii = value.value().getBytes(StandardCharsets.US_ASCII);
        if (ascii.length <= 255) {
            out.writeByte(SYMBOL_8);
            out.writeByte(ascii.length);
        } else {
            out.writeByte(SYMBOL_32);
            out.writeInt(ascii.length);
        }
        out.writeBytes(ascii);
    }

    public static void writeBinary(ByteBuf out, byte[] value) {
        if (value.length <= 255) {
            out.writeByte(BINARY_8);
            out.writeByte(value.length);
        } else {
            out.writeByte(BINARY_32);
            out.writeInt(value.length);
        }
        out.writeBytes(value);
    }

    /**
     * Writes a list.
     *
     * <p>The size field counts the bytes after itself, including the count field, so it cannot be
     * known until the elements are written. The four-byte form is written first with a placeholder
     * and patched, rather than the elements being encoded twice into a scratch buffer.
     */
    public static void writeList(ByteBuf out, List<?> values) {
        if (values.isEmpty()) {
            out.writeByte(LIST_0);
            return;
        }
        out.writeByte(LIST_32);
        int sizeIndex = out.writerIndex();
        out.writeInt(0);
        out.writeInt(values.size());
        for (Object value : values) {
            write(out, value);
        }
        out.setInt(sizeIndex, out.writerIndex() - sizeIndex - Integer.BYTES);
    }

    public static void writeMap(ByteBuf out, Map<?, ?> values) {
        out.writeByte(MAP_32);
        int sizeIndex = out.writerIndex();
        out.writeInt(0);
        out.writeInt(values.size() * 2);
        for (Map.Entry<?, ?> entry : values.entrySet()) {
            write(out, entry.getKey());
            write(out, entry.getValue());
        }
        out.setInt(sizeIndex, out.writerIndex() - sizeIndex - Integer.BYTES);
    }

    // ------------------------------------------------------------------------------------------
    // Reading
    // ------------------------------------------------------------------------------------------

    /**
     * Reads one value.
     *
     * @throws AmqpDecodeException if the bytes are not a value this codec understands, or if a
     *                             declared length runs past the end of the buffer
     */
    public static Object read(ByteBuf in) {
        require(in, 1, "a type constructor");
        int constructor = in.readUnsignedByte();
        return readBody(in, constructor);
    }

    private static Object readBody(ByteBuf in, int constructor) {
        switch (constructor) {
            case NULL:
                return null;
            case BOOLEAN_TRUE:
                return Boolean.TRUE;
            case BOOLEAN_FALSE:
                return Boolean.FALSE;
            case BOOLEAN:
                require(in, 1, "a boolean");
                return in.readUnsignedByte() != 0;
            case UINT_0:
                return UInt.ZERO;
            case ULONG_0:
                return ULong.of(0);
            case LIST_0:
                return List.of();
            case UBYTE:
                require(in, 1, "a ubyte");
                return new UByte(in.readByte());
            case BYTE:
                require(in, 1, "a byte");
                return in.readByte();
            case SMALL_UINT:
                require(in, 1, "a smalluint");
                return UInt.of(in.readUnsignedByte());
            case SMALL_ULONG:
                require(in, 1, "a smallulong");
                return ULong.of(in.readUnsignedByte());
            case SMALL_INT:
                require(in, 1, "a smallint");
                return (int) in.readByte();
            case SMALL_LONG:
                require(in, 1, "a smalllong");
                return (long) in.readByte();
            case USHORT:
                require(in, 2, "a ushort");
                return new UShort(in.readShort());
            case SHORT:
                require(in, 2, "a short");
                return in.readShort();
            case UINT:
                require(in, 4, "a uint");
                return new UInt(in.readInt());
            case INT:
                require(in, 4, "an int");
                return in.readInt();
            case FLOAT:
                require(in, 4, "a float");
                return in.readFloat();
            case CHAR:
                require(in, 4, "a char");
                return (char) in.readInt();
            case ULONG:
                require(in, 8, "a ulong");
                return ULong.of(in.readLong());
            case LONG:
                require(in, 8, "a long");
                return in.readLong();
            case DOUBLE:
                require(in, 8, "a double");
                return in.readDouble();
            case TIMESTAMP:
                require(in, 8, "a timestamp");
                return new Timestamp(in.readLong());
            case DECIMAL32:
                return readOpaque(in, 4, "decimal32");
            case DECIMAL64:
                return readOpaque(in, 8, "decimal64");
            case DECIMAL128:
                return readOpaque(in, 16, "decimal128");
            case UUID_TYPE:
                require(in, 16, "a uuid");
                return new UUID(in.readLong(), in.readLong());
            case BINARY_8:
                return new Binary(readBytes(in, readSize8(in, "a binary")));
            case BINARY_32:
                return new Binary(readBytes(in, readSize32(in, "a binary")));
            case STRING_8:
                return new String(readBytes(in, readSize8(in, "a string")), StandardCharsets.UTF_8);
            case STRING_32:
                return new String(readBytes(in, readSize32(in, "a string")), StandardCharsets.UTF_8);
            case SYMBOL_8:
                return Symbol.of(new String(readBytes(in, readSize8(in, "a symbol")),
                        StandardCharsets.US_ASCII));
            case SYMBOL_32:
                return Symbol.of(new String(readBytes(in, readSize32(in, "a symbol")),
                        StandardCharsets.US_ASCII));
            case LIST_8:
                return readList(in, readSize8(in, "a list"), readCount8(in), Byte.BYTES);
            case LIST_32:
                return readList(in, readSize32(in, "a list"), readCount32(in), Integer.BYTES);
            case MAP_8:
                return readMap(in, readSize8(in, "a map"), readCount8(in), Byte.BYTES);
            case MAP_32:
                return readMap(in, readSize32(in, "a map"), readCount32(in), Integer.BYTES);
            case ARRAY_8:
                return readArray(in, readSize8(in, "an array"), readCount8(in), Byte.BYTES);
            case ARRAY_32:
                return readArray(in, readSize32(in, "an array"), readCount32(in), Integer.BYTES);
            case DESCRIBED: {
                Object descriptor = read(in);
                Object value = read(in);
                return new Described(descriptor, value);
            }
            default:
                throw new AmqpDecodeException(
                        String.format("unknown AMQP type constructor 0x%02X", constructor));
        }
    }

    /**
     * A decimal nobody here interprets, kept as its bytes.
     *
     * <p>Java has no IEEE 754 decimal type and this broker never looks inside one, but a message may
     * legitimately carry one in an application property. Refusing the frame would be worse than
     * carrying bytes through, and silently dropping it would be worse still.
     */
    public record Decimal(int width, byte[] bytes) {
    }

    private static Object readOpaque(ByteBuf in, int width, String what) {
        require(in, width, "a " + what);
        byte[] bytes = new byte[width];
        in.readBytes(bytes);
        return new Decimal(width, bytes);
    }

    private static List<Object> readList(ByteBuf in, int size, int count, int countWidth) {
        int end = endOf(in, size, countWidth, "a list");
        List<Object> values = new ArrayList<>(Math.min(count, 64));
        for (int i = 0; i < count; i++) {
            values.add(read(in));
        }
        if (in.readerIndex() > end) {
            throw new AmqpDecodeException("a list's elements ran past its declared size");
        }
        in.readerIndex(end);
        return values;
    }

    private static Map<Object, Object> readMap(ByteBuf in, int size, int count, int countWidth) {
        if (count % 2 != 0) {
            throw new AmqpDecodeException("a map declared " + count + " elements, which is odd");
        }
        int end = endOf(in, size, countWidth, "a map");
        // Insertion-ordered so that a map handed through this broker comes out as it went in.
        Map<Object, Object> values = new LinkedHashMap<>();
        for (int i = 0; i < count / 2; i++) {
            Object key = read(in);
            Object value = read(in);
            if (values.put(key, value) != null) {
                throw new AmqpDecodeException("a map repeated the key " + key);
            }
        }
        if (in.readerIndex() > end) {
            throw new AmqpDecodeException("a map's entries ran past its declared size");
        }
        in.readerIndex(end);
        return values;
    }

    /**
     * Reads an array: one constructor, then that many values of it.
     *
     * <p>Returned as a {@link List} rather than a Java array, because what callers do with it is
     * iterate. The element constructor is read once and applied to each element, which is the whole
     * difference between an array and a list.
     */
    private static List<Object> readArray(ByteBuf in, int size, int count, int countWidth) {
        int end = endOf(in, size, countWidth, "an array");
        if (count == 0) {
            in.readerIndex(end);
            return List.of();
        }
        require(in, 1, "an array's element constructor");
        int constructor = in.readUnsignedByte();
        List<Object> values = new ArrayList<>(Math.min(count, 64));
        if (constructor == DESCRIBED) {
            // An array of described types states the descriptor once, before the element
            // constructor, and every element shares it.
            Object descriptor = read(in);
            require(in, 1, "an array's element constructor");
            int elementConstructor = in.readUnsignedByte();
            for (int i = 0; i < count; i++) {
                values.add(new Described(descriptor, readBody(in, elementConstructor)));
            }
        } else {
            for (int i = 0; i < count; i++) {
                values.add(readBody(in, constructor));
            }
        }
        if (in.readerIndex() > end) {
            throw new AmqpDecodeException("an array's elements ran past its declared size");
        }
        in.readerIndex(end);
        return values;
    }

    /**
     * Where a compound's elements end.
     *
     * <p>Its declared size counts every byte after the size field, the count field included, so the
     * end is the size less the width of the count. That width comes from the <em>constructor</em> and
     * from nothing else: a {@code list32} whose size happens to fit in a byte still wrote four. An
     * earlier version of this method guessed the width from the values, which decoded such a list
     * three bytes short and would have mangled exactly the frames a thrifty encoder produces.
     */
    private static int endOf(ByteBuf in, int size, int countWidth, String what) {
        if (size < countWidth) {
            throw new AmqpDecodeException(what + " declared a size of " + size
                    + ", too small for its own count field");
        }
        int end = in.readerIndex() + size - countWidth;
        if (end > in.writerIndex()) {
            throw new AmqpDecodeException("truncated frame: " + what + " declared a size of " + size
                    + " but only " + in.readableBytes() + " byte(s) remain");
        }
        return end;
    }

    private static int readSize8(ByteBuf in, String what) {
        require(in, 1, what + "'s size");
        return in.readUnsignedByte();
    }

    private static int readSize32(ByteBuf in, String what) {
        require(in, 4, what + "'s size");
        int size = in.readInt();
        if (size < 0) {
            throw new AmqpDecodeException(what + " declared a negative size: " + size);
        }
        return size;
    }

    private static int readCount8(ByteBuf in) {
        require(in, 1, "a compound count");
        return in.readUnsignedByte();
    }

    private static int readCount32(ByteBuf in) {
        require(in, 4, "a compound count");
        int count = in.readInt();
        if (count < 0) {
            throw new AmqpDecodeException("a compound declared a negative count: " + count);
        }
        return count;
    }

    private static byte[] readBytes(ByteBuf in, int length) {
        require(in, length, "a value of " + length + " byte(s)");
        byte[] bytes = new byte[length];
        in.readBytes(bytes);
        return bytes;
    }

    /**
     * Checks a length against what is actually there, before anything is allocated for it.
     *
     * <p>Every one of these lengths is a number a peer chose. The native protocol learned this in
     * milestone 2 and the reasoning is unchanged: a declared length longer than the frame must be
     * refused rather than believed.
     */
    private static void require(ByteBuf in, int bytes, String what) {
        if (bytes < 0) {
            throw new AmqpDecodeException("negative length for " + what);
        }
        if (in.readableBytes() < bytes) {
            throw new AmqpDecodeException("truncated frame: " + what + " needs " + bytes
                    + " byte(s) but only " + in.readableBytes() + " remain");
        }
    }
}
