package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import io.netty.buffer.ByteBuf;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Turns performatives into described lists and back.
 *
 * <h2>Two rules that between them are most of AMQP compatibility</h2>
 *
 * <p><strong>A shorter list is a legal list.</strong> Every field after the mandatory ones may be
 * left off entirely, and peers do: an {@code open} is routinely two fields long. So the decoder
 * reads by position and treats anything past the end as absent, rather than requiring the count the
 * specification's field table implies.
 *
 * <p><strong>A longer list is also a legal list.</strong> A newer peer may send fields this one has
 * never heard of, and the protocol is explicit that they are to be ignored rather than refused.
 * Decoding stops at the last field it knows and leaves the rest; the frame is not rejected.
 *
 * <p>Encoding trims trailing absent fields for the same reason it reads them: they carry nothing,
 * and the shortest legal encoding is the one least likely to meet a peer that mishandles it.
 */
public final class PerformativeCodec {

    private PerformativeCodec() {
    }

    // ------------------------------------------------------------------------------------------
    // Encoding
    // ------------------------------------------------------------------------------------------

    public static void write(ByteBuf out, Performative performative) {
        List<Object> fields = switch (performative) {
            case Performative.Open p -> List.of(
                    nullable(p.containerId()), nullable(p.hostname()), nullable(p.maxFrameSize()),
                    nullable(p.channelMax()), nullable(p.idleTimeOutMillis()),
                    symbolArray(p.outgoingLocales()), symbolArray(p.incomingLocales()),
                    symbolArray(p.offeredCapabilities()), symbolArray(p.desiredCapabilities()),
                    nullableMap(p.properties()));
            case Performative.Begin p -> List.of(
                    nullable(p.remoteChannel()), nullable(p.nextOutgoingId()),
                    nullable(p.incomingWindow()), nullable(p.outgoingWindow()),
                    nullable(p.handleMax()), symbolArray(p.offeredCapabilities()),
                    symbolArray(p.desiredCapabilities()), nullableMap(p.properties()));
            case Performative.Attach p -> List.of(
                    nullable(p.name()), nullable(p.handle()), nullable(p.role()),
                    nullable(p.sendSettleMode()), nullable(p.receiveSettleMode()),
                    terminus(p.source()), terminus(p.target()), nullableMap(p.unsettled()),
                    nullable(p.incompleteUnsettled()), nullable(p.initialDeliveryCount()),
                    nullable(p.maxMessageSize()), symbolArray(p.offeredCapabilities()),
                    symbolArray(p.desiredCapabilities()), nullableMap(p.properties()));
            case Performative.Flow p -> List.of(
                    nullable(p.nextIncomingId()), nullable(p.incomingWindow()),
                    nullable(p.nextOutgoingId()), nullable(p.outgoingWindow()),
                    nullable(p.handle()), nullable(p.deliveryCount()), nullable(p.linkCredit()),
                    nullable(p.available()), nullable(p.drain()), nullable(p.echo()),
                    nullableMap(p.properties()));
            case Performative.Transfer p -> List.of(
                    nullable(p.handle()), nullable(p.deliveryId()), nullable(p.deliveryTag()),
                    nullable(p.messageFormat()), nullable(p.settled()), nullable(p.more()),
                    nullable(p.receiveSettleMode()), nullable(p.state()), nullable(p.resume()),
                    nullable(p.aborted()), nullable(p.batchable()));
            case Performative.Disposition p -> List.of(
                    nullable(p.role()), nullable(p.first()), nullable(p.last()),
                    nullable(p.settled()), nullable(p.state()), nullable(p.batchable()));
            case Performative.Detach p -> List.of(
                    nullable(p.handle()), nullable(p.closed()), error(p.error()));
            case Performative.End p -> List.of(error(p.error()));
            case Performative.Close p -> List.of(error(p.error()));
        };
        out.writeByte(AmqpCodec.DESCRIBED);
        AmqpCodec.writeUlong(out, ULong.of(performative.descriptor()));
        AmqpCodec.writeList(out, trimTrailingNulls(fields));
    }

    /** Encodes a terminus as the described list its descriptor calls for. */
    public static Object terminus(Terminus terminus) {
        if (terminus == null) {
            return Absent.VALUE;
        }
        if (terminus.isCoordinator()) {
            // A coordinator is its own described type with a single field, not a target with seven.
            // Written back as one so that a client sees the coordinator it attached to rather than
            // a target that happens to carry a capability nobody has heard of.
            return new Described(ULong.of(Terminus.COORDINATOR_CODE), trimTrailingNulls(
                    List.of(symbolArray(terminus.coordinatorCapabilities()))));
        }
        List<Object> fields = terminus.isSource()
                ? List.of(nullable(terminus.address()), nullable(terminus.durable()),
                        nullable(terminus.expiryPolicy()), nullable(terminus.timeoutSeconds()),
                        nullable(terminus.dynamic()), nullableMap(terminus.dynamicNodeProperties()),
                        nullable(terminus.distributionMode()), nullableMap(terminus.filter()),
                        nullable(terminus.defaultOutcome()), symbolArray(terminus.outcomes()),
                        symbolArray(terminus.coordinatorCapabilities()))
                : List.of(nullable(terminus.address()), nullable(terminus.durable()),
                        nullable(terminus.expiryPolicy()), nullable(terminus.timeoutSeconds()),
                        nullable(terminus.dynamic()), nullableMap(terminus.dynamicNodeProperties()),
                        symbolArray(terminus.coordinatorCapabilities()));
        return new Described(ULong.of(terminus.descriptor()), trimTrailingNulls(fields));
    }

    public static Object error(AmqpError error) {
        if (error == null) {
            return Absent.VALUE;
        }
        return new Described(ULong.of(AmqpError.CODE), trimTrailingNulls(List.of(
                nullable(error.condition()), nullable(error.description()),
                nullableMap(error.info()))));
    }

    /**
     * Stands in for a field that was not sent.
     *
     * <p>Java's {@code List.of} refuses nulls, and every performative here is built with it because
     * an accidental null in the middle of a field list is a bug that encodes as a shifted frame.
     * So absence gets a value of its own on the way in, and becomes a real null on the way out.
     */
    private enum Absent {
        VALUE
    }

    private static Object nullable(Object value) {
        return value == null ? Absent.VALUE : value;
    }

    private static Object nullableMap(Map<?, ?> value) {
        return value == null || value.isEmpty() ? Absent.VALUE : value;
    }

    /**
     * Capabilities, locales and outcomes are arrays of symbols, not lists.
     *
     * <p>A single element is written as the bare symbol, which is the "multiple" shorthand, and
     * several as a genuine {@link AmqpCodec.SymbolArray}. Not as a list: a list in one of these
     * fields is refused by every proton-based client there is, which is most of them. See
     * {@link AmqpCodec.SymbolArray} for what that failure looks like from the outside.
     */
    private static Object symbolArray(List<Symbol> symbols) {
        if (symbols == null || symbols.isEmpty()) {
            return Absent.VALUE;
        }
        if (symbols.size() == 1) {
            return symbols.get(0);
        }
        return new AmqpCodec.SymbolArray(symbols);
    }

    private static List<Object> trimTrailingNulls(List<Object> fields) {
        int end = fields.size();
        while (end > 0 && fields.get(end - 1) == Absent.VALUE) {
            end--;
        }
        List<Object> trimmed = new ArrayList<>(end);
        for (int i = 0; i < end; i++) {
            Object value = fields.get(i);
            trimmed.add(value == Absent.VALUE ? null : value);
        }
        return trimmed;
    }

    // ------------------------------------------------------------------------------------------
    // Decoding
    // ------------------------------------------------------------------------------------------

    /** Reads one performative from the body of an AMQP frame. */
    public static Performative read(ByteBuf in) {
        Object value = AmqpCodec.read(in);
        if (!(value instanceof Described described)) {
            throw new AmqpDecodeException("a frame body must be a described type, not "
                    + (value == null ? "null" : value.getClass().getSimpleName()));
        }
        List<Object> f = asList(described.value(), "a performative");
        long code = described.code();
        if (code < 0) {
            throw new AmqpDecodeException("a performative must carry a numeric descriptor, not "
                    + described.descriptor());
        }
        return switch ((int) code) {
            case (int) Performative.Open.CODE -> new Performative.Open(
                    string(f, 0), string(f, 1), uint(f, 2), ushort(f, 3), uint(f, 4),
                    symbols(f, 5), symbols(f, 6), symbols(f, 7), symbols(f, 8), symbolMap(f, 9));
            case (int) Performative.Begin.CODE -> new Performative.Begin(
                    ushort(f, 0), uint(f, 1), uint(f, 2), uint(f, 3), uint(f, 4),
                    symbols(f, 5), symbols(f, 6), symbolMap(f, 7));
            case (int) Performative.Attach.CODE -> new Performative.Attach(
                    string(f, 0), uint(f, 1), bool(f, 2), ubyte(f, 3), ubyte(f, 4),
                    terminus(f, 5), terminus(f, 6), map(f, 7), bool(f, 8), uint(f, 9),
                    ulong(f, 10), symbols(f, 11), symbols(f, 12), symbolMap(f, 13));
            case (int) Performative.Flow.CODE -> new Performative.Flow(
                    uint(f, 0), uint(f, 1), uint(f, 2), uint(f, 3), uint(f, 4), uint(f, 5),
                    uint(f, 6), uint(f, 7), bool(f, 8), bool(f, 9), symbolMap(f, 10));
            case (int) Performative.Transfer.CODE -> new Performative.Transfer(
                    uint(f, 0), uint(f, 1), binary(f, 2), uint(f, 3), bool(f, 4), bool(f, 5),
                    ubyte(f, 6), at(f, 7), bool(f, 8), bool(f, 9), bool(f, 10));
            case (int) Performative.Disposition.CODE -> new Performative.Disposition(
                    bool(f, 0), uint(f, 1), uint(f, 2), bool(f, 3), at(f, 4), bool(f, 5));
            case (int) Performative.Detach.CODE -> new Performative.Detach(
                    uint(f, 0), bool(f, 1), error(f, 2));
            case (int) Performative.End.CODE -> new Performative.End(error(f, 0));
            case (int) Performative.Close.CODE -> new Performative.Close(error(f, 0));
            default -> throw new AmqpDecodeException(
                    String.format("unknown performative descriptor 0x%02X", code));
        };
    }

    public static AmqpError readError(Object value) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Described described) || described.code() != AmqpError.CODE) {
            throw new AmqpDecodeException("expected an error, got " + value);
        }
        List<Object> f = asList(described.value(), "an error");
        return new AmqpError(symbol(f, 0), string(f, 1), symbolMap(f, 2));
    }

    public static Terminus readTerminus(Object value) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Described described)) {
            throw new AmqpDecodeException("expected a source or target, got " + value);
        }
        long code = described.code();
        if (code == Terminus.COORDINATOR_CODE) {
            // Not a terminus at all, but it arrives where one belongs and must be read rather than
            // refused; see Terminus.COORDINATOR_CODE for why that distinction costs a connection.
            List<Object> coordinator = asList(described.value(), "a coordinator");
            return Terminus.coordinator(symbols(coordinator, 0));
        }
        if (code != Terminus.SOURCE_CODE && code != Terminus.TARGET_CODE) {
            throw new AmqpDecodeException(
                    String.format("expected a source or target, got descriptor 0x%02X", code));
        }
        boolean isSource = code == Terminus.SOURCE_CODE;
        List<Object> f = asList(described.value(), "a terminus");
        if (isSource) {
            return new Terminus(true, string(f, 0), uint(f, 1), symbol(f, 2), uint(f, 3),
                    bool(f, 4), symbolMap(f, 5), symbol(f, 6), symbolMap(f, 7), at(f, 8),
                    symbols(f, 9), symbols(f, 10));
        }
        return new Terminus(false, string(f, 0), uint(f, 1), symbol(f, 2), uint(f, 3),
                bool(f, 4), symbolMap(f, 5), null, null, null, null, symbols(f, 6));
    }

    // -- field readers. Each tolerates a list that stops before this position. ------------------

    private static Object at(List<Object> fields, int index) {
        return index < fields.size() ? fields.get(index) : null;
    }

    private static List<Object> asList(Object value, String what) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof List<?> list) {
            @SuppressWarnings("unchecked")
            List<Object> cast = (List<Object>) list;
            return cast;
        }
        throw new AmqpDecodeException(what + " must be a list, not " + value.getClass().getSimpleName());
    }

    private static String string(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case String s -> s;
            // A peer may send an address or an id as a symbol; taking its text is kinder than
            // refusing the frame, and loses nothing a caller here can use.
            case Symbol s -> s.value();
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be a string, got " + value.getClass().getSimpleName());
        };
    }

    private static Symbol symbol(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case Symbol s -> s;
            case String s -> Symbol.of(s);
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be a symbol, got " + value.getClass().getSimpleName());
        };
    }

    private static Boolean bool(List<Object> fields, int index) {
        Object value = at(fields, index);
        if (value == null) {
            return null;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        throw new AmqpDecodeException(
                "field " + index + " should be a boolean, got " + value.getClass().getSimpleName());
    }

    private static UInt uint(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case UInt u -> u;
            // Some peers encode a small window or credit as a signed int. Accepting it costs nothing
            // and refusing it would break them for no benefit.
            case Integer i when i >= 0 -> UInt.of(i);
            case Long l when l >= 0 && l <= 0xFFFFFFFFL -> UInt.of(l);
            case ULong u -> UInt.of(u.value());
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be a uint, got " + value.getClass().getSimpleName());
        };
    }

    private static ULong ulong(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case ULong u -> u;
            case UInt u -> ULong.of(u.longValue());
            case Long l when l >= 0 -> ULong.of(l);
            case Integer i when i >= 0 -> ULong.of(i);
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be a ulong, got " + value.getClass().getSimpleName());
        };
    }

    private static UShort ushort(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case UShort u -> u;
            case Integer i when i >= 0 && i <= 0xFFFF -> UShort.of(i);
            case UInt u when u.longValue() <= 0xFFFF -> UShort.of((int) u.longValue());
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be a ushort, got " + value.getClass().getSimpleName());
        };
    }

    private static UByte ubyte(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case UByte u -> u;
            case Integer i when i >= 0 && i <= 0xFF -> UByte.of(i);
            case UInt u when u.longValue() <= 0xFF -> UByte.of((int) u.longValue());
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be a ubyte, got " + value.getClass().getSimpleName());
        };
    }

    private static Binary binary(List<Object> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case Binary b -> b;
            default -> throw new AmqpDecodeException(
                    "field " + index + " should be binary, got " + value.getClass().getSimpleName());
        };
    }

    /**
     * Reads a field the specification types as an array of symbols.
     *
     * <p>Accepts all three forms peers use: an array, a list, or \u2014 for a single value \u2014 the bare
     * symbol. The last is the "multiple" shorthand and is by far the most common on the wire.
     */
    private static List<Symbol> symbols(List<Object> fields, int index) {
        Object value = at(fields, index);
        if (value == null) {
            return null;
        }
        if (value instanceof Symbol symbol) {
            return List.of(symbol);
        }
        if (value instanceof String text) {
            return List.of(Symbol.of(text));
        }
        if (value instanceof List<?> list) {
            List<Symbol> symbols = new ArrayList<>(list.size());
            for (Object element : list) {
                if (element instanceof Symbol symbol) {
                    symbols.add(symbol);
                } else if (element instanceof String text) {
                    symbols.add(Symbol.of(text));
                } else {
                    throw new AmqpDecodeException("field " + index
                            + " should hold symbols, got " + element);
                }
            }
            return List.copyOf(symbols);
        }
        throw new AmqpDecodeException("field " + index + " should be an array of symbols, got "
                + value.getClass().getSimpleName());
    }

    private static Map<Object, Object> map(List<Object> fields, int index) {
        Object value = at(fields, index);
        if (value == null) {
            return null;
        }
        if (value instanceof Map<?, ?> m) {
            @SuppressWarnings("unchecked")
            Map<Object, Object> cast = (Map<Object, Object>) m;
            return cast;
        }
        throw new AmqpDecodeException(
                "field " + index + " should be a map, got " + value.getClass().getSimpleName());
    }

    private static Map<Symbol, Object> symbolMap(List<Object> fields, int index) {
        Map<Object, Object> raw = map(fields, index);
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
            } else {
                throw new AmqpDecodeException("field " + index
                        + " is keyed by symbols, got a key of " + key);
            }
        }
        return keyed;
    }

    private static Terminus terminus(List<Object> fields, int index) {
        return readTerminus(at(fields, index));
    }

    private static AmqpError error(List<Object> fields, int index) {
        return readError(at(fields, index));
    }
}
