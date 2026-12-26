package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.ULong;
import io.netty.buffer.ByteBuf;

import java.util.ArrayList;
import java.util.List;

/**
 * The SASL handshake, which runs before AMQP proper on its own protocol header.
 *
 * <p>The sequence is fixed: the client offers the SASL header, the server answers with the same
 * header and a {@code sasl-mechanisms} frame, the client picks one with {@code sasl-init}, and the
 * server ends it with {@code sasl-outcome}. On success both sides discard the SASL layer and start
 * again with the AMQP protocol header, which is why a connection sends two headers.
 *
 * <p>{@code sasl-challenge} and {@code sasl-response} exist for mechanisms that need more than one
 * round trip. PLAIN and ANONYMOUS do not, so this broker never sends a challenge \u2014 but it decodes a
 * response, because refusing to parse a frame is not the same as refusing to support a mechanism,
 * and the latter is what a client needs to be told.
 */
public sealed interface SaslPerformative {

    long descriptor();

    /** What the server will accept. Sent once, immediately after the SASL protocol header. */
    record Mechanisms(List<Symbol> serverMechanisms) implements SaslPerformative {

        public static final long CODE = 0x40L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /** The client's choice, with its credentials in {@code initialResponse} for PLAIN. */
    record Init(Symbol mechanism, Binary initialResponse, String hostname)
            implements SaslPerformative {

        public static final long CODE = 0x41L;

        @Override
        public long descriptor() {
            return CODE;
        }

        /** Deliberately does not print the response: it holds the password. */
        @Override
        public String toString() {
            return "Init[mechanism=" + mechanism + ", hostname=" + hostname
                    + ", initialResponse=" + (initialResponse == null ? "absent"
                            : initialResponse.length() + " byte(s), withheld") + "]";
        }
    }

    record Challenge(Binary challenge) implements SaslPerformative {

        public static final long CODE = 0x42L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    record Response(Binary response) implements SaslPerformative {

        public static final long CODE = 0x43L;

        @Override
        public long descriptor() {
            return CODE;
        }

        @Override
        public String toString() {
            return "Response[" + (response == null ? "absent"
                    : response.length() + " byte(s), withheld") + "]";
        }
    }

    /** How it ended. {@link #OK} and nothing else lets the connection proceed. */
    record Outcome(UByte code, Binary additionalData) implements SaslPerformative {

        public static final long CODE = 0x44L;

        public static final int OK = 0;
        public static final int AUTH_FAILED = 1;
        public static final int SYS = 2;
        public static final int SYS_PERM = 3;
        public static final int SYS_TEMP = 4;

        public static Outcome of(int code) {
            return new Outcome(UByte.of(code), null);
        }

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    // ------------------------------------------------------------------------------------------

    static void write(ByteBuf out, SaslPerformative performative) {
        List<Object> fields = new ArrayList<>();
        switch (performative) {
            case Mechanisms p -> {
                // The bare symbol when there is one, and a genuine array when there are several.
                // Not a list: proton answers a list in a "multiple" field with
                // "Incorrect type used" and drops the connection, and this is the very first frame
                // a client sees, so the whole broker looks unreachable. See AmqpCodec.SymbolArray.
                List<Symbol> mechanisms = p.serverMechanisms();
                fields.add(mechanisms.size() == 1
                        ? mechanisms.get(0)
                        : new AmqpCodec.SymbolArray(mechanisms));
            }
            case Init p -> {
                fields.add(p.mechanism());
                fields.add(p.initialResponse());
                fields.add(p.hostname());
            }
            case Challenge p -> fields.add(p.challenge());
            case Response p -> fields.add(p.response());
            case Outcome p -> {
                fields.add(p.code());
                fields.add(p.additionalData());
            }
        }
        while (!fields.isEmpty() && fields.get(fields.size() - 1) == null) {
            fields.remove(fields.size() - 1);
        }
        out.writeByte(AmqpCodec.DESCRIBED);
        AmqpCodec.writeUlong(out, ULong.of(performative.descriptor()));
        AmqpCodec.writeList(out, fields);
    }

    static SaslPerformative read(ByteBuf in) {
        Object value = AmqpCodec.read(in);
        if (!(value instanceof Described described)) {
            throw new AmqpDecodeException("a SASL frame body must be a described type");
        }
        List<?> f = described.value() instanceof List<?> list ? list : List.of();
        long code = described.code();
        return switch ((int) code) {
            case (int) Mechanisms.CODE -> new Mechanisms(symbols(f, 0));
            case (int) Init.CODE -> new Init(symbol(f, 0), binary(f, 1), string(f, 2));
            case (int) Challenge.CODE -> new Challenge(binary(f, 0));
            case (int) Response.CODE -> new Response(binary(f, 0));
            case (int) Outcome.CODE -> new Outcome(ubyte(f, 0), binary(f, 1));
            default -> throw new AmqpDecodeException(
                    String.format("unknown SASL performative descriptor 0x%02X", code));
        };
    }

    private static Object at(List<?> fields, int index) {
        return index < fields.size() ? fields.get(index) : null;
    }

    private static Symbol symbol(List<?> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case Symbol s -> s;
            case String s -> Symbol.of(s);
            default -> throw new AmqpDecodeException("SASL field " + index + " should be a symbol");
        };
    }

    private static List<Symbol> symbols(List<?> fields, int index) {
        Object value = at(fields, index);
        if (value == null) {
            return List.of();
        }
        if (value instanceof Symbol symbol) {
            return List.of(symbol);
        }
        if (value instanceof List<?> list) {
            List<Symbol> symbols = new ArrayList<>();
            for (Object element : list) {
                if (element instanceof Symbol symbol) {
                    symbols.add(symbol);
                } else if (element instanceof String text) {
                    symbols.add(Symbol.of(text));
                } else {
                    throw new AmqpDecodeException("a SASL mechanism list must hold symbols");
                }
            }
            return List.copyOf(symbols);
        }
        throw new AmqpDecodeException("SASL field " + index + " should be symbols");
    }

    private static Binary binary(List<?> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case Binary b -> b;
            default -> throw new AmqpDecodeException("SASL field " + index + " should be binary");
        };
    }

    private static String string(List<?> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case String s -> s;
            case Symbol s -> s.value();
            default -> throw new AmqpDecodeException("SASL field " + index + " should be a string");
        };
    }

    private static UByte ubyte(List<?> fields, int index) {
        Object value = at(fields, index);
        return switch (value) {
            case null -> null;
            case UByte u -> u;
            case Integer i -> UByte.of(i);
            default -> throw new AmqpDecodeException("SASL field " + index + " should be a ubyte");
        };
    }
}
