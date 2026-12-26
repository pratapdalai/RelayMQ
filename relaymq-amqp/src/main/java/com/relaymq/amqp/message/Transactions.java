package com.relaymq.amqp.message;

import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.ULong;

import java.util.List;

/**
 * AMQP's transaction types: how a client declares one, discharges it, and marks work as part of it.
 *
 * <h2>Transactions arrive as messages, not as performatives</h2>
 *
 * <p>This is the part of AMQP that surprises people. There is no {@code begin-transaction} frame.
 * A client attaches an ordinary sender link whose target is a {@link
 * com.relaymq.amqp.transport.Terminus#COORDINATOR_CODE coordinator} rather than a queue, and then
 * <em>sends messages to it</em>: a message whose body is a {@link Declare} asks for a transaction,
 * and one whose body is a {@link Discharge} commits or rolls it back. The answer comes back as the
 * {@code disposition} for that message — a {@link #declared} outcome carrying the new transaction's
 * id, or an {@code accepted} for a discharge that worked.
 *
 * <p>Which means a broker gets transactions almost for free once it has links, credit and
 * dispositions: the coordinator is a link like any other, and the flow control that keeps a
 * producer from flooding the broker also keeps it from declaring a thousand transactions at once.
 *
 * <h2>How work joins a transaction</h2>
 *
 * <p>By the {@code state} field, not by the session. A {@code transfer} carrying a {@link
 * #transactionalState} is a put inside that transaction; a {@code disposition} carrying one is an
 * acknowledgement inside it. So a single link can have transactional and non-transactional work on
 * it at the same time, and the transaction id travels with each piece rather than being a mode the
 * connection is in. That is a better design than the native protocol's, where a transaction is a
 * number the session remembers.
 *
 * <h2>The transaction id</h2>
 *
 * <p>Opaque bytes, chosen by the broker. This one encodes the queue manager's own transaction
 * number big-endian, which makes it eight bytes a human can read in a trace. Nothing outside this
 * broker may depend on that: a client that parsed it would be relying on an encoding the
 * specification says is none of its business.
 */
public final class Transactions {

    /** {@code declare}: asks for a new transaction. */
    public static final long DECLARE_CODE = 0x31L;

    /** {@code discharge}: commits or rolls one back. */
    public static final long DISCHARGE_CODE = 0x32L;

    /** {@code declared}: the outcome carrying a new transaction's id. */
    public static final long DECLARED_CODE = 0x33L;

    /** {@code transactional-state}: marks a delivery as part of a transaction. */
    public static final long TRANSACTIONAL_STATE_CODE = 0x34L;

    /** The transaction id names nothing this broker knows about. */
    public static final Symbol UNKNOWN_ID = Symbol.of("amqp:transaction:unknown-id");

    /** The transaction was rolled back, whatever the client asked for. */
    public static final Symbol ROLLBACK = Symbol.of("amqp:transaction:rollback");

    /** The transaction was open too long. */
    public static final Symbol TIMEOUT = Symbol.of("amqp:transaction:timeout");

    /** What this broker offers on a coordinator: transactions within one session. */
    public static final Symbol LOCAL_TRANSACTIONS = Symbol.of("amqp:local-transactions");

    /** Several transactions open on one session at once. Not offered; see the README. */
    public static final Symbol MULTI_TXNS_PER_SESSION = Symbol.of("amqp:multi-txns-per-ssn");

    /** One transaction spanning several sessions. Not offered; see the README. */
    public static final Symbol MULTI_SESSIONS_PER_TXN = Symbol.of("amqp:multi-ssns-per-txn");

    private Transactions() {
    }

    /** What a client sent to the coordinator. */
    public sealed interface Request permits Declare, Discharge {
    }

    /**
     * Asks for a transaction.
     *
     * @param globalId a distributed transaction's identifier, for a two-phase commit this broker
     *                 does not take part in. Carried so that it can be refused by name rather than
     *                 ignored: a client that enlisted this broker in a global transaction and was
     *                 told nothing would believe its commit was coordinated.
     */
    public record Declare(Binary globalId) implements Request {
    }

    /**
     * Resolves a transaction.
     *
     * @param txnId the transaction, as {@link #declared} gave it
     * @param fail  true to roll back. Absent means commit, which is why this is a {@code Boolean}
     */
    public record Discharge(Binary txnId, Boolean fail) implements Request {

        public boolean isFail() {
            return Boolean.TRUE.equals(fail);
        }
    }

    /**
     * Reads the declare or discharge out of a message sent to a coordinator.
     *
     * @throws AmqpDecodeException if the body is not one of the two. Thrown rather than returning
     *                             null, because a coordinator link carries nothing else: a message
     *                             that is neither is a client that has mistaken the link for a queue
     */
    public static Request readRequest(AmqpMessage message) {
        List<Object> sections = message.bodySections();
        if (sections == null || sections.isEmpty()) {
            throw new AmqpDecodeException("a message to a coordinator carried no body; "
                    + "a declare or a discharge was expected");
        }
        Object body = sections.get(0);
        if (body instanceof Described value && value.code() == AmqpMessage.AMQP_VALUE_CODE) {
            body = value.value();
        }
        if (!(body instanceof Described request)) {
            throw new AmqpDecodeException("a message to a coordinator carried "
                    + (body == null ? "nothing" : body.getClass().getSimpleName())
                    + " where a declare or a discharge was expected");
        }
        List<?> fields = request.value() instanceof List<?> list ? list : List.of();
        long code = request.code();
        if (code == DECLARE_CODE) {
            return new Declare(binary(fields, 0));
        }
        if (code == DISCHARGE_CODE) {
            Binary txnId = binary(fields, 0);
            if (txnId == null) {
                throw new AmqpDecodeException("a discharge named no transaction");
            }
            return new Discharge(txnId, bool(fields, 1));
        }
        throw new AmqpDecodeException(String.format(
                "a message to a coordinator carried descriptor 0x%02X, which is neither a declare "
                        + "nor a discharge", code));
    }

    /** The outcome that hands a client the transaction it asked for. */
    public static Described declared(Binary txnId) {
        return new Described(ULong.of(DECLARED_CODE), List.of(txnId));
    }

    /**
     * Marks a delivery as part of a transaction.
     *
     * @param outcome what became of it, or null on a {@code transfer}, where the outcome is not yet
     *                known and the state says only which transaction the delivery belongs to
     */
    public static Described transactionalState(Binary txnId, Object outcome) {
        return new Described(ULong.of(TRANSACTIONAL_STATE_CODE),
                outcome == null ? List.of(txnId) : List.of(txnId, outcome));
    }

    /** The transaction a delivery state names, or null if it names none. */
    public static Binary txnIdOf(Object state) {
        if (!(state instanceof Described described)
                || described.code() != TRANSACTIONAL_STATE_CODE) {
            return null;
        }
        List<?> fields = described.value() instanceof List<?> list ? list : List.of();
        return binary(fields, 0);
    }

    /**
     * The outcome inside a transactional state, or the state itself if it is not one.
     *
     * <p>So a caller can read a state once and not care whether a transaction was involved.
     */
    public static Object unwrap(Object state) {
        if (!(state instanceof Described described)
                || described.code() != TRANSACTIONAL_STATE_CODE) {
            return state;
        }
        List<?> fields = described.value() instanceof List<?> list ? list : List.of();
        return fields.size() > 1 ? fields.get(1) : null;
    }

    /** Encodes a queue manager transaction number as a transaction id. */
    public static Binary txnId(long id) {
        return new Binary(new byte[]{
                (byte) (id >>> 56), (byte) (id >>> 48), (byte) (id >>> 40), (byte) (id >>> 32),
                (byte) (id >>> 24), (byte) (id >>> 16), (byte) (id >>> 8), (byte) id});
    }

    private static Binary binary(List<?> fields, int index) {
        if (index >= fields.size()) {
            return null;
        }
        Object value = fields.get(index);
        return switch (value) {
            case null -> null;
            case Binary binary -> binary;
            case byte[] bytes -> new Binary(bytes);
            default -> throw new AmqpDecodeException(
                    "field " + index + " of a transaction type should be binary, got "
                            + value.getClass().getSimpleName());
        };
    }

    private static Boolean bool(List<?> fields, int index) {
        if (index >= fields.size()) {
            return null;
        }
        Object value = fields.get(index);
        if (value == null || value instanceof Boolean) {
            return (Boolean) value;
        }
        throw new AmqpDecodeException("field " + index
                + " of a transaction type should be a boolean, got "
                + value.getClass().getSimpleName());
    }
}
