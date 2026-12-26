package com.relaymq.amqp.message;

import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.transport.AmqpError;

import java.util.List;
import java.util.Map;

/**
 * What became of a delivery: AMQP's outcomes, and how they map onto this broker.
 *
 * <table>
 *   <caption>Outcomes and what they mean here</caption>
 *   <tr><th>Outcome</th><th>Means</th><th>This broker</th></tr>
 *   <tr><td>{@code accepted}</td><td>handled</td><td>acknowledge</td></tr>
 *   <tr><td>{@code released}</td><td>not handled, no opinion</td><td>back on the queue, backout
 *       count untouched</td></tr>
 *   <tr><td>{@code rejected}</td><td>unprocessable</td><td>dead letter, or discard</td></tr>
 *   <tr><td>{@code modified}</td><td>not handled, with advice</td><td>backout count advanced</td>
 *       </tr>
 *   <tr><td>{@code transactional-state}</td><td>one of the above, inside a transaction</td>
 *       <td>unwrapped; the transaction decides when it takes effect. See {@link Transactions}</td>
 *       </tr>
 * </table>
 *
 * <p>{@code released} and {@code modified} are not the same thing and conflating them loses the
 * poison-message protection: a consumer that keeps releasing a message it cannot handle would loop
 * forever, where {@code modified} with {@code delivery-failed} is how it says "I tried", which is
 * what advances the count towards the dead letter queue.
 */
public final class DeliveryState {

    public static final long RECEIVED_CODE = 0x23L;
    public static final long ACCEPTED_CODE = 0x24L;
    public static final long REJECTED_CODE = 0x25L;
    public static final long RELEASED_CODE = 0x26L;
    public static final long MODIFIED_CODE = 0x27L;

    public static final Symbol DELIVERY_FAILED = Symbol.of("delivery-failed");
    public static final Symbol UNDELIVERABLE_HERE = Symbol.of("undeliverable-here");

    /** What the broker says about a delivery it has taken. */
    public static final Described ACCEPTED = new Described(ULong.of(ACCEPTED_CODE), List.of());
    public static final Described RELEASED = new Described(ULong.of(RELEASED_CODE), List.of());

    private DeliveryState() {
    }

    public static Described rejected(AmqpError error) {
        return new Described(ULong.of(REJECTED_CODE),
                error == null ? List.of() : List.of(describedError(error)));
    }

    private static Described describedError(AmqpError error) {
        return new Described(ULong.of(AmqpError.CODE),
                error.description() == null
                        ? List.of(error.condition())
                        : List.of(error.condition(), error.description()));
    }

    /** How a receiver asked for a delivery to be handled. */
    public record Outcome(long code, boolean deliveryFailed, boolean undeliverableHere) {

        public boolean isAccepted() {
            return code == ACCEPTED_CODE;
        }

        public boolean isRejected() {
            return code == REJECTED_CODE;
        }
    }

    /**
     * Reads the state off a {@code disposition}.
     *
     * <p>An unrecognised state is treated as {@code released}: the safe reading, because releasing a
     * message returns it for redelivery, where guessing {@code accepted} would throw it away on the
     * strength of a frame nobody here understood.
     */
    public static Outcome outcomeOf(Object state) {
        // A transactional state wraps the real outcome. Unwrapped here so that every caller reads
        // an outcome the same way whether a transaction was involved or not; which transaction it
        // belongs to is Transactions.txnIdOf's business, not this one's.
        Object unwrapped = Transactions.unwrap(state);
        if (!(unwrapped instanceof Described described)) {
            return new Outcome(RELEASED_CODE, false, false);
        }
        long code = described.code();
        if (code == MODIFIED_CODE) {
            List<?> fields = described.value() instanceof List<?> list ? list : List.of();
            boolean failed = fields.size() > 0 && Boolean.TRUE.equals(fields.get(0));
            boolean undeliverable = fields.size() > 1 && Boolean.TRUE.equals(fields.get(1));
            return new Outcome(code, failed, undeliverable);
        }
        if (code == ACCEPTED_CODE || code == REJECTED_CODE || code == RELEASED_CODE) {
            return new Outcome(code, code == REJECTED_CODE, false);
        }
        if (code == RECEIVED_CODE) {
            // Not an outcome at all: progress on a partial delivery. Nothing to do with it yet.
            return new Outcome(RECEIVED_CODE, false, false);
        }
        return new Outcome(RELEASED_CODE, false, false);
    }

    /** The outcomes this broker tells a client it supports, on the source of a receiver's link. */
    public static List<Symbol> supportedOutcomes() {
        return List.of(Symbol.of("amqp:accepted:list"), Symbol.of("amqp:rejected:list"),
                Symbol.of("amqp:released:list"), Symbol.of("amqp:modified:list"));
    }

    public static Described modified(boolean deliveryFailed, boolean undeliverableHere,
            Map<Symbol, Object> annotations) {
        return new Described(ULong.of(MODIFIED_CODE),
                List.of(deliveryFailed, undeliverableHere, annotations == null ? Map.of() : annotations));
    }
}
