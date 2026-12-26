package com.relaymq.amqp.message;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.transport.AmqpError;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The transaction types, on their own.
 *
 * <p>A declare and a discharge arrive as the body of a message rather than as performatives, so
 * they are read from a decoded {@link AmqpMessage} and not from a frame. That is the part worth
 * testing here: everything that goes wrong in a transaction over AMQP goes wrong because one side
 * read a body it was not expecting.
 */
class TransactionsTest {

    private static AmqpMessage bodyOf(Object value) {
        return new AmqpMessage(null, null, null, null, null,
                List.of(new Described(ULong.of(AmqpMessage.AMQP_VALUE_CODE), value)), null);
    }

    /** Round trips through the wire, which is the only form a broker ever sees. */
    private static AmqpMessage throughTheWire(AmqpMessage message) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            message.encode(buffer);
            return AmqpMessage.decode(buffer);
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a declare with no global id reads as a local declare")
    void localDeclare() {
        AmqpMessage message = throughTheWire(
                bodyOf(new Described(ULong.of(Transactions.DECLARE_CODE), List.of())));

        Transactions.Declare declare =
                assertInstanceOf(Transactions.Declare.class, Transactions.readRequest(message));
        assertNull(declare.globalId(), "a local declare names no distributed transaction");
    }

    @Test
    @DisplayName("a declare carrying a global id keeps it, so a broker can refuse it by name")
    void globalDeclare() {
        AmqpMessage message = throughTheWire(bodyOf(new Described(
                ULong.of(Transactions.DECLARE_CODE),
                List.of(Binary.of((byte) 0xDE, (byte) 0xAD)))));

        Transactions.Declare declare =
                assertInstanceOf(Transactions.Declare.class, Transactions.readRequest(message));
        assertArrayEquals(new byte[] {(byte) 0xDE, (byte) 0xAD}, declare.globalId().bytes());
    }

    @Test
    @DisplayName("a discharge carries the transaction and whether it failed")
    void discharge() {
        Binary txnId = Transactions.txnId(7);
        for (boolean fail : new boolean[] {true, false}) {
            AmqpMessage message = throughTheWire(bodyOf(new Described(
                    ULong.of(Transactions.DISCHARGE_CODE), List.of(txnId, fail))));

            Transactions.Discharge read =
                    assertInstanceOf(Transactions.Discharge.class, Transactions.readRequest(message));
            assertEquals(txnId, read.txnId());
            assertEquals(fail, read.isFail());
        }
    }

    @Test
    @DisplayName("a discharge that omits the fail flag is a commit")
    void dischargeDefaultsToCommitting() {
        AmqpMessage message = throughTheWire(bodyOf(new Described(
                ULong.of(Transactions.DISCHARGE_CODE), List.of(Transactions.txnId(1)))));

        Transactions.Discharge read =
                assertInstanceOf(Transactions.Discharge.class, Transactions.readRequest(message));
        // The field is optional and defaults to false. Guessing the other way would roll back
        // transactions a client believed it had committed.
        assertEquals(false, read.isFail());
    }

    @Test
    @DisplayName("a discharge naming no transaction is refused rather than read as null")
    void dischargeMustNameATransaction() {
        AmqpMessage message = throughTheWire(bodyOf(new Described(
                ULong.of(Transactions.DISCHARGE_CODE), Arrays.asList(null, false))));

        assertThrows(AmqpDecodeException.class, () -> Transactions.readRequest(message));
    }

    @Test
    @DisplayName("a body that is not a declare or a discharge is refused, with its descriptor named")
    void otherBodiesAreRefused() {
        AmqpMessage notARequest = throughTheWire(bodyOf(
                new Described(ULong.of(DeliveryState.ACCEPTED_CODE), List.of())));
        AmqpDecodeException refused =
                assertThrows(AmqpDecodeException.class, () -> Transactions.readRequest(notARequest));
        assertTrue(refused.getMessage().contains("36") || refused.getMessage().contains("0x24"),
                "the refusal should say what arrived instead: " + refused.getMessage());

        AmqpMessage plainText = throughTheWire(AmqpMessage.ofData("hello".getBytes()));
        assertThrows(AmqpDecodeException.class, () -> Transactions.readRequest(plainText));

        AmqpMessage empty = throughTheWire(new AmqpMessage(null, null, null, null, null, null, null));
        assertThrows(AmqpDecodeException.class, () -> Transactions.readRequest(empty));
    }

    @Test
    @DisplayName("a declared outcome round trips as descriptor 0x33 with the id intact")
    void declaredRoundTrips() {
        Binary txnId = Transactions.txnId(42);
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, Transactions.declared(txnId));
            // The descriptor is asserted on the wire, not only after a round trip: a codec that
            // writes the wrong constructor still reads its own output back.
            assertEquals(AmqpCodec.DESCRIBED, buffer.getByte(0) & 0xFF);

            Described read = assertInstanceOf(Described.class, AmqpCodec.read(buffer));
            assertEquals(Transactions.DECLARED_CODE, read.code());
            assertEquals(txnId, ((List<?>) read.value()).get(0));
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a transactional state round trips, with and without an outcome")
    void transactionalStateRoundTrips() {
        Binary txnId = Transactions.txnId(3);
        for (Object outcome : Arrays.asList(null, DeliveryState.ACCEPTED,
                DeliveryState.rejected(AmqpError.of(AmqpError.INTERNAL_ERROR, "no")))) {
            ByteBuf buffer = Unpooled.buffer();
            try {
                AmqpCodec.write(buffer, Transactions.transactionalState(txnId, outcome));
                Object read = AmqpCodec.read(buffer);

                assertEquals(Transactions.TRANSACTIONAL_STATE_CODE,
                        assertInstanceOf(Described.class, read).code());
                assertEquals(txnId, Transactions.txnIdOf(read),
                        "the transaction id must survive the wire: it is how work is attributed");
                if (outcome == null) {
                    // A transactional state with no outcome is a transfer joining a transaction,
                    // which says nothing yet about how the delivery ended.
                    assertNull(Transactions.unwrap(read));
                } else {
                    assertEquals(((Described) outcome).code(),
                            ((Described) Transactions.unwrap(read)).code());
                }
            } finally {
                buffer.release();
            }
        }
    }

    @Test
    @DisplayName("reading a transaction id off something that is not transactional gives nothing")
    void txnIdOfOrdinaryStates() {
        assertNull(Transactions.txnIdOf(null));
        assertNull(Transactions.txnIdOf(DeliveryState.ACCEPTED));
        assertNull(Transactions.txnIdOf(DeliveryState.RELEASED));
        assertNull(Transactions.txnIdOf(Symbol.of("something-else")));
        assertNull(Transactions.txnIdOf("a string"));
    }

    @Test
    @DisplayName("unwrapping leaves an ordinary state exactly as it was")
    void unwrapIsIdentityOnOrdinaryStates() {
        assertEquals(DeliveryState.ACCEPTED, Transactions.unwrap(DeliveryState.ACCEPTED));
        assertEquals(DeliveryState.RELEASED, Transactions.unwrap(DeliveryState.RELEASED));
        assertNull(Transactions.unwrap(null));
    }

    @Test
    @DisplayName("an outcome reads the same whether or not a transaction wrapped it")
    void outcomesReadThroughATransaction() {
        Binary txnId = Transactions.txnId(9);

        assertTrue(DeliveryState.outcomeOf(
                Transactions.transactionalState(txnId, DeliveryState.ACCEPTED)).isAccepted(),
                "a transactional acceptance is still an acceptance");
        assertTrue(DeliveryState.outcomeOf(Transactions.transactionalState(txnId,
                DeliveryState.rejected(AmqpError.of(AmqpError.INTERNAL_ERROR, "no")))).isRejected());

        // A transfer joining a transaction carries no outcome. Read as released, which is what an
        // absent state has always meant, rather than mistaken for an acceptance.
        assertEquals(DeliveryState.RELEASED_CODE,
                DeliveryState.outcomeOf(Transactions.transactionalState(txnId, null)).code());
    }

    @Test
    @DisplayName("transaction ids are eight bytes, big endian, and distinct")
    void transactionIds() {
        assertArrayEquals(new byte[] {0, 0, 0, 0, 0, 0, 0, 1}, Transactions.txnId(1).bytes());
        assertArrayEquals(new byte[] {0, 0, 0, 0, 0, 0, 1, 0}, Transactions.txnId(256).bytes());
        assertNotEquals(Transactions.txnId(1), Transactions.txnId(2));
        // Value equality, because these are map keys on both sides of the wire.
        assertEquals(Transactions.txnId(1), Transactions.txnId(1));
        assertEquals(Transactions.txnId(1).hashCode(), Transactions.txnId(1).hashCode());
    }
}
