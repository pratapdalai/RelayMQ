package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.AmqpCodec;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.codec.AmqpDecodeException;
import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Performatives, and the two things a peer is allowed to do that break naive decoders: send fewer
 * fields than the specification lists, and send more.
 */
class PerformativeCodecTest {

    private static Performative roundTrip(Performative performative) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, performative);
            return PerformativeCodec.read(buffer);
        } finally {
            buffer.release();
        }
    }

    /** Encodes a described list by hand, as a peer choosing its own field count would. */
    private static Performative decodeFields(long descriptor, Object... fields) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, new Described(ULong.of(descriptor), List.of(fields)));
            return PerformativeCodec.read(buffer);
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("open round-trips with everything set")
    void openRoundTrips() {
        Performative.Open open = new Performative.Open("relaymq-broker", "mq.example",
                UInt.of(65536), UShort.of(1024), UInt.of(30000),
                List.of(Symbol.of("en-GB")), List.of(Symbol.of("en-US")),
                List.of(Symbol.of("ANONYMOUS-RELAY"), Symbol.of("DELAYED-DELIVERY")),
                List.of(Symbol.of("sole-connection-for-container")),
                Map.of(Symbol.of("product"), "RelayMQ"));
        Performative.Open read = (Performative.Open) roundTrip(open);
        assertEquals("relaymq-broker", read.containerId());
        assertEquals("mq.example", read.hostname());
        assertEquals(UInt.of(65536), read.maxFrameSize());
        assertEquals(UShort.of(1024), read.channelMax());
        assertEquals(UInt.of(30000), read.idleTimeOutMillis());
        assertEquals(List.of(Symbol.of("ANONYMOUS-RELAY"), Symbol.of("DELAYED-DELIVERY")),
                read.offeredCapabilities());
        assertEquals(Map.of(Symbol.of("product"), "RelayMQ"), read.properties());
    }

    @Test
    @DisplayName("an open carrying only a container id is legal and decodes")
    void shortListsAreLegal() {
        // What a real client sends more often than not.
        Performative.Open open = (Performative.Open) decodeFields(Performative.Open.CODE, "client-1");
        assertEquals("client-1", open.containerId());
        assertNull(open.hostname(), "an absent field must decode as absent, not as a default");
        assertNull(open.maxFrameSize());
        assertNull(open.properties());

        // And an utterly empty one, which a peer may send and whose container id is then null.
        Performative.Open empty = (Performative.Open) decodeFields(Performative.Open.CODE);
        assertNull(empty.containerId());
    }

    @Test
    @DisplayName("fields past the ones we know are ignored, not refused")
    void longListsAreIgnoredNotRefused() {
        // A newer peer adding a field on the end must not break this broker: the specification says
        // to ignore what you do not know, and a refusal here would make upgrades impossible.
        Performative.Close close = (Performative.Close) decodeFields(Performative.Close.CODE,
                PerformativeCodec.error(AmqpError.of(AmqpError.NOT_FOUND, "gone")),
                "a field from the future", 99);
        assertEquals(AmqpError.NOT_FOUND, close.error().condition());
        assertEquals("gone", close.error().description());
    }

    @Test
    @DisplayName("trailing absent fields are not written at all")
    void trailingAbsentFieldsAreTrimmed() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, new Performative.Close(null));
            // 0x00 descriptor, smallulong 0x18, then an empty list: six bytes in total.
            assertEquals(AmqpCodec.DESCRIBED, buffer.getUnsignedByte(0));
            assertEquals(AmqpCodec.SMALL_ULONG, buffer.getUnsignedByte(1));
            assertEquals(0x18, buffer.getUnsignedByte(2));
            assertEquals(AmqpCodec.LIST_0, buffer.getUnsignedByte(3));
            assertEquals(4, buffer.readableBytes());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("an attach carries its role, settlement modes and the queue it names")
    void attachRoundTrips() {
        Performative.Attach attach = new Performative.Attach("link-1", UInt.of(3), true,
                UByte.of(2), UByte.of(0), Terminus.of(true, "ORDERS"), Terminus.of(false, null),
                null, null, UInt.ZERO, ULong.of(1048576), null, null, null);
        Performative.Attach read = (Performative.Attach) roundTrip(attach);
        assertEquals("link-1", read.name());
        assertEquals(UInt.of(3), read.handle());
        assertTrue(read.isReceiver(), "role true means the peer is a receiver");
        assertEquals(UByte.of(2), read.sendSettleMode());
        assertEquals("ORDERS", read.source().address());
        assertTrue(read.source().isSource());
        assertFalse(read.target().isSource());
        assertEquals(ULong.of(1048576), read.maxMessageSize());
    }

    @Test
    @DisplayName("a sender's attach names its queue in the target")
    void senderAttachUsesTheTarget() {
        Performative.Attach attach = new Performative.Attach("s", UInt.ZERO, false, null, null,
                Terminus.of(true, null), Terminus.of(false, "ORDERS"), null, null, UInt.ZERO,
                null, null, null, null);
        Performative.Attach read = (Performative.Attach) roundTrip(attach);
        assertFalse(read.isReceiver());
        assertEquals("ORDERS", read.target().address());
    }

    @Test
    @DisplayName("flow carries credit, and absent credit is not zero credit")
    void flowDistinguishesAbsentCreditFromNone() {
        Performative.Flow granted = (Performative.Flow) roundTrip(new Performative.Flow(
                UInt.of(1), UInt.of(100), UInt.of(5), UInt.of(100), UInt.of(0), UInt.of(7),
                UInt.of(10), UInt.of(3), false, true, null));
        assertEquals(UInt.of(10), granted.linkCredit());
        assertEquals(UInt.of(7), granted.deliveryCount());
        assertEquals(true, granted.echo());

        // A session-level flow: no handle, so no link and no credit.
        Performative.Flow sessionOnly = (Performative.Flow) decodeFields(Performative.Flow.CODE,
                new UInt(1), new UInt(100), new UInt(5), new UInt(100));
        assertNull(sessionOnly.handle());
        assertNull(sessionOnly.linkCredit(), "absent credit must stay absent");
    }

    @Test
    @DisplayName("transfer carries its tag, and the flags that say the message is incomplete")
    void transferRoundTrips() {
        Performative.Transfer transfer = (Performative.Transfer) roundTrip(
                new Performative.Transfer(UInt.of(0), UInt.of(12), Binary.of((byte) 7, (byte) 8),
                        UInt.ZERO, false, true, null, null, null, null, null));
        assertEquals(UInt.of(12), transfer.deliveryId());
        assertEquals(Binary.of((byte) 7, (byte) 8), transfer.deliveryTag());
        assertTrue(transfer.hasMore());
        assertFalse(transfer.isAborted());
        assertFalse(transfer.isSettled());
    }

    @Test
    @DisplayName("disposition carries a range and a state")
    void dispositionRoundTrips() {
        Performative.Disposition disposition = (Performative.Disposition) roundTrip(
                new Performative.Disposition(true, UInt.of(4), UInt.of(9), true,
                        new Described(ULong.of(0x24), List.of()), null));
        assertEquals(UInt.of(4), disposition.first());
        assertEquals(UInt.of(9), disposition.last());
        assertTrue(disposition.isSettled());
        assertEquals(0x24, ((Described) disposition.state()).code());
    }

    @Test
    @DisplayName("capabilities arrive as an array, a list or a bare symbol")
    void capabilitiesTakeEveryShapePeersSend() {
        // One capability is usually sent bare, which is the shape the specification's "multiple"
        // shorthand allows and the one most clients produce.
        Performative.Open bare = (Performative.Open) decodeFields(Performative.Open.CODE,
                "c", "h", new UInt(512), new UShort((short) 1), new UInt(0),
                Symbol.of("en-GB"));
        assertEquals(List.of(Symbol.of("en-GB")), bare.outgoingLocales());

        // And several arrive as a list or an array.
        Performative.Open many = (Performative.Open) decodeFields(Performative.Open.CODE,
                "c", "h", new UInt(512), new UShort((short) 1), new UInt(0),
                List.of(Symbol.of("en-GB"), Symbol.of("fr")));
        assertEquals(List.of(Symbol.of("en-GB"), Symbol.of("fr")), many.outgoingLocales());
    }

    @Test
    @DisplayName("a window sent as a signed int is accepted rather than refused")
    void signedIntegersWhereAUintWasExpectedAreAccepted() {
        Performative.Begin begin = (Performative.Begin) decodeFields(Performative.Begin.CODE,
                new UShort((short) 0), 1, 2048, 2048);
        assertEquals(UInt.of(1), begin.nextOutgoingId());
        assertEquals(UInt.of(2048), begin.incomingWindow());
    }

    @Test
    @DisplayName("a frame body that is not a described type is refused")
    void nonDescribedBodiesAreRefused() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, List.of("not", "a", "performative"));
            AmqpDecodeException refused =
                    assertThrows(AmqpDecodeException.class, () -> PerformativeCodec.read(buffer));
            assertTrue(refused.getMessage().contains("described"), refused.getMessage());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("an unknown performative descriptor is refused with its code")
    void unknownPerformativesAreNamed() {
        AmqpDecodeException refused = assertThrows(AmqpDecodeException.class,
                () -> decodeFields(0x7FL, "whatever"));
        assertTrue(refused.getMessage().contains("0x7F"), refused.getMessage());
    }

    @Test
    @DisplayName("a field of the wrong type is refused by position")
    void wronglyTypedFieldsAreRefusedByPosition() {
        AmqpDecodeException refused = assertThrows(AmqpDecodeException.class,
                () -> decodeFields(Performative.Attach.CODE, "name", UInt.ZERO, "not-a-boolean"));
        assertTrue(refused.getMessage().contains("field 2"), refused.getMessage());
        assertTrue(refused.getMessage().contains("boolean"), refused.getMessage());
    }

    @Test
    @DisplayName("an error round-trips with its condition and description")
    void errorsRoundTrip() {
        Performative.Detach detach = (Performative.Detach) roundTrip(new Performative.Detach(
                UInt.of(2), true, AmqpError.of(AmqpError.UNAUTHORIZED_ACCESS, "no put on ORDERS")));
        assertEquals(AmqpError.UNAUTHORIZED_ACCESS, detach.error().condition());
        assertEquals("no put on ORDERS", detach.error().description());
        assertEquals(true, detach.closed());
    }

    @Test
    @DisplayName("a dynamic terminus survives the codec so it can be refused higher up")
    void dynamicTerminiAreCarried() {
        Performative.Attach attach = new Performative.Attach("l", UInt.ZERO, true,
                null, null,
                new Terminus(true, null, null, null, null, true, null, null, null, null, null, null),
                null, null, null, UInt.ZERO, null, null, null, null);
        Performative.Attach read = (Performative.Attach) roundTrip(attach);
        assertTrue(read.source().isDynamic());
        assertNull(read.source().address());
    }

    @Test
    @DisplayName("the supported outcomes are symbols, since a client matches on them")
    void outcomesAreSymbols() {
        Performative.Attach attach = new Performative.Attach("l", UInt.ZERO, true, null, null,
                new Terminus(true, "ORDERS", null, null, null, null, null, null, null, null,
                        com.relaymq.amqp.message.DeliveryState.supportedOutcomes(), null),
                null, null, null, UInt.ZERO, null, null, null, null);
        Performative.Attach read = (Performative.Attach) roundTrip(attach);
        assertEquals(4, read.source().outcomes().size());
        assertInstanceOf(Symbol.class, read.source().outcomes().get(0));
        assertEquals(Symbol.of("amqp:accepted:list"), read.source().outcomes().get(0));
    }
    @Test
    @DisplayName("a multiple field with several values is an array on the wire")
    void multipleFieldsAreArrays() {
        // A "multiple" field takes one bare value or an array, and nothing else. Clients built on
        // proton -- which is most of them -- refuse a list here outright, so this asserts the byte
        // and not just the round trip.
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, new Performative.Open("c", null, null, null, null,
                    null, null, List.of(Symbol.of("ANONYMOUS-RELAY"), Symbol.of("SHARED-SUBS")),
                    null, null));
            int arrayAt = indexOfByte(buffer, (byte) 0xF0);
            assertTrue(arrayAt > 0, "no array constructor anywhere in the frame");
            Performative.Open read = (Performative.Open) PerformativeCodec.read(buffer);
            assertEquals(List.of(Symbol.of("ANONYMOUS-RELAY"), Symbol.of("SHARED-SUBS")),
                    read.offeredCapabilities());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a link's outcomes survive being echoed back, as an array")
    void outcomesEchoAsAnArray() {
        // The shape a client sends on attach, and the one this broker sends straight back. Echoing
        // it as a list is what a real client rejected.
        Terminus source = new Terminus(true, "ORDERS", null, null, null, null, null, null, null,
                null, List.of(Symbol.of("amqp:accepted:list"), Symbol.of("amqp:rejected:list"),
                Symbol.of("amqp:released:list"), Symbol.of("amqp:modified:list")), null);
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, new Performative.Attach("link", UInt.ZERO,
                    Boolean.FALSE, null, null, source, Terminus.of(false, null), null, null,
                    UInt.ZERO, null, null, null, null));
            assertTrue(indexOfByte(buffer, (byte) 0xF0) > 0, "the outcomes should be an array");
            Performative.Attach read = (Performative.Attach) PerformativeCodec.read(buffer);
            assertEquals(4, read.source().outcomes().size());
            assertEquals(Symbol.of("amqp:modified:list"), read.source().outcomes().get(3));
        } finally {
            buffer.release();
        }
    }

    private static int indexOfByte(ByteBuf buffer, byte wanted) {
        for (int i = buffer.readerIndex(); i < buffer.writerIndex(); i++) {
            if (buffer.getByte(i) == wanted) {
                return i;
            }
        }
        return -1;
    }

    @Test
    @DisplayName("a transaction coordinator is read, not refused, so it can be refused by name")
    void coordinatorsAreRead() {
        // A coordinator is a different described type that arrives in the target field. A broker
        // without transactions still has to decode it: refusing the frame kills the connection with
        // amqp:decode-error, and the client reports a codec failure where the truth is a missing
        // feature.
        ByteBuf buffer = Unpooled.buffer();
        try {
            AmqpCodec.write(buffer, new Described(ULong.of(0x12L), java.util.Arrays.asList(
                    "txn-link", UInt.ZERO, Boolean.FALSE, null, null, null,
                    new Described(ULong.of(Terminus.COORDINATOR_CODE),
                            List.of(Symbol.of("amqp:local-transactions"))))));
            Performative.Attach attach = (Performative.Attach) PerformativeCodec.read(buffer);
            assertTrue(attach.target().isCoordinator());
            assertNull(attach.target().address(), "a coordinator names no queue");
            assertTrue(attach.target().capabilities().contains(Symbol.of("amqp:local-transactions")),
                    "the coordinator's own capabilities should survive");
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a coordinator is written back as a coordinator, not as a target wearing a label")
    void coordinatorsAreWritten() {
        // This broker marks a coordinator by putting amqp:coordinator first in a Terminus's
        // capabilities, which is its own invention and means nothing on the wire. So what matters
        // is the bytes: descriptor 0x30, and the marker gone. A round trip proves neither, because
        // this codec would read its own mistake back perfectly.
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, new Performative.Attach(
                    "txn-link", UInt.ZERO, Boolean.TRUE, UByte.of(0), UByte.of(0),
                    Terminus.of(true, null),
                    Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS)),
                    null, null, null, null, null, null, null));

            Described frame = (Described) AmqpCodec.read(buffer);
            Described target = (Described) ((List<?>) frame.value()).get(6);
            assertEquals(Terminus.COORDINATOR_CODE, target.code(),
                    "a coordinator is its own described type, not a target");

            List<?> fields = (List<?>) target.value();
            assertEquals(1, fields.size(), "a coordinator has exactly one field: its capabilities");
            assertEquals(Transactions.LOCAL_TRANSACTIONS, fields.get(0),
                    "one capability is written bare, and the amqp:coordinator marker this broker "
                            + "uses internally must not leak onto the wire");
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a coordinator survives a round trip as a coordinator")
    void coordinatorsRoundTrip() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, new Performative.Attach(
                    "txn-link", UInt.ZERO, Boolean.TRUE, UByte.of(0), UByte.of(0),
                    Terminus.of(true, null),
                    Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS,
                            Transactions.MULTI_TXNS_PER_SESSION)),
                    null, null, null, null, null, null, null));
            Performative.Attach read = (Performative.Attach) PerformativeCodec.read(buffer);

            assertTrue(read.target().isCoordinator());
            assertEquals(List.of(Transactions.LOCAL_TRANSACTIONS,
                            Transactions.MULTI_TXNS_PER_SESSION),
                    read.target().coordinatorCapabilities(),
                    "several capabilities go out as an array and come back in order");
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a coordinator with no capabilities is still a coordinator")
    void bareCoordinators() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            PerformativeCodec.write(buffer, new Performative.Attach(
                    "txn-link", UInt.ZERO, Boolean.TRUE, UByte.of(0), UByte.of(0),
                    Terminus.of(true, null), Terminus.coordinator(List.of()),
                    null, null, null, null, null, null, null));
            Performative.Attach read = (Performative.Attach) PerformativeCodec.read(buffer);

            assertTrue(read.target().isCoordinator(),
                    "a client that asks for a transaction without naming a capability still wants "
                            + "a coordinator");
            assertTrue(read.target().coordinatorCapabilities().isEmpty());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("an ordinary target is not mistaken for a coordinator")
    void ordinaryTargetsAreNotCoordinators() {
        assertFalse(Terminus.of(false, "ORDERS").isCoordinator());
        assertFalse(Terminus.of(true, "ORDERS").isCoordinator());
    }

}
