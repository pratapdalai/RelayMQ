package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.Terminus;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.qpid.proton.amqp.messaging.Accepted;
import org.apache.qpid.proton.amqp.messaging.Source;
import org.apache.qpid.proton.amqp.messaging.Target;
import org.apache.qpid.proton.amqp.transport.Attach;
import org.apache.qpid.proton.amqp.transport.ReceiverSettleMode;
import org.apache.qpid.proton.amqp.transport.Role;
import org.apache.qpid.proton.codec.AMQPDefinedTypes;
import org.apache.qpid.proton.codec.DecoderImpl;
import org.apache.qpid.proton.codec.EncoderImpl;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The attach's unsettled map, read and written by somebody else's codec.
 *
 * <h2>Why this test exists</h2>
 *
 * <p>Link recovery is the one part of this broker's AMQP implementation that no JMS client can
 * reach, because JMS has no link names, delivery tags or resume. So the usual proof -- run Apache
 * Qpid's client against the broker and let it disagree -- is not available, and the frames in
 * {@link AmqpLinkRecoveryTest} are built by the same person who wrote the code that reads them. A
 * misreading of the specification would sit in both halves and agree with itself.
 *
 * <p>Milestone 10 produced exactly that failure twice: a {@code multiple} field written as a list
 * round-tripped through this codec perfectly and was refused by every real peer. The map here has
 * the same shape of risk -- binary keys, described values -- so it is handed to Qpid Proton's own
 * encoder and decoder, which were written against the specification by people who have never seen
 * this broker.
 */
class AmqpUnsettledMapInteropTest {

    private static DecoderImpl decoder() {
        DecoderImpl decoder = new DecoderImpl();
        AMQPDefinedTypes.registerAllTypes(decoder, new EncoderImpl(decoder));
        return decoder;
    }

    private static Binary tag(String name) {
        return new Binary(name.getBytes(StandardCharsets.UTF_8));
    }

    private static org.apache.qpid.proton.amqp.Binary protonTag(String name) {
        return new org.apache.qpid.proton.amqp.Binary(name.getBytes(StandardCharsets.UTF_8));
    }

    /** Reads one of this broker's frames with Proton's decoder. */
    private static Object readWithProton(ByteBuf frame) {
        AmqpFraming.readHeader(frame);
        byte[] body = new byte[frame.readableBytes()];
        frame.getBytes(frame.readerIndex(), body);
        DecoderImpl decoder = decoder();
        decoder.setByteBuffer(ByteBuffer.wrap(body));
        return decoder.readObject();
    }

    @Test
    @DisplayName("Proton reads the unsettled map this broker reports on attach")
    void protonReadsOurUnsettledMap() {
        Map<Object, Object> unsettled = new LinkedHashMap<>();
        unsettled.put(tag("tag-one"), DeliveryState.ACCEPTED);
        unsettled.put(tag("tag-two"), DeliveryState.ACCEPTED);

        ByteBuf frame = Unpooled.buffer();
        try {
            int sizeIndex = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_AMQP, 0);
            PerformativeCodec.write(frame, new Performative.Attach(
                    "orders-producer", UInt.ZERO, Boolean.TRUE, UByte.of(0), UByte.of(1),
                    Terminus.of(true, null), Terminus.of(false, "ORDERS"),
                    unsettled, null, UInt.ZERO, null, null, null, null));
            AmqpFraming.endFrame(frame, sizeIndex);

            Attach attach = assertInstanceOf(Attach.class, readWithProton(frame),
                    "Proton has to recognise this as an attach at all");
            assertEquals("orders-producer", attach.getName());
            assertEquals(ReceiverSettleMode.SECOND, attach.getRcvSettleMode(),
                    "the settlement mode is what makes the map meaningful");

            Map<org.apache.qpid.proton.amqp.Binary, org.apache.qpid.proton.amqp.transport.DeliveryState>
                    read = attach.getUnsettled();
            assertNotNull(read, "an unsettled map written as anything else would arrive as null");
            assertEquals(2, read.size());
            assertInstanceOf(Accepted.class, read.get(protonTag("tag-one")),
                    "Proton must see an accepted outcome against the tag this broker holds");
            assertInstanceOf(Accepted.class, read.get(protonTag("tag-two")));
        } finally {
            frame.release();
        }
    }

    @Test
    @DisplayName("this broker reads the unsettled map Proton writes")
    void weReadProtonsUnsettledMap() {
        Attach attach = new Attach();
        attach.setName("orders-producer");
        attach.setHandle(org.apache.qpid.proton.amqp.UnsignedInteger.ZERO);
        attach.setRole(Role.SENDER);
        attach.setRcvSettleMode(ReceiverSettleMode.SECOND);
        attach.setSource(new Source());
        Target target = new Target();
        target.setAddress("ORDERS");
        attach.setTarget(target);
        Map<org.apache.qpid.proton.amqp.Binary,
                org.apache.qpid.proton.amqp.transport.DeliveryState> unsettled =
                new LinkedHashMap<>();
        unsettled.put(protonTag("tag-one"), Accepted.getInstance());
        attach.setUnsettled(unsettled);

        ByteBuffer buffer = ByteBuffer.allocate(4096);
        DecoderImpl decoder = new DecoderImpl();
        EncoderImpl encoder = new EncoderImpl(decoder);
        AMQPDefinedTypes.registerAllTypes(decoder, encoder);
        encoder.setByteBuffer(buffer);
        encoder.writeObject(attach);
        buffer.flip();

        ByteBuf frame = Unpooled.buffer();
        try {
            frame.writeBytes(buffer);
            Performative.Attach read = (Performative.Attach) PerformativeCodec.read(frame);

            assertEquals("orders-producer", read.name());
            assertEquals(1, read.receiveSettleMode().intValue());
            assertNotNull(read.unsettled(), "this is the half a resuming client actually sends");
            assertEquals(1, read.unsettled().size());
            assertTrue(read.unsettled().containsKey(tag("tag-one")),
                    "the tag has to come back out as a value-equal Binary, or the broker will "
                            + "look up a delivery it is holding and not find it: " + read.unsettled());
        } finally {
            frame.release();
        }
    }

    @Test
    @DisplayName("Proton reads a transfer resuming a delivery")
    void protonReadsOurResumedTransfer() {
        ByteBuf frame = Unpooled.buffer();
        try {
            int sizeIndex = AmqpFraming.beginFrame(frame, AmqpFraming.TYPE_AMQP, 0);
            PerformativeCodec.write(frame, new Performative.Transfer(
                    UInt.ZERO, UInt.of(7), tag("tag-one"), UInt.ZERO,
                    Boolean.FALSE, null, UByte.of(1), DeliveryState.ACCEPTED,
                    Boolean.TRUE, null, null));
            AmqpFraming.endFrame(frame, sizeIndex);

            org.apache.qpid.proton.amqp.transport.Transfer transfer = assertInstanceOf(
                    org.apache.qpid.proton.amqp.transport.Transfer.class, readWithProton(frame));
            assertEquals(protonTag("tag-one"), transfer.getDeliveryTag());
            assertTrue(transfer.getResume(), "the resume flag is the whole point of the frame");
            assertEquals(ReceiverSettleMode.SECOND, transfer.getRcvSettleMode());
            assertInstanceOf(Accepted.class, transfer.getState());
        } finally {
            frame.release();
        }
    }
}
