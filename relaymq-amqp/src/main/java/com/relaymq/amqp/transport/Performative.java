package com.relaymq.amqp.transport;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;

import java.util.List;
import java.util.Map;

/**
 * The nine frame bodies that drive an AMQP 1.0 connection.
 *
 * <p>Three nested scopes, each opened and closed by a pair: a <strong>connection</strong> by
 * {@code open} and {@code close}, a <strong>session</strong> within it by {@code begin} and
 * {@code end}, and a <strong>link</strong> within that by {@code attach} and {@code detach}. Messages
 * move along a link as {@code transfer}; {@code flow} is how a receiver says how many it will accept
 * and {@code disposition} how either end says what became of one.
 *
 * <p>Each is a described list on the wire, and every field after the mandatory ones may simply be
 * absent — a peer sends a shorter list. So each record here holds boxed types with {@code null} for
 * "not sent", and the decoder never confuses "absent" with "zero". That distinction is load-bearing:
 * {@code flow} with {@code link-credit} absent means something different from {@code flow} with
 * {@code link-credit} of nought.
 */
public sealed interface Performative {

    /** The descriptor code this performative is sent under. */
    long descriptor();

    /** Negotiates a connection. The first frame either peer sends after the protocol header. */
    record Open(
            String containerId,
            String hostname,
            UInt maxFrameSize,
            UShort channelMax,
            UInt idleTimeOutMillis,
            List<Symbol> outgoingLocales,
            List<Symbol> incomingLocales,
            List<Symbol> offeredCapabilities,
            List<Symbol> desiredCapabilities,
            Map<Symbol, Object> properties) implements Performative {

        public static final long CODE = 0x10L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /**
     * Opens a session on a channel.
     *
     * <p>{@code remoteChannel} is absent on the frame that begins a session and set on the frame
     * answering it, which is how the two ends agree on a pairing when both may have begun one at
     * once.
     */
    record Begin(
            UShort remoteChannel,
            UInt nextOutgoingId,
            UInt incomingWindow,
            UInt outgoingWindow,
            UInt handleMax,
            List<Symbol> offeredCapabilities,
            List<Symbol> desiredCapabilities,
            Map<Symbol, Object> properties) implements Performative {

        public static final long CODE = 0x11L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /**
     * Attaches a link to a node, which for this broker means a queue.
     *
     * <p>{@code role} is the field everything else hangs off: false means the peer sending it is the
     * <em>sender</em>, so its {@code target} names the queue to write to; true means it is the
     * receiver, so its {@code source} names the queue to read from.
     */
    record Attach(
            String name,
            UInt handle,
            Boolean role,
            UByte sendSettleMode,
            UByte receiveSettleMode,
            Terminus source,
            Terminus target,
            Map<Object, Object> unsettled,
            Boolean incompleteUnsettled,
            UInt initialDeliveryCount,
            ULong maxMessageSize,
            List<Symbol> offeredCapabilities,
            List<Symbol> desiredCapabilities,
            Map<Symbol, Object> properties) implements Performative {

        public static final long CODE = 0x12L;

        /** The role of the peer that sent this attach. */
        public boolean isReceiver() {
            return Boolean.TRUE.equals(role);
        }

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /**
     * Moves the session window on, and grants or withdraws credit on a link.
     *
     * <p>Credit is the whole of AMQP's flow control: a sender may send exactly as many transfers as
     * it has credit for and not one more. A {@code flow} with no {@code handle} concerns the session
     * only; one with a handle concerns that link.
     */
    record Flow(
            UInt nextIncomingId,
            UInt incomingWindow,
            UInt nextOutgoingId,
            UInt outgoingWindow,
            UInt handle,
            UInt deliveryCount,
            UInt linkCredit,
            UInt available,
            Boolean drain,
            Boolean echo,
            Map<Symbol, Object> properties) implements Performative {

        public static final long CODE = 0x13L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /**
     * Carries a message, or a piece of one.
     *
     * <p>A message larger than the negotiated frame size arrives as several transfers with
     * {@code more} set on all but the last, and only the first carries the delivery tag and id. A
     * transfer with {@code aborted} set says to throw away whatever has been accumulated: a sender
     * that changed its mind part-way, which must not be delivered to anybody.
     */
    record Transfer(
            UInt handle,
            UInt deliveryId,
            Binary deliveryTag,
            UInt messageFormat,
            Boolean settled,
            Boolean more,
            UByte receiveSettleMode,
            Object state,
            Boolean resume,
            Boolean aborted,
            Boolean batchable) implements Performative {

        public static final long CODE = 0x14L;

        public boolean hasMore() {
            return Boolean.TRUE.equals(more);
        }

        public boolean isAborted() {
            return Boolean.TRUE.equals(aborted);
        }

        public boolean isSettled() {
            return Boolean.TRUE.equals(settled);
        }

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /**
     * Says what became of one or more deliveries.
     *
     * <p>{@code first} and {@code last} are a range, so one frame can settle a thousand deliveries.
     * {@code settled} means the sender of this frame is done with them and will not refer to them
     * again.
     */
    record Disposition(
            Boolean role,
            UInt first,
            UInt last,
            Boolean settled,
            Object state,
            Boolean batchable) implements Performative {

        public static final long CODE = 0x15L;

        public boolean isSettled() {
            return Boolean.TRUE.equals(settled);
        }

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /** Detaches a link. {@code closed} distinguishes "going away" from "destroy the link". */
    record Detach(UInt handle, Boolean closed, AmqpError error) implements Performative {

        public static final long CODE = 0x16L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /** Ends a session. */
    record End(AmqpError error) implements Performative {

        public static final long CODE = 0x17L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }

    /** Closes a connection. An error here says why, and is the last thing a peer learns. */
    record Close(AmqpError error) implements Performative {

        public static final long CODE = 0x18L;

        @Override
        public long descriptor() {
            return CODE;
        }
    }
}
