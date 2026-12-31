package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.codec.UByte;
import com.relaymq.amqp.codec.UInt;
import com.relaymq.amqp.codec.ULong;
import com.relaymq.amqp.codec.UShort;
import com.relaymq.amqp.message.AmqpMessage;
import com.relaymq.amqp.message.DeliveryState;
import com.relaymq.amqp.message.Transactions;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.PerformativeCodec;
import com.relaymq.amqp.transport.SaslPerformative;
import com.relaymq.amqp.transport.Terminus;
import com.relaymq.core.QueueManager;
import com.relaymq.server.replication.WriteConcern;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * A client of one AMQP connection and one session on it, which speaks in frames.
 *
 * <p>For what no client library would do, or not at a moment a test can choose: settle a delivery
 * long after its lease ran out, or go on sending down a link the broker has just closed. It has a
 * {@link ConnectionThread} of its own, so a test can have several and say which of them moves.
 */
final class FramePeer implements AmqpConnection.Output {

    final ConnectionThread thread = new ConnectionThread();
    final AmqpConnection connection;

    private final List<Performative> written = new ArrayList<>();
    private boolean closed;
    private long nextDeliveryId;

    /** Signs in as whoever {@code security} makes of the password, and begins a session. */
    FramePeer(QueueManager manager, SecurityConfig security, AmqpLinkRegistry links,
              String connectionId, String container) {
        this(manager, security, links, connectionId, container, WriteConcern.none());
    }

    /** The same of a broker whose answers wait for replicas. */
    FramePeer(QueueManager manager, SecurityConfig security, AmqpLinkRegistry links,
              String connectionId, String container, WriteConcern writeConcern) {
        connection = new AmqpConnection(manager, security, this, false, connectionId, links, thread,
                Runnable::run, writeConcern);
        connection.onProtocolHeader(AmqpFraming.SASL_PROTOCOL_HEADER);
        connection.onSaslPerformative(new SaslPerformative.Init(Symbol.of("PLAIN"),
                binary("\0" + container + "\0password"), null));
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        perform(new Performative.Open(container, null, UInt.of(65_536), UShort.of(16),
                null, null, null, null, null, null));
        perform(new Performative.Begin(null, UInt.ZERO, UInt.of(1024), UInt.of(1024),
                UInt.of(16), null, null, null));
    }

    static Binary binary(String text) {
        return new Binary(text.getBytes(StandardCharsets.UTF_8));
    }

    static Terminus from(String queue) {
        return Terminus.of(true, queue);
    }

    static Terminus to(String queue) {
        return Terminus.of(false, queue);
    }

    static Terminus topic(boolean source, String name, boolean durable) {
        return new Terminus(source, name, durable ? UInt.of(2) : null,
                durable ? Terminus.EXPIRY_NEVER : null, null, null, null, null, null, null, null,
                List.of(Symbol.of("topic")));
    }

    /** A source whose deliveries are kept for the link when it goes. */
    static Terminus kept(String queue) {
        return new Terminus(true, queue, null, Terminus.EXPIRY_NEVER, null,
                null, null, null, null, null, null, null);
    }

    // -- saying things -----------------------------------------------------------------------

    void perform(Performative performative) {
        connection.onPerformative(0, performative, Unpooled.EMPTY_BUFFER);
        thread.settle(connection);
    }

    /** Says it without waiting for what it is owed, which stays with {@link #thread}. */
    void performAhead(Performative performative) {
        connection.onPerformative(0, performative, Unpooled.EMPTY_BUFFER);
    }

    void receive(long handle, String name, Terminus source, int credit) {
        perform(new Performative.Attach(name, UInt.of(handle), Boolean.TRUE,
                UByte.of(0), UByte.of(0), source, Terminus.of(false, null),
                null, null, UInt.ZERO, null, null, null, null));
        credit(handle, 0, credit);
    }

    /** Lets the broker send {@code credit} more on a link that has had {@code soFar}. */
    void credit(long handle, long soFar, int credit) {
        perform(new Performative.Flow(null, UInt.of(1024), UInt.ZERO, UInt.of(1024),
                UInt.of(handle), UInt.of(soFar), UInt.of(credit), null, null, null, null));
    }

    void sendOn(long handle, String name, Terminus target, boolean settlesInTwoPhases) {
        perform(new Performative.Attach(name, UInt.of(handle), Boolean.FALSE,
                UByte.of(0), UByte.of(settlesInTwoPhases ? 1 : 0), Terminus.of(true, null), target,
                null, null, UInt.ZERO, null, null, null, null));
    }

    long send(long handle, String tag) {
        return send(handle, tag, null, null);
    }

    long send(long handle, String tag, Object state, Boolean settled) {
        ByteBuf payload = Unpooled.buffer();
        AmqpMessage.ofData(tag.getBytes(StandardCharsets.UTF_8)).encode(payload);
        return transfer(handle, tag, state, settled, payload);
    }

    /** Sends without waiting for the disk: what it is owed stays with {@link #thread}. */
    long sendAhead(long handle, String tag) {
        return sendAhead(handle, tag, null, null);
    }

    long sendAhead(long handle, String tag, Object state, Boolean settled) {
        ByteBuf payload = Unpooled.buffer();
        AmqpMessage.ofData(tag.getBytes(StandardCharsets.UTF_8)).encode(payload);
        return hand(handle, tag, state, settled, payload);
    }

    /** What a sender that settles in two phases says when it is finished with these. */
    void giveUp(long first, long last) {
        perform(new Performative.Disposition(Boolean.FALSE, UInt.of(first), UInt.of(last),
                Boolean.TRUE, null, null));
    }

    private long transfer(long handle, String tag, Object state, Boolean settled, ByteBuf payload) {
        long deliveryId = hand(handle, tag, state, settled, payload);
        thread.settle(connection);
        return deliveryId;
    }

    private long hand(long handle, String tag, Object state, Boolean settled, ByteBuf payload) {
        long deliveryId = nextDeliveryId++;
        try {
            connection.onPerformative(0, new Performative.Transfer(UInt.of(handle),
                    UInt.of(deliveryId), binary(tag), UInt.ZERO, settled, null, null, state,
                    null, null, null), payload);
        } finally {
            payload.release();
        }
        return deliveryId;
    }

    /** A verdict on what was received, asking the broker to settle and say so. */
    void answer(long first, long last, Object state) {
        perform(new Performative.Disposition(Boolean.TRUE, UInt.of(first), UInt.of(last),
                Boolean.FALSE, state, null));
    }

    void detach(long handle, boolean closing) {
        perform(new Performative.Detach(UInt.of(handle), closing, null));
    }

    /** Attaches a coordinator on this handle and declares a transaction. */
    Binary begin(long handle) {
        perform(new Performative.Attach("coordinator-" + handle, UInt.of(handle), Boolean.FALSE,
                UByte.of(0), UByte.of(0), Terminus.of(true, null),
                Terminus.coordinator(List.of(Transactions.LOCAL_TRANSACTIONS)),
                null, null, UInt.ZERO, null, null, null, null));
        coordinate(handle, new Described(ULong.of(Transactions.DECLARE_CODE), List.of()));
        thread.settle(connection);
        Described state = (Described) last(Performative.Disposition.class).state();
        return (Binary) ((List<?>) state.value()).get(0);
    }

    /** Commits, and returns what the broker said to that. */
    Object commit(long handle, Binary txnId) {
        return discharge(handle, txnId, false);
    }

    Object discharge(long handle, Binary txnId, boolean fail) {
        dischargeAhead(handle, txnId, fail);
        thread.settle(connection);
        return last(Performative.Disposition.class).state();
    }

    /** Ends the transaction without waiting to hear what came of it. */
    void dischargeAhead(long handle, Binary txnId, boolean fail) {
        coordinate(handle, new Described(ULong.of(Transactions.DISCHARGE_CODE),
                List.of(txnId, fail)));
    }

    private void coordinate(long handle, Described request) {
        ByteBuf payload = Unpooled.buffer();
        new AmqpMessage(null, null, null, null, null,
                List.of(new Described(ULong.of(AmqpMessage.AMQP_VALUE_CODE), request)), null)
                .encode(payload);
        hand(handle, "coordinate-" + nextDeliveryId, null, null, payload);
    }

    /** What the broker does by itself when a queue has something for this connection. */
    void wake(String queue) {
        connection.onQueueActivity(queue);
        thread.settle(connection);
    }

    void drop() {
        connection.onDisconnect();
        thread.drainQuietly(connection);
    }

    // -- hearing them ------------------------------------------------------------------------

    <T> List<T> all(Class<T> kind) {
        return written.stream().filter(kind::isInstance).map(kind::cast).toList();
    }

    <T> T last(Class<T> kind) {
        List<T> all = all(kind);
        if (all.isEmpty()) {
            throw new AssertionError("the broker sent no " + kind.getSimpleName());
        }
        return all.get(all.size() - 1);
    }

    /** How many messages it has been sent. */
    int received() {
        return all(Performative.Transfer.class).size();
    }

    /** The broker's answers to what this client settled, as "first-last outcome". */
    List<String> settled() {
        return all(Performative.Disposition.class).stream()
                .filter(said -> !Boolean.TRUE.equals(said.role()))
                .map(said -> said.first().longValue() + "-" + said.last().longValue() + " "
                        + name(said.state()))
                .toList();
    }

    /** The outcome, and for a rejection the reason as well. */
    static String name(Object state) {
        long code = DeliveryState.outcomeOf(state).code();
        if (code == DeliveryState.REJECTED_CODE) {
            Described error = (Described) ((List<?>) ((Described) state).value()).get(0);
            return "rejected " + ((List<?>) error.value()).get(0);
        }
        return code == DeliveryState.ACCEPTED_CODE ? "accepted"
                : code == DeliveryState.RELEASED_CODE ? "released" : "outcome " + code;
    }

    boolean isClosed() {
        return closed || !all(Performative.Close.class).isEmpty();
    }

    void forget() {
        written.clear();
    }

    // -- the connection's way out ------------------------------------------------------------

    @Override
    public ByteBufAllocator alloc() {
        return UnpooledByteBufAllocator.DEFAULT;
    }

    @Override
    public void write(ByteBuf frame) {
        try {
            if (frame.getByte(frame.readerIndex()) == 'A') {
                return;
            }
            AmqpFraming.Header header = AmqpFraming.readHeader(frame);
            if (header.type() == AmqpFraming.TYPE_AMQP && !header.isHeartbeat()) {
                written.add(PerformativeCodec.read(frame));
            }
        } finally {
            frame.release();
        }
    }

    @Override
    public void flush() {
    }

    @Override
    public void closeWhenFlushed() {
        closed = true;
    }

    @Override
    public void expectProtocolHeader() {
    }
}
