package com.relaymq.jms;

import com.relaymq.api.selector.Selector;
import com.relaymq.api.selector.SelectorException;
import jakarta.jms.InvalidSelectorException;

import com.relaymq.client.BrokerException;
import com.relaymq.client.ClientTransaction;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.RelayMqMessage;
import com.relaymq.client.SessionLostException;
import jakarta.jms.BytesMessage;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.MessageProducer;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.QueueReceiver;
import jakarta.jms.QueueSender;
import jakarta.jms.QueueSession;
import jakarta.jms.Session;
import jakarta.jms.StreamMessage;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TopicSubscriber;
import jakarta.jms.TransactionRolledBackException;

import java.io.Serializable;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * A JMS session over one RelayMQ connection.
 *
 * <h2>How acknowledgement maps onto the broker</h2>
 *
 * <p>RelayMQ leases a message to a consumer and expects an acknowledgement before the lease lapses,
 * so every JMS acknowledge mode becomes some policy for when to send that acknowledgement:
 *
 * <ul>
 *   <li>{@code AUTO_ACKNOWLEDGE} and {@code DUPS_OK_ACKNOWLEDGE} acknowledge as the message is
 *       handed to the application: on return from {@code receive}, or after {@code onMessage}
 *       returns normally. If {@code onMessage} throws, the message is not acknowledged and the
 *       broker redelivers it once the lease lapses, which is what the specification asks for.
 *   <li>{@code CLIENT_ACKNOWLEDGE} holds the leases until {@link Message#acknowledge()}, which
 *       acknowledges every message this session has delivered so far.
 *   <li>A transacted session registers each delivered message's acknowledgement with the open
 *       broker transaction as it is delivered, so {@link #commit()} makes the consumption durable
 *       and {@link #rollback()} returns the messages for redelivery.
 * </ul>
 *
 * <p>In every mode the lease is the limit: an application that holds a message past the queue's
 * visibility timeout will see it redelivered, and its late acknowledgement refused. That is the
 * broker's contract, not something this provider can paper over.
 *
 * <h2>What closing gives back</h2>
 *
 * <p>{@link #close()} releases whatever a non-transacted session still held: the messages go back
 * on their queues immediately rather than waiting out a visibility timeout, and neither of their
 * counts moves. A session closing is not a consumer reporting that a message is bad, and a
 * consumer pool that scales down should not spend its messages' tolerance for poison on the way
 * out. Two deliveries are deliberately left out of that:
 *
 * <ul>
 *   <li>A transacted session's, because the rollback above has already returned the same messages
 *       and has said why -- a rollback is a failure report, and advances the backout count.
 *   <li>One a listener threw on, which is the clearest failure report the JMS API has. Those are
 *       left to their leases, as they always have been, so that closing cannot quietly withdraw a
 *       failure the application has already reported.
 * </ul>
 *
 * <h2>Closing under a listener</h2>
 *
 * <p>Closing waits for a listener that is in {@code onMessage}, for some seconds and not for ever, and
 * not at all when it is that listener that is closing. Its message is then left with it, with the
 * transaction it is part of, or with whatever else {@link Message#acknowledge()} would cover. What
 * closing would have done with them is done when the last listener returns, and until then a listener
 * may still acknowledge, send and commit, unless it closed the session itself. Giving the message back
 * at once would have a second consumer do the work the first is in the middle of, and giving back the
 * ones before it would have the listener told that it had acknowledged them.
 *
 * <h2>When the connection was lost</h2>
 *
 * <p>The broker rolls a session's transaction back as its connection drops, and the client connects
 * again by itself. The next message then finds the transaction gone. The session goes on in a new one,
 * but what the application did in the old one is undone and it has not been told, so the next
 * {@link #commit()} is refused with a {@link TransactionRolledBackException} and everything since is
 * rolled back with it. Committing the part that is left would tell a listener that commits every so
 * many messages that all of them were done.
 *
 * <h2>Threading</h2>
 *
 * <p>The specification restricts a session to one thread at a time, and this class does not lift
 * that restriction; it guards its own state so that concurrent misuse fails cleanly rather than
 * corrupting the acknowledgement bookkeeping.
 */
final class RelayMqSession implements Session, QueueSession, jakarta.jms.TopicSession {

    private static final Logger LOG = System.getLogger(RelayMqSession.class.getName());

    private final RelayMqConnection connection;
    private final RelayMqClient client;
    private final boolean transacted;
    private final int acknowledgeMode;

    private final Object lock = new Object();

    /** Which message, whichever delivery of it. */
    private record MessageKey(String queue, long id) {
        static MessageKey of(RelayMqMessage wire) {
            return new MessageKey(wire.queue(), wire.id());
        }
    }

    /**
     * What has been delivered and not settled yet, in the order it was.
     *
     * <p>By message rather than by delivery. A message that comes again does so because its last lease
     * is over, and nothing can be said about that delivery any more. Empty for a transacted session,
     * whose transaction is what has the messages.
     */
    private final Map<MessageKey, RelayMqMessage> delivered = new LinkedHashMap<>();

    /**
     * Those of them a listener threw on, which {@link #close()} must not release.
     *
     * <p>A listener that throws is the clearest failure report the JMS API has, and the broker's
     * backout count is what bounds it. Those messages are left to their leases exactly as before,
     * so closing the session cannot turn a reported failure into a message nobody said anything
     * about. Kept beside {@code delivered} rather than removed from it, because
     * {@code Message.acknowledge()} on a CLIENT_ACKNOWLEDGE session acknowledges everything the
     * session delivered, and the specification does not carve out the ones a listener failed on.
     *
     * <p>For CLIENT_ACKNOWLEDGE alone. In the automatic modes nothing more can be said about a message
     * once its listener has thrown, so the session forgets it there and then.
     */
    private final Set<MessageKey> listenerFailures = new HashSet<>();

    /** A message whose listener has not returned. */
    private static final class Listening {
        final RelayMqMessage wire;

        /** Whether the listener closed the session itself, and so has no more use for it. */
        volatile boolean closedIt;

        Listening(RelayMqMessage wire) {
            this.wire = wire;
        }
    }

    /** The listeners at work, by the thread each is on. Changed under {@link #lock}. */
    private final Map<Thread, Listening> listening = new ConcurrentHashMap<>();
    private final List<RelayMqMessageConsumer> consumers = new ArrayList<>();

    private ClientTransaction transaction;

    /** Whether this transaction may no longer be committed, and the application has not been told. */
    private boolean workLost;
    private volatile boolean closed;

    /** Whether closing has come to its end, so that what is left is for the last listener to give back. */
    private boolean leftToListeners;

    RelayMqSession(RelayMqConnection connection, RelayMqClient client,
                  boolean transacted, int acknowledgeMode) {
        this.connection = connection;
        this.client = client;
        this.transacted = transacted;
        this.acknowledgeMode = transacted ? Session.SESSION_TRANSACTED : acknowledgeMode;
    }

    RelayMqConnection connection() {
        return connection;
    }

    RelayMqClient client() {
        return client;
    }

    void ensureOpen() throws JMSException {
        if (closed) {
            throw JmsSupport.illegalState("this session is closed");
        }
        connection.ensureOpen();
    }

    /**
     * The same, but not for a listener in the middle of a message when somebody else closes: what it
     * needs to finish that message is there until it returns, as the specification has it.
     */
    void ensureUsable() throws JMSException {
        Listening here = listening.get(Thread.currentThread());
        if (here != null && !here.closedIt) {
            connection.ensureConnected();
            return;
        }
        ensureOpen();
    }

    // ----------------------------------------------------------------------------------------
    // Transactions
    // ----------------------------------------------------------------------------------------

    @Override
    public boolean getTransacted() {
        return transacted;
    }

    @Override
    public int getAcknowledgeMode() {
        return acknowledgeMode;
    }

    /** The open broker transaction, started on first use so an idle session holds none. */
    ClientTransaction currentTransaction() throws JMSException {
        synchronized (lock) {
            ensureUsable();
            if (transaction == null) {
                transaction = JmsSupport.translating(client::beginTransaction);
            }
            return transaction;
        }
    }

    @Override
    public void commit() throws JMSException {
        synchronized (lock) {
            ensureUsable();
            requireTransacted("commit");
            if (workLost) {
                throw refuseToCommitTheRest();
            }
            if (transaction == null) {
                // Nothing was sent or consumed; an empty commit is still a valid one.
                return;
            }
            ClientTransaction open = transaction;
            transaction = null;
            JmsSupport.translating(open::commit);
        }
    }

    /** Rolls back what is left of the transaction, and says why. The next transaction is a whole one. */
    private JMSException refuseToCommitTheRest() {
        ClientTransaction rest = transaction;
        transaction = null;
        workLost = false;
        if (rest != null) {
            rest.close();
        }
        return new TransactionRolledBackException(
                "the connection to the broker was lost, or an answer from it was, in the middle of "
                        + "this transaction, so not all of it can be committed; all of it has been "
                        + "rolled back, and its messages will be delivered again",
                JmsSupport.CODE_SESSION_LOST);
    }

    @Override
    public void rollback() throws JMSException {
        synchronized (lock) {
            ensureUsable();
            requireTransacted("rollback");
            workLost = false; // Which is what is being asked for.
            if (transaction == null) {
                return;
            }
            ClientTransaction open = transaction;
            transaction = null;
            JmsSupport.translating(open::rollback);
        }
    }

    private void requireTransacted(String operation) throws JMSException {
        if (!transacted) {
            throw JmsSupport.illegalState(
                    "cannot " + operation + " a session that was not created as transacted");
        }
    }

    // ----------------------------------------------------------------------------------------
    // Acknowledgement bookkeeping
    // ----------------------------------------------------------------------------------------

    /**
     * Records a freshly delivered message and applies this session's acknowledge mode to it.
     *
     * <p>Called by a consumer with the message it is about to hand over. For an automatic mode the
     * acknowledgement goes out here, before the application sees the message, because the
     * specification treats a successful {@code receive} as the point of consumption.
     *
     * @return the failure, if this is what found the session's transaction gone with an earlier
     *         connection, and otherwise null. The message is part of a new one either way. The next
     *         commit says so by itself; this is for a listener's connection to report meanwhile.
     */
    JMSException onDelivered(RelayMqMessage wire) throws JMSException {
        synchronized (lock) {
            if (transacted) {
                return enlist(wire);
            }
            MessageKey key = MessageKey.of(wire);
            delivered.remove(key); // To the end of the line, not in its last delivery's place.
            delivered.put(key, wire);
            listenerFailures.remove(key);
            return null;
        }
    }

    /** Acknowledges a message in this session's transaction, or in a new one if that is gone. */
    private JMSException enlist(RelayMqMessage wire) throws JMSException {
        JMSException lost = null;
        if (transaction != null) {
            ClientTransaction open = transaction;
            try {
                JmsSupport.translating(() -> open.acknowledge(wire));
                return null;
            } catch (JMSException e) {
                if (!open.isResolved()) {
                    // This message's trouble, and the transaction is still there with its work. But
                    // where no answer came, the message may be in it, and the application is not
                    // going to be given it: a commit could settle what nobody has seen.
                    workLost |= !(e.getCause() instanceof BrokerException)
                            && !(e.getCause() instanceof SessionLostException);
                    throw e;
                }
                transaction = null;
                workLost = true;
                lost = e;
            }
        }
        ClientTransaction fresh = currentTransaction();
        try {
            JmsSupport.translating(() -> fresh.acknowledge(wire));
        } catch (JMSException e) {
            // Nothing is in it, so nothing is lost with it, and no commit need ever hear of it.
            transaction = null;
            fresh.close();
            if (lost != null) {
                e.addSuppressed(lost);
            }
            throw e;
        }
        return lost;
    }

    /**
     * Notes that this thread is about to give a message to a listener.
     *
     * @return false if the session has been closed, in which case it must not be given to one
     */
    boolean beginListening(RelayMqMessage wire) {
        synchronized (lock) {
            if (closed) {
                return false;
            }
            listening.put(Thread.currentThread(), new Listening(wire));
            return true;
        }
    }

    /**
     * Settles what a listener has finished with, as the acknowledge mode has it.
     *
     * <p>One that threw has nothing sent to the broker for it: the lease is left to lapse, which is
     * what this provider has always done with a listener failure and what paces the retries of a
     * message that keeps failing.
     *
     * <p>If the session was closed meanwhile without waiting for this, the last listener to return
     * gives back here whatever closing left.
     *
     * <p>By delivery and not by equality, which cannot tell two of them apart where the broker lost
     * its leases in between. The entry may by now be another listener's.
     *
     * @param handled whether the listener returned, rather than throwing or never being called
     */
    void endListening(RelayMqMessage wire, boolean handled) throws JMSException {
        boolean acknowledge = false;
        boolean last;
        ClientTransaction abandoned = null;
        List<RelayMqMessage> toRelease = List.of();
        synchronized (lock) {
            listening.remove(Thread.currentThread());
            if (!transacted && acknowledgeMode != Session.CLIENT_ACKNOWLEDGE) {
                acknowledge = forgetDelivery(wire) && handled;
            } else if (!handled && delivered.get(MessageKey.of(wire)) == wire) {
                listenerFailures.add(MessageKey.of(wire));
            }
            last = leftToListeners && listening.isEmpty();
            if (last) {
                abandoned = transaction;
                transaction = null;
                toRelease = takeToGiveBack();
            }
        }
        try {
            if (acknowledge) {
                JmsSupport.translating(() -> client.acknowledge(wire));
            }
            toRelease.forEach(this::releaseQuietly);
            if (abandoned != null) {
                abandoned.close();
            }
        } finally {
            if (last) {
                connection.forget(this);
            }
            connection.listenerReturned();
        }
    }

    /** Forgets this delivery, and says whether it was still the message's latest. Called with the lock. */
    private boolean forgetDelivery(RelayMqMessage wire) {
        MessageKey key = MessageKey.of(wire);
        if (delivered.get(key) != wire) {
            return false;
        }
        delivered.remove(key);
        return true;
    }

    /** Whether the calling thread is in one of this session's listeners. */
    boolean isListeningHere() {
        return listening.containsKey(Thread.currentThread());
    }

    /** Acknowledges one message as it is received, for the automatic modes. */
    void acknowledgeOne(RelayMqMessage wire) throws JMSException {
        synchronized (lock) {
            if (!forgetDelivery(wire)) {
                return;
            }
        }
        JmsSupport.translating(() -> client.acknowledge(wire));
    }

    /** How many entries this session keeps about messages it has delivered; for tests. */
    int remembered() {
        synchronized (lock) {
            return delivered.size() + listenerFailures.size();
        }
    }

    /**
     * Acknowledges every message delivered on this session so far.
     *
     * <p>This is what {@link Message#acknowledge()} does under {@code CLIENT_ACKNOWLEDGE}. In every
     * other mode the specification has it ignored, and that matters where a listener calls it: the
     * session acknowledges the message when the listener returns, and must not have done so already
     * if it throws.
     */
    void acknowledgeAll() throws JMSException {
        List<RelayMqMessage> pending;
        synchronized (lock) {
            ensureUsable();
            if (acknowledgeMode != Session.CLIENT_ACKNOWLEDGE) {
                return;
            }
            pending = takeDelivered();
        }
        settleEach(pending, client::acknowledge);
    }

    /** Takes everything delivered so far, and all that was noted about it. Called with the lock. */
    private List<RelayMqMessage> takeDelivered() {
        List<RelayMqMessage> all = List.copyOf(delivered.values());
        delivered.clear();
        listenerFailures.clear();
        return all;
    }

    /**
     * Settles each of these, and only then says that the lease of one had run out.
     *
     * <p>The application has finished with all of them, and this session has already forgotten them. To
     * stop at the first that came too late would have the rest delivered again as well, for no fault of
     * theirs. Any other failure is not about one message, and does stop.
     */
    private static void settleEach(List<RelayMqMessage> messages, Consumer<RelayMqMessage> settle)
            throws JMSException {
        BrokerException tooLate = null;
        for (RelayMqMessage wire : messages) {
            try {
                JmsSupport.translating(() -> {
                    settle.accept(wire);
                });
            } catch (JMSException e) {
                if (!(e.getCause() instanceof BrokerException refused) || !refused.isLeaseLapsed()) {
                    throw e;
                }
                tooLate = tooLate == null ? refused : tooLate;
            }
        }
        if (tooLate != null) {
            throw JmsSupport.toJmsException(tooLate);
        }
    }

    @Override
    public void recover() throws JMSException {
        List<RelayMqMessage> pending;
        synchronized (lock) {
            ensureUsable();
            if (transacted) {
                throw JmsSupport.illegalState(
                        "recover() is not valid on a transacted session; use rollback()");
            }
            pending = takeDelivered();
        }
        // Handing each lease back makes the broker redeliver at once, rather than after it lapses.
        settleEach(pending, client::negativeAcknowledge);
    }

    // ----------------------------------------------------------------------------------------
    // Producers and consumers
    // ----------------------------------------------------------------------------------------

    @Override
    public MessageProducer createProducer(Destination destination) throws JMSException {
        synchronized (lock) {
            ensureUsable();
            return new RelayMqMessageProducer(this, destination);
        }
    }

    @Override
    public MessageConsumer createConsumer(Destination destination) throws JMSException {
        return createConsumer(destination, null, false);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String selector)
            throws JMSException {
        return createConsumer(destination, selector, false);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String selector, boolean noLocal)
            throws JMSException {
        // Parsed here, where the mistake was made. The specification requires this call to fail on a
        // malformed selector, and a consumer that instead received nothing for ever would be a far
        // harder thing to diagnose. The broker parses it again on arrival regardless.
        try {
            Selector.parse(selector);
        } catch (SelectorException e) {
            throw new InvalidSelectorException(e.getMessage());
        }
        if (destination instanceof Topic topic) {
            // An unshared, non-durable subscription with a name nobody chose. The specification
            // gives this consumer no name at all, so one is generated: it exists for as long as the
            // consumer does and is removed when the consumer closes.
            return subscribe(topic, "transient", "auto-" + java.util.UUID.randomUUID(),
                    selector, noLocal, false, false);
        }
        synchronized (lock) {
            ensureOpen();
            String queue = JmsSupport.queueNameOf(destination);
            RelayMqMessageConsumer consumer =
                    new RelayMqMessageConsumer(this, destination, queue, selector);
            consumers.add(consumer);
            return consumer;
        }
    }

    @Override
    public QueueReceiver createReceiver(Queue queue) throws JMSException {
        return (QueueReceiver) createConsumer(queue, null, false);
    }

    @Override
    public QueueReceiver createReceiver(Queue queue, String selector) throws JMSException {
        return (QueueReceiver) createConsumer(queue, selector, false);
    }

    @Override
    public QueueSender createSender(Queue queue) throws JMSException {
        return (QueueSender) createProducer(queue);
    }

    @Override
    public jakarta.jms.TopicPublisher createPublisher(Topic topic) throws JMSException {
        return (jakarta.jms.TopicPublisher) createProducer(topic);
    }

    @Override
    public TopicSubscriber createSubscriber(Topic topic) throws JMSException {
        return createSubscriber(topic, null, false);
    }

    @Override
    public TopicSubscriber createSubscriber(Topic topic, String selector, boolean noLocal)
            throws JMSException {
        // Non-durable and unshared, which is what the pre-2.0 API means by a subscriber. Named, so
        // the broker has a key for it; the name is this provider's and goes when the consumer does.
        return (TopicSubscriber) subscribe(topic, "transient",
                "auto-" + java.util.UUID.randomUUID(), selector, noLocal, false, false);
    }

    void forget(RelayMqMessageConsumer consumer) {
        synchronized (lock) {
            consumers.remove(consumer);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Destinations and messages
    // ----------------------------------------------------------------------------------------

    @Override
    public Queue createQueue(String queueName) throws JMSException {
        ensureUsable();
        return new RelayMqQueue(queueName);
    }

    @Override
    public BytesMessage createBytesMessage() throws JMSException {
        ensureUsable();
        return new RelayMqBytesMessage();
    }

    @Override
    public TextMessage createTextMessage() throws JMSException {
        ensureUsable();
        return new RelayMqTextMessage();
    }

    @Override
    public TextMessage createTextMessage(String text) throws JMSException {
        ensureUsable();
        return new RelayMqTextMessage(text);
    }

    /**
     * A message with headers and properties but no body.
     *
     * <p>It travels as a text message with no text, so a consumer receives it as an empty
     * {@code TextMessage} rather than as the bare {@code Message} that was created.
     */
    @Override
    public Message createMessage() throws JMSException {
        ensureUsable();
        return new RelayMqTextMessage();
    }

    // ----------------------------------------------------------------------------------------
    // Lifecycle
    // ----------------------------------------------------------------------------------------

    @Override
    public void close() throws JMSException {
        List<RelayMqMessageConsumer> openConsumers;
        synchronized (lock) {
            Listening here = listening.get(Thread.currentThread());
            if (here != null) {
                here.closedIt = true;
            }
            if (closed) {
                return;
            }
            closed = true;
            openConsumers = List.copyOf(consumers);
        }

        // Consumers first: a blocked receive must come back before anything else is torn down.
        JMSException firstFailure = null;
        for (RelayMqMessageConsumer consumer : openConsumers) {
            try {
                consumer.close();
            } catch (JMSException e) {
                firstFailure = firstFailure == null ? e : firstFailure;
            }
        }

        // Under one hold of the lock with the note that it has been done, so that a listener returning
        // at this moment either has what it held dealt with here or deals with it itself.
        boolean finished;
        ClientTransaction open = null;
        List<RelayMqMessage> toRelease = List.of();
        synchronized (lock) {
            leftToListeners = true;
            finished = listening.isEmpty();
            if (finished) {
                open = transaction;
                transaction = null;
                toRelease = takeToGiveBack();
            }
        }

        if (open != null) {
            // An unresolved transaction is rolled back, as closing a session must not commit. If the
            // connection is already gone, the broker has rolled it back for us.
            open.close();
        }

        // Whatever the application still held, handed back without a word against it. Releasing
        // rather than leaving the leases to lapse makes the messages available to another consumer
        // at once instead of a visibility timeout later, and costs them neither count: a session
        // closing is not a consumer reporting that a message is bad.
        //
        // A transacted session has nothing here, and that matters for more than tidiness. Its rollback
        // just above has already returned the same messages and has said why, so a release could
        // only arrive after they are back on the queue -- by which time another session of this
        // connection may hold one, and to the broker they are all one consumer. Releasing then would
        // take a message away from a session that is working on it.
        toRelease.forEach(this::releaseQuietly);
        if (finished) {
            // Otherwise the connection has still to know of the listener, which may close it too.
            connection.forget(this);
        }

        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    /**
     * Gives back what no listener is working on, as the connection is about to leave the broker under
     * one that has not returned. The broker would return these too, and count it against them.
     */
    void connectionLeaving() {
        List<RelayMqMessage> toRelease;
        synchronized (lock) {
            toRelease = takeToGiveBack();
        }
        toRelease.forEach(this::releaseQuietly);
    }

    /**
     * Takes what may be given back, which is neither a message a listener has nor one it threw on. The
     * latter is forgotten, and left to its lease. Called with the lock.
     */
    private List<RelayMqMessage> takeToGiveBack() {
        Set<MessageKey> withAListener = new HashSet<>();
        listening.values().forEach(one -> withAListener.add(MessageKey.of(one.wire)));
        List<RelayMqMessage> toRelease = new ArrayList<>();
        delivered.forEach((key, wire) -> {
            if (!withAListener.contains(key) && !listenerFailures.contains(key)) {
                toRelease.add(wire);
            }
        });
        delivered.keySet().retainAll(withAListener);
        listenerFailures.clear();
        return toRelease;
    }

    private void releaseQuietly(RelayMqMessage wire) {
        try {
            client.release(wire);
        } catch (RuntimeException e) {
            // The connection may already be gone, in which case the broker returns the message
            // for us. Closing must not fail over work the broker will redo either way.
            LOG.log(Level.DEBUG, "releasing message " + wire.id() + " on close failed", e);
        }
    }

    boolean isClosed() {
        return closed;
    }

    // ----------------------------------------------------------------------------------------
    // Not supported by this provider
    // ----------------------------------------------------------------------------------------

    private static final String NO_TOPICS =
            "topics themselves are supported, but a temporary one would have to be created and "
                    + "destroyed with the connection, and the broker has no destination whose life "
                    + "is tied to a connection; subscribe to a topic of your own naming instead";

    @Override
    public MapMessage createMapMessage() throws JMSException {
        throw JmsSupport.unsupported("MapMessage",
                "the wire format carries a body as bytes and properties as strings; use a "
                        + "BytesMessage, or put the entries in message properties");
    }

    @Override
    public ObjectMessage createObjectMessage() throws JMSException {
        throw JmsSupport.unsupported("ObjectMessage", OBJECT_MESSAGE_REASON);
    }

    @Override
    public ObjectMessage createObjectMessage(Serializable object) throws JMSException {
        throw JmsSupport.unsupported("ObjectMessage", OBJECT_MESSAGE_REASON);
    }

    private static final String OBJECT_MESSAGE_REASON =
            "it would require Java deserialisation of whatever a sender put on a queue, which is a "
                    + "remote code execution path; serialise to a BytesMessage instead";

    @Override
    public StreamMessage createStreamMessage() throws JMSException {
        throw JmsSupport.unsupported("StreamMessage",
                "use a BytesMessage, which this provider supports in full");
    }

    @Override
    public Topic createTopic(String topicName) throws JMSException {
        ensureUsable();
        return new RelayMqTopic(topicName);
    }

    // ----------------------------------------------------------------------------------------
    // Topic subscriptions
    // ----------------------------------------------------------------------------------------

    /**
     * The character this provider joins the parts of a subscription name with.
     *
     * <p>The broker knows a subscription by one name, and JMS knows one by a pair -- the client
     * identifier and the subscriber's name -- plus whether it is durable and whether it is shared,
     * which are different subscriptions even under the same name. This provider composes the four
     * into one, and refuses a client id or a name containing the separator so that two different
     * pairs cannot compose to the same string. Refusing one character is a smaller price than a
     * subscriber silently sharing another's messages.
     */
    private static final String PART = "|";

    private String subscriptionName(String kind, String name) throws JMSException {
        if (name == null || name.isBlank()) {
            throw new jakarta.jms.InvalidDestinationException(
                    "a subscription name is required", JmsSupport.CODE_BROKER_REFUSED);
        }
        String clientId = connection.getClientID() == null ? "" : connection.getClientID();
        if (name.contains(PART) || clientId.contains(PART)) {
            throw JmsSupport.unsupported("a subscription name or client id containing '" + PART + "'",
                    "this provider joins the client id and the subscription name with it, and a "
                            + "name holding one could compose to another subscriber's subscription");
        }
        return kind + PART + clientId + PART + name;
    }

    /**
     * Subscribes and returns a consumer reading the subscription's queue.
     *
     * @param kind     distinguishes the four kinds of subscription, which are four subscriptions
     * @param shared   whether a second consumer may read it at the same time
     */
    private MessageConsumer subscribe(Topic topic, String kind, String name, String selector,
                                      boolean noLocal, boolean durable, boolean shared)
            throws JMSException {
        if (noLocal) {
            throw JmsSupport.unsupported("noLocal",
                    "the broker does not record which connection published a message, so it cannot "
                            + "leave that connection's own publications out");
        }
        if (durable && (connection.getClientID() == null || connection.getClientID().isBlank())
                && !shared) {
            // The specification's rule, and it has teeth: an unshared durable subscription is
            // identified by the client id and the name together, so without a client id two
            // applications using the same name would be one subscription and would take each
            // other's messages.
            throw new jakarta.jms.IllegalStateException(
                    "an unshared durable subscription needs a client identifier; set one on the "
                            + "connection before creating the subscriber, or use "
                            + "createSharedDurableConsumer", JmsSupport.CODE_BROKER_REFUSED);
        }
        try {
            Selector.parse(selector);
        } catch (SelectorException e) {
            throw new InvalidSelectorException(e.getMessage());
        }
        String composed = subscriptionName(kind, name);
        String filter = topic == null ? null : topic.getTopicName();
        if (filter == null) {
            throw new jakarta.jms.InvalidDestinationException(
                    "a topic is required", JmsSupport.CODE_BROKER_REFUSED);
        }
        synchronized (lock) {
            ensureOpen();
            if (!shared) {
                connection.claimUnshared(composed);
            }
            String queue;
            try {
                queue = JmsSupport.translating(
                        () -> client().subscribe(composed, filter, selector, durable));
            } catch (JMSException | RuntimeException e) {
                if (!shared) {
                    connection.releaseUnshared(composed);
                }
                throw e;
            }
            if (shared) {
                connection.joinShared(composed);
            }
            RelayMqMessageConsumer consumer = new RelayMqMessageConsumer(this, topic, queue,
                    selector, composed, durable, shared ? null : composed);
            consumers.add(consumer);
            return consumer;
        }
    }

    @Override
    public TopicSubscriber createDurableSubscriber(Topic topic, String name) throws JMSException {
        return createDurableSubscriber(topic, name, null, false);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(
            Topic topic, String name, String selector, boolean noLocal) throws JMSException {
        return (TopicSubscriber) subscribe(topic, "durable", name, selector, noLocal, true, false);
    }

    @Override
    public MessageConsumer createDurableConsumer(Topic topic, String name) throws JMSException {
        return createDurableConsumer(topic, name, null, false);
    }

    @Override
    public MessageConsumer createDurableConsumer(
            Topic topic, String name, String selector, boolean noLocal) throws JMSException {
        // The same subscription createDurableSubscriber makes, under the same composed name, which
        // is what the specification requires: the two calls differ in what they return, not in what
        // they create.
        return subscribe(topic, "durable", name, selector, noLocal, true, false);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name)
            throws JMSException {
        return createSharedDurableConsumer(topic, name, null);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name, String selector)
            throws JMSException {
        return subscribe(topic, "shared-durable", name, selector, false, true, true);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String name) throws JMSException {
        return createSharedConsumer(topic, name, null);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String name, String selector)
            throws JMSException {
        return subscribe(topic, "shared", name, selector, false, false, true);
    }

    /**
     * Removes a durable subscription.
     *
     * <p>Refused while a consumer of this connection is reading it, which is the specification's
     * rule and a sensible one: unsubscribing deletes every message waiting on the subscription, and
     * doing that under a consumer that is mid-receive would be a delivery that fails for a reason
     * the application caused and cannot see.
     */
    @Override
    public void unsubscribe(String name) throws JMSException {
        ensureOpen();
        String composed = subscriptionName("durable", name);
        String shared = subscriptionName("shared-durable", name);
        synchronized (lock) {
            for (RelayMqMessageConsumer consumer : consumers) {
                String reading = consumer.subscriptionName();
                if (composed.equals(reading) || shared.equals(reading)) {
                    throw new jakarta.jms.IllegalStateException(
                            "the subscription " + name + " still has a consumer on this session;"
                                    + " close it before unsubscribing",
                            JmsSupport.CODE_BROKER_REFUSED);
                }
            }
        }
        // Either kind, whichever exists. A subscriber does not have to remember which call made its
        // durable subscription in order to be allowed to remove it.
        JMSException firstFailure = null;
        boolean removed = false;
        for (String candidate : new String[] {composed, shared}) {
            try {
                JmsSupport.translating(() -> client().unsubscribe(candidate));
                removed = true;
            } catch (JMSException e) {
                if (firstFailure == null) {
                    firstFailure = e;
                }
            }
        }
        if (!removed) {
            throw firstFailure;
        }
    }

    @Override
    public QueueBrowser createBrowser(Queue queue) throws JMSException {
        throw JmsSupport.unsupported("QueueBrowser", BROWSER_REASON);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue, String selector) throws JMSException {
        throw JmsSupport.unsupported("QueueBrowser", BROWSER_REASON);
    }

    private static final String BROWSER_REASON =
            "the protocol has no command that reads a message without leasing it, so browsing "
                    + "would take messages away from real consumers";

    @Override
    public TemporaryQueue createTemporaryQueue() throws JMSException {
        throw JmsSupport.unsupported("temporary queues",
                "the broker has no notion of a queue whose life is tied to a connection; define a "
                        + "queue and delete it when you are done with it");
    }

    @Override
    public TemporaryTopic createTemporaryTopic() throws JMSException {
        throw JmsSupport.unsupported("temporary topics", NO_TOPICS);
    }


    @Override
    public MessageListener getMessageListener() throws JMSException {
        // A session-wide listener belongs to the application-server facilities this provider
        // does not implement; there is nothing to return rather than an error.
        return null;
    }

    @Override
    public void setMessageListener(MessageListener listener) throws JMSException {
        throw JmsSupport.unsupported("a session message listener",
                "this is part of the application server facilities; set the listener on a "
                        + "consumer instead");
    }

    @Override
    public void run() {
        throw new UnsupportedOperationException(
                "Session.run() is part of the application server facilities, which this provider "
                        + "does not implement");
    }

    @Override
    public String toString() {
        return "RelayMqSession[transacted=" + transacted + ", ackMode=" + acknowledgeMode
                + ", closed=" + closed + "]";
    }
}
