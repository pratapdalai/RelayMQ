package com.relaymq.protocol;

/**
 * Constants defining the RelayMQ wire protocol.
 *
 * <h2>Frame layout</h2>
 *
 * <pre>
 *   frameLength    int32   bytes following this field, at most {@link #MAX_FRAME_BYTES}
 *   type           uint8   command or response discriminator
 *   flags          uint8   reserved; must be zero
 *   correlationId  int32   client-assigned, echoed in the response
 *   payload        bytes   type-specific
 * </pre>
 *
 * <p>The length prefix comes first so a reader can frame the stream without understanding any of
 * the rest, which is what lets the version be agreed inside the protocol rather than outside it. The high bit of {@code type} is set on responses, so a frame captured in isolation can be
 * told from a command at a glance.
 *
 * <p>{@code correlationId} is chosen by the client and echoed untouched. It exists so a client may
 * have several requests outstanding on one connection; the server imposes no meaning on it.
 *
 * <h2>Agreeing a version</h2>
 *
 * <p>The client's {@code Connect} says which versions it speaks, oldest and newest. The broker picks
 * the newest that both know and names it in {@code Connected}; every frame after that, in both
 * directions, has the shape that version gives it. Where the two have none in common the broker
 * answers {@code UNSUPPORTED_VERSION} and closes. See {@link VersionRange} and {@link FrameCodec}.
 *
 * <p>So a cluster can be upgraded one broker at a time, and clients before, after or during it.
 *
 * <h2>What can never change</h2>
 *
 * <p>The handshake is read before a version is agreed, so it is the one part no version can alter:
 *
 * <ul>
 *   <li>the frame header above, with its flags zero;
 *   <li>the fields {@code Connect}, {@code Connected} and {@code Error} have now, in their order;
 *   <li>that a reader of those three ignores whatever follows the fields it knows, which is how a
 *       later release adds to them; and
 *   <li>that an error code nobody recognises reads as {@code INTERNAL_ERROR}.
 * </ul>
 *
 * <h2>Changing anything else</h2>
 *
 * <p>Raise {@link #VERSION}, and in {@link FrameCodec} put the change behind the new number, in the
 * encoder and in the decoder: {@code if (version >= V14) out.writeInt(r.newField())}. Anywhere in a
 * frame will do, inside a list's elements included. The decoder has to say what an older peer means
 * by leaving the field out. A new command needs no such test, but whoever sends it has to look at
 * the version first, because an older broker drops a connection that carries a code it does not
 * know.
 *
 * <p>{@link #OLDEST_VERSION} goes up only when a release stops speaking to an older one, which is a
 * decision about users and belongs in the change log.
 */
public final class Protocol {

    /**
     * The newest protocol version this build speaks, and the one it uses with a peer that knows it.
     *
     * <p>Version 2 added a wait to {@code Get}, so a consumer can ask the broker to hold the
     * request open until a message arrives instead of asking again in a loop. That changed an
     * existing command's payload rather than adding a new code, which is why it is a version bump:
     * a version 1 client is refused at the handshake with a clear reason, rather than having its
     * {@code Get} misread.
     *
     * <p>Version 4 added the control plane: purging and deleting queues, broker-wide statistics,
     * log pruning, and reloading the security files. Those are new codes rather than changes to
     * existing ones, so a version 3 client would still work; the version is bumped anyway, because
     * an administrative tool needs to know whether the broker it is pointed at can answer at all,
     * and finding out from an "unknown command" error partway through is worse than being told at
     * the handshake.
     *
     * <p>Version 5 added replication: a replica fetches log records, and a follower can be promoted.
     * Bumped for the same reason as version 4, and more pressingly — a replica pointed at a broker
     * that cannot replicate must find that out before it starts reporting itself as a replica.
     *
     * <p>Version 8 added a held count to each queue's statistics: messages in flight that are being
     * kept for consumers whose connections have gone, in case their links come back. A field added
     * to an existing payload, which is why this is a bump and not a new code -- a version 7 client
     * reading a version 8 {@code Stats} frame would take the held count for the first half of a
     * total and report numbers that are wrong rather than missing.
     *
     * <p>Version 9 split a delivery's redelivery count in two. A delivery that came back with
     * nothing said about it -- a dropped connection, a lease that ran out -- now advances a count of
     * its own rather than the backout count, because the broker cannot tell such a delivery from one
     * that was never looked at, and a consumer with a large prefetch loses its whole buffer every
     * time its socket drops. Both counts are on the wire, and a queue's tolerance for the second is
     * part of defining it, so this changes two existing payloads.
     *
     * <p>Version 10 added {@code Release}: a message handed back without any claim that it failed.
     * Version 9 gave the broker two counts but left a native client only one way to return a
     * message, {@code Nack}, which advances the backout count -- so browsing a queue with the
     * administration tool spent a message's tolerance for poison, and five looks dead-lettered a
     * live message. AMQP clients could already say this with a {@code released} outcome; this is
     * the same thing for the native protocol. A new code, so a version 9 client still works, but
     * bumped for the reason version 4 was: a tool needs to know at the handshake whether the broker
     * it is pointed at can take the command, not partway through.
     *
     * <p>Version 11 added four body-cache counters to {@code BrokerInfo}. A persistent message's
     * body now lives in the log rather than in the queue and is read back on delivery, so a broker
     * can be doing a disk read per message with nothing in its statistics to say so. Fields added to
     * an existing payload, and in the middle of it, so this is a bump for the same reason version 8
     * was: a version 10 client reading a version 11 {@code BrokerInfo} would read the cache's byte
     * count where it expects a flag and report nonsense rather than nothing.
     *
     * <p>Version 12 added two-phase commit: {@code PrepareTransaction}, {@code CommitPrepared},
     * {@code RollbackPrepared} and {@code PreparedTransactions}, and with them an in-doubt count to
     * each queue's statistics. Four new codes, which a version 11 client would simply never send,
     * but the count is a field added to an existing payload and so bumps the version for the reason
     * version 8 did: a version 11 client reading a version 12 {@code Stats} frame would take the
     * in-doubt count for the first half of a total. The handshake matters here beyond the framing,
     * too. A transaction manager that cannot ask "what is still in doubt?" cannot be told it is
     * talking to a resource manager that would answer; finding that out partway through a recovery
     * scan is finding it out too late.
     *
     * <p>Every version up to 12 was the only one its build spoke, and a peer that spoke another was
     * refused. Version 13 is the first that two different builds can differ over and still talk. It
     * adds what a cluster upgraded one broker at a time has to know: a replica says, in each fetch
     * and each vote, the newest log format it can read, and a broker reports the versions it speaks
     * and the log format it writes. A fetch also says which epoch the replica is in, so that a leader
     * which has been superseded hears of it from the replica that will no longer follow it; and who
     * led the epoch of its last record, so that two leaderships of the same number are told apart. A
     * leader that disagrees can say that the replica's whole last epoch has to go.
     *
     * <p>Version 14 added {@code Requeue} and its answer {@code Requeued}, which move messages off a
     * dead letter queue. No payload that version 13 had is different in it. The number is there for a
     * client to look at: a broker of version 13 closes the connection on a command it does not know, and
     * an operator is better told that the broker is too old.
     */
    public static final int VERSION = 14;

    /**
     * What a frame's shape is compared with where version 13 changed it. Deleted when
     * {@link #OLDEST_VERSION} reaches it, and the compiler then lists every test that has become
     * dead.
     */
    static final int V13 = 13;

    /** The version that has {@code Requeue}. */
    public static final int REQUEUE_SINCE = 14;

    /**
     * The oldest protocol version this build still speaks: that of the 0.1.x releases.
     */
    public static final int OLDEST_VERSION = 12;

    /**
     * The log format a peer reads if it speaks a version too old to say.
     *
     * <p>Not a guess. Every release that speaks nothing newer than version 12 reads log format 1 and
     * no other, and they are published and cannot change.
     */
    static final int LOG_FORMAT_BEFORE_IT_WAS_STATED = 1;

    /**
     * What a client asks for when it has no opinion about unanswered deliveries.
     *
     * <p>Must match the broker's own {@code QueueConfig.DEFAULT_MAX_ABANDONED}, and is a second copy
     * of it because this module deliberately does not depend on the broker's core -- a wire format
     * that drags in a queue implementation is one nobody else can implement against. The two are
     * checked against each other by a test in the server module, which can see both.
     */
    public static final int DEFAULT_MAX_ABANDONED = 100;

    /**
     * Largest number of records a replica may ask for in one fetch.
     *
     * <p>A cap for the same reason {@link #MAX_FRAME_BYTES} is one: the count arrives from the
     * network and decides how much the leader reads and buffers before answering.
     */
    public static final int MAX_FETCH_RECORDS = 4096;

    /**
     * The target naming the broker itself, for permissions on broker-wide operations.
     *
     * <p>Operations such as pruning the log or reloading the security files belong to no queue, but
     * the permission model is expressed in queue names, so they are granted against this reserved
     * name instead. It begins with a character no real queue may use, and queue patterns do not
     * match it: {@code admin:*} grants administration of every queue and <em>not</em> control of the
     * broker, which has to be granted deliberately.
     */
    public static final String BROKER_TARGET = "$broker";

    /** The prefix reserved for broker targets, which no queue name may begin with. */
    public static final String RESERVED_PREFIX = "$";

    /** Bytes of frame header after the length prefix: type, flags, correlation id. */
    public static final int HEADER_BYTES = 6;

    /** The length prefix itself. */
    public static final int LENGTH_FIELD_BYTES = 4;

    /**
     * Largest frame accepted, body included.
     *
     * <p>A cap is not optional. Without one, a client that claims a two gigabyte frame would have
     * the server allocate for it, so this is the first line of defence against a trivial denial of
     * service rather than a tuning parameter.
     */
    public static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;

    /** Largest message body accepted, leaving room for the header and other payload fields. */
    public static final int MAX_BODY_BYTES = MAX_FRAME_BYTES - 64 * 1024;

    private Protocol() {
    }
}
