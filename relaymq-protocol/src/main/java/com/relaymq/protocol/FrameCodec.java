package com.relaymq.protocol;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;
import io.netty.buffer.ByteBuf;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Turns commands and responses into frames and back.
 *
 * <p>Both directions live here, and both the server and any client use this one class. A protocol
 * whose two ends have separately written codecs drifts; sharing the codec means an encoding change
 * cannot be made on one side alone.
 *
 * <p>The {@code encode} methods write a complete frame, length prefix included. The {@code decode}
 * methods expect a single frame with the length prefix already stripped, which is what Netty's
 * length-based framing hands over.
 *
 * <h2>One for each version</h2>
 *
 * <p>The shape of a frame depends on the version its connection has agreed, so a codec is bound to
 * one, and there is no way to encode or decode anything without having said which. A connection
 * starts with the codec of the oldest version its end speaks and changes to the agreed one when the
 * handshake settles it. The handshake itself reads the same in every codec.
 *
 * <p>Immutable, and one instance serves every connection of its version.
 */
public final class FrameCodec {

    /** A command with the correlation id it arrived under. */
    public record CommandEnvelope(int correlationId, Command command) {
    }

    /** A response with the correlation id of the command it answers. */
    public record ResponseEnvelope(int correlationId, Response response) {
    }

    private static final FrameCodec[] BY_VERSION = java.util.stream.IntStream
            .rangeClosed(Protocol.OLDEST_VERSION, Protocol.VERSION)
            .mapToObj(FrameCodec::new)
            .toArray(FrameCodec[]::new);

    private final int version;

    private FrameCodec(int version) {
        this.version = version;
    }

    /**
     * The codec for one version of the protocol.
     *
     * @throws IllegalArgumentException if this build does not speak it
     */
    public static FrameCodec at(int version) {
        if (!VersionRange.SPOKEN.includes(version)) {
            throw new IllegalArgumentException("this build speaks protocol " + VersionRange.SPOKEN
                    + ", not " + version);
        }
        return BY_VERSION[version - Protocol.OLDEST_VERSION];
    }

    /** The version whose frames this reads and writes. */
    public int version() {
        return version;
    }

    // ----------------------------------------------------------------------------------------
    // Encoding
    // ----------------------------------------------------------------------------------------

    public void encodeCommand(ByteBuf out, int correlationId, Command command) {
        int lengthIndex = beginFrame(out, command.code(), correlationId);
        switch (command) {
            case Command.Connect c -> {
                // The oldest version goes first, where a 0.1.x broker looks for the only one it
                // knows; it never reads as far as the newest. With one version to offer the newest
                // is left out, and the frame is the one a 0.1.x client sends, to the byte.
                VersionRange versions = c.versions();
                out.writeInt(versions.oldest());
                WireFormat.writeString(out, c.clientId());
                encodeCredentials(out, c.credentials());
                if (versions.newest() > versions.oldest()) {
                    out.writeInt(versions.newest());
                }
            }
            case Command.DefineQueue c -> {
                WireFormat.writeString(out, c.queue());
                WireFormat.writeBoolean(out, c.persistent());
                out.writeInt(c.maxRedelivery());
                out.writeInt(c.maxAbandoned());
                WireFormat.writeString(out, c.deadLetterQueue() == null ? "" : c.deadLetterQueue());
                out.writeLong(c.visibilityTimeoutMillis());
            }
            case Command.Put c -> {
                WireFormat.writeString(out, c.queue());
                out.writeByte(c.priority());
                out.writeLong(c.timeToLiveMillis());
                out.writeLong(c.txnId());
                WireFormat.writeProperties(out, c.properties());
                WireFormat.writeBytes(out, c.body());
            }
            case Command.Get c -> {
                    WireFormat.writeString(out, c.queue());
                    out.writeLong(c.waitMillis());
                    WireFormat.writeString(out, c.selector());
                }
            case Command.Publish c -> {
                WireFormat.writeString(out, c.topic());
                out.writeByte(c.priority());
                out.writeLong(c.timeToLiveMillis());
                out.writeLong(c.txnId());
                WireFormat.writeProperties(out, c.properties());
                WireFormat.writeBytes(out, c.body());
            }
            case Command.Subscribe c -> {
                WireFormat.writeString(out, c.name());
                WireFormat.writeString(out, c.topicFilter());
                WireFormat.writeString(out, c.selector());
                WireFormat.writeBoolean(out, c.durable());
            }
            case Command.Unsubscribe c -> WireFormat.writeString(out, c.name());
            case Command.Ack c -> {
                WireFormat.writeString(out, c.queue());
                out.writeLong(c.messageId());
                out.writeLong(c.txnId());
            }
            case Command.Nack c -> {
                WireFormat.writeString(out, c.queue());
                out.writeLong(c.messageId());
            }
            case Command.Release c -> {
                WireFormat.writeString(out, c.queue());
                out.writeLong(c.messageId());
            }
            case Command.BeginTransaction ignored -> { }
            case Command.CommitTransaction c -> out.writeLong(c.txnId());
            case Command.RollbackTransaction c -> out.writeLong(c.txnId());
            case Command.PrepareTransaction c -> {
                out.writeLong(c.txnId());
                WireFormat.writeXid(out, c.xid());
            }
            case Command.CommitPrepared c -> WireFormat.writeXid(out, c.xid());
            case Command.RollbackPrepared c -> WireFormat.writeXid(out, c.xid());
            case Command.PreparedTransactions ignored -> { }
            case Command.QueueStats c -> WireFormat.writeString(out, c.queue() == null ? "" : c.queue());
            case Command.Ping ignored -> { }
            case Command.PurgeQueue c -> WireFormat.writeString(out, c.queue());
            case Command.DeleteQueue c -> WireFormat.writeString(out, c.queue());
            case Command.Requeue c -> {
                WireFormat.writeString(out, c.queue());
                WireFormat.writeString(out, c.target());
                out.writeInt(c.max());
                WireFormat.writeString(out, c.after());
            }
            case Command.BrokerInfo ignored -> { }
            case Command.SubscriptionStats ignored -> { }
            case Command.PruneLog ignored -> { }
            case Command.ReloadSecurity ignored -> { }
            case Command.FetchRecords c -> {
                WireFormat.writeString(out, c.replicaId());
                out.writeLong(c.fromSequence());
                out.writeLong(c.lastEpoch());
                out.writeInt(c.maxRecords());
                out.writeLong(c.waitMillis());
                if (version >= Protocol.V13) {
                    out.writeInt(c.logFormat());
                    out.writeLong(c.epoch());
                    WireFormat.writeString(out, c.lastLeader());
                }
            }
            case Command.RequestVote c -> {
                WireFormat.writeString(out, c.candidateId());
                out.writeLong(c.epoch());
                out.writeLong(c.lastSequence());
                out.writeLong(c.lastEpoch());
                WireFormat.writeBoolean(out, c.preVote());
            }
            case Command.Promote c -> WireFormat.writeBoolean(out, c.force());
            case Command.ChangeMembership c -> {
                WireFormat.writeBoolean(out, c.add());
                WireFormat.writeString(out, c.brokerId());
                WireFormat.writeString(out, c.host());
                out.writeInt(c.port());
            }
            case Command.ReplicationStatus ignored -> { }
        }
        endFrame(out, lengthIndex);
    }

    public void encodeResponse(ByteBuf out, int correlationId, Response response) {
        int lengthIndex = beginFrame(out, response.code(), correlationId);
        switch (response) {
            case Response.Connected r -> {
                out.writeInt(r.protocolVersion());
                WireFormat.writeString(out, r.sessionId());
            }
            case Response.Ok ignored -> { }
            case Response.PutAccepted r -> out.writeLong(r.messageId());
            case Response.Published r -> out.writeInt(r.delivered());
            case Response.Subscribed r -> {
                WireFormat.writeString(out, r.subscription());
                WireFormat.writeString(out, r.queue());
            }
            case Response.Delivered r -> {
                out.writeLong(r.messageId());
                WireFormat.writeString(out, r.queue());
                out.writeByte(r.priority());
                out.writeLong(r.enqueueTime());
                out.writeLong(r.expiryTime());
                out.writeInt(r.redeliveryCount());
                out.writeInt(r.abandonedCount());
                WireFormat.writeProperties(out, r.properties());
                WireFormat.writeBytes(out, r.body());
            }
            case Response.NoMessage ignored -> { }
            case Response.TransactionBegun r -> out.writeLong(r.txnId());
            case Response.Stats r -> {
                out.writeInt(r.queues().size());
                for (Response.QueueDepth queue : r.queues()) {
                    WireFormat.writeString(out, queue.queue());
                    WireFormat.writeBoolean(out, queue.persistent());
                    out.writeInt(queue.depth());
                    out.writeInt(queue.inFlight());
                    out.writeInt(queue.held());
                    out.writeInt(queue.inDoubt());
                    out.writeLong(queue.totalEnqueued());
                    out.writeLong(queue.totalAcknowledged());
                }
            }
            case Response.Subscriptions r -> {
                out.writeInt(r.subscriptions().size());
                for (Response.SubscriptionInfo subscription : r.subscriptions()) {
                    WireFormat.writeString(out, subscription.name());
                    WireFormat.writeString(out, subscription.topicFilter());
                    WireFormat.writeString(out, subscription.selector());
                    WireFormat.writeBoolean(out, subscription.durable());
                    WireFormat.writeString(out, subscription.queue());
                    out.writeInt(subscription.depth());
                    out.writeInt(subscription.inFlight());
                }
            }
            case Response.PreparedTransactions r -> {
                out.writeInt(r.branches().size());
                for (Xid branch : r.branches()) {
                    WireFormat.writeXid(out, branch);
                }
            }
            case Response.Pong ignored -> { }
            case Response.Purged r -> out.writeLong(r.messagesRemoved());
            case Response.Requeued r -> {
                out.writeInt(r.moved());
                out.writeInt(r.waiting());
                out.writeInt(r.inFlight());
                out.writeInt(r.noSource());
                out.writeInt(r.noQueue());
                out.writeInt(r.notAuthorized());
                out.writeInt(r.queueFull());
                out.writeInt(r.faulty());
                WireFormat.writeString(out, r.next());
            }
            case Response.BrokerInfo r -> {
                WireFormat.writeString(out, r.version());
                out.writeInt(r.protocolVersion());
                out.writeLong(r.uptimeMillis());
                out.writeInt(r.queues());
                out.writeLong(r.totalDepth());
                out.writeLong(r.totalInFlight());
                out.writeInt(r.openTransactions());
                out.writeInt(r.parkedRequests());
                out.writeInt(r.logSegments());
                out.writeLong(r.logBytes());
                out.writeLong(r.nextLogSequence());
                out.writeLong(r.liveMessages());
                out.writeInt(r.unsettledDeliveries());
                out.writeLong(r.bodyCacheBytes());
                out.writeLong(r.bodyCacheMaxBytes());
                out.writeLong(r.bodyCacheHits());
                out.writeLong(r.bodyCacheMisses());
                WireFormat.writeBoolean(out, r.encrypted());
                WireFormat.writeBoolean(out, r.authenticationRequired());
                if (version >= Protocol.V13) {
                    out.writeInt(r.oldestProtocolVersion());
                    out.writeInt(r.logFormat());
                }
            }
            case Response.Pruned r -> {
                out.writeLong(r.horizonSequence());
                out.writeInt(r.segmentsRemoved());
                out.writeLong(r.bytesReclaimed());
                out.writeInt(r.segmentsRemaining());
                out.writeLong(r.bytesRemaining());
            }
            case Response.Records r -> {
                out.writeLong(r.epoch());
                out.writeLong(r.fromSequence());
                out.writeLong(r.leaderNextSequence());
                out.writeInt(r.records().size());
                for (byte[] record : r.records()) {
                    WireFormat.writeBytes(out, record);
                }
            }
            case Response.Promoted r -> {
                out.writeLong(r.epoch());
                out.writeLong(r.nextSequence());
            }
            case Response.Membership r -> {
                WireFormat.writeBoolean(out, r.succeeded());
                WireFormat.writeString(out, r.detail());
                writeStrings(out, r.members());
                writeStrings(out, r.membersLeaving());
            }
            case Response.Vote r -> {
                out.writeLong(r.epoch());
                WireFormat.writeBoolean(out, r.granted());
                WireFormat.writeString(out, r.voterId());
                WireFormat.writeString(out, r.reason());
                if (version >= Protocol.V13) {
                    out.writeInt(r.logFormat());
                }
            }
            case Response.LogMismatch r -> {
                out.writeLong(r.epoch());
                out.writeLong(r.resumeFromSequence());
                out.writeLong(r.leaderNextSequence());
                if (version >= Protocol.V13) {
                    out.writeBoolean(r.discardEpoch());
                }
            }
            case Response.Reseed r -> {
                out.writeLong(r.epoch());
                out.writeLong(r.baseSequence());
                out.writeLong(r.baseEpoch());
                out.writeLong(r.leaderNextSequence());
            }
            case Response.Replication r -> {
                WireFormat.writeString(out, r.role());
                out.writeLong(r.epoch());
                WireFormat.writeString(out, r.leaderId());
                out.writeLong(r.nextSequence());
                WireFormat.writeBoolean(out, r.acceptingWrites());
                out.writeInt(r.minimumReplicas());
                WireFormat.writeString(out, r.state());
                WireFormat.writeString(out, r.votedFor());
                out.writeInt(r.clusterSize());
                out.writeLong(r.lastEpoch());
                out.writeInt(r.replicas().size());
                for (Response.ReplicaPosition replica : r.replicas()) {
                    WireFormat.writeString(out, replica.replicaId());
                    out.writeLong(replica.acknowledgedSequence());
                    out.writeLong(replica.millisSinceContact());
                    WireFormat.writeBoolean(out, replica.caughtUp());
                }
            }
            case Response.Error r -> {
                out.writeInt(r.errorCode().wireValue());
                WireFormat.writeString(out, r.message());
            }
        }
        endFrame(out, lengthIndex);
    }

    private static int beginFrame(ByteBuf out, byte type, int correlationId) {
        int lengthIndex = out.writerIndex();
        out.writeInt(0);
        out.writeByte(type);
        out.writeByte(0); // flags, reserved
        out.writeInt(correlationId);
        return lengthIndex;
    }

    private static void endFrame(ByteBuf out, int lengthIndex) {
        int frameBytes = out.writerIndex() - lengthIndex - Protocol.LENGTH_FIELD_BYTES;
        if (frameBytes > Protocol.MAX_FRAME_BYTES) {
            throw new ProtocolException(ErrorCode.INVALID_ARGUMENT,
                    "frame of " + frameBytes + " bytes exceeds the " + Protocol.MAX_FRAME_BYTES
                            + " byte limit");
        }
        out.setInt(lengthIndex, frameBytes);
    }

    // ----------------------------------------------------------------------------------------
    // Decoding
    // ----------------------------------------------------------------------------------------

    /** Decodes one frame, length prefix already stripped. */
    public CommandEnvelope decodeCommand(ByteBuf in) {
        WireFormat.require(in, Protocol.HEADER_BYTES, "frame header");
        byte type = in.readByte();
        readAndCheckFlags(in);
        int correlationId = in.readInt();

        Command command = switch (type) {
            case Command.CODE_CONNECT -> {
                WireFormat.require(in, Integer.BYTES, "connect.protocolVersion");
                int oldest = in.readInt();
                String clientId = WireFormat.readString(in, "connect.clientId");
                Credentials credentials = decodeCredentials(in);
                int newest = oldest;
                if (in.isReadable()) {
                    WireFormat.require(in, Integer.BYTES, "connect.newestVersion");
                    newest = in.readInt();
                }
                if (newest < oldest) {
                    throw new ProtocolException("connect: the newest version offered, " + newest
                            + ", is older than the oldest, " + oldest);
                }
                yield new Command.Connect(new VersionRange(oldest, newest), clientId, credentials);
            }
            case Command.CODE_DEFINE_QUEUE -> {
                String queue = WireFormat.readString(in, "defineQueue.queue");
                WireFormat.require(in, 1 + Integer.BYTES * 2, "defineQueue.flags");
                boolean persistent = WireFormat.readBoolean(in);
                int maxRedelivery = in.readInt();
                int maxAbandoned = in.readInt();
                String dlq = WireFormat.readString(in, "defineQueue.deadLetterQueue");
                WireFormat.require(in, Long.BYTES, "defineQueue.visibilityTimeoutMillis");
                yield new Command.DefineQueue(queue, persistent, maxRedelivery, maxAbandoned,
                        dlq.isEmpty() ? null : dlq, in.readLong());
            }
            case Command.CODE_PUT -> {
                String queue = WireFormat.readString(in, "put.queue");
                WireFormat.require(in, 1 + Long.BYTES + Long.BYTES, "put.header");
                byte priority = in.readByte();
                long ttl = in.readLong();
                long txnId = in.readLong();
                Map<String, PropertyValue> properties = WireFormat.readProperties(in, "put.properties");
                yield new Command.Put(queue, priority, ttl, txnId, properties,
                        WireFormat.readBytes(in, "put.body", Protocol.MAX_BODY_BYTES));
            }
            case Command.CODE_GET -> {
                String queue = WireFormat.readString(in, "get.queue");
                WireFormat.require(in, Long.BYTES, "get.waitMillis");
                long waitMillis = in.readLong();
                if (waitMillis < 0) {
                    throw new ProtocolException("get.waitMillis: negative wait " + waitMillis);
                }
                // Absent on a frame from a client older than selectors, which reads as no selector:
                // exactly what such a client means. See readTrailingInt in the log's codec for the
                // same argument about a field added to a format already in use.
                String selector = in.isReadable()
                        ? WireFormat.readString(in, "get.selector")
                        : Command.Get.ANY;
                yield new Command.Get(queue, waitMillis, selector);
            }
            case Command.CODE_PUBLISH -> {
                String topic = WireFormat.readString(in, "publish.topic");
                WireFormat.require(in, 1 + Long.BYTES + Long.BYTES, "publish.header");
                byte priority = in.readByte();
                long ttl = in.readLong();
                long txnId = in.readLong();
                Map<String, PropertyValue> properties =
                        WireFormat.readProperties(in, "publish.properties");
                yield new Command.Publish(topic, priority, ttl, txnId, properties,
                        WireFormat.readBytes(in, "publish.body", Protocol.MAX_BODY_BYTES));
            }
            case Command.CODE_SUBSCRIBE -> {
                String name = WireFormat.readString(in, "subscribe.name");
                String filter = WireFormat.readString(in, "subscribe.topicFilter");
                String selector = WireFormat.readString(in, "subscribe.selector");
                WireFormat.require(in, 1, "subscribe.durable");
                yield new Command.Subscribe(name, filter, selector, WireFormat.readBoolean(in));
            }
            case Command.CODE_UNSUBSCRIBE ->
                    new Command.Unsubscribe(WireFormat.readString(in, "unsubscribe.name"));
            case Command.CODE_ACK -> {
                String queue = WireFormat.readString(in, "ack.queue");
                WireFormat.require(in, Long.BYTES * 2, "ack.ids");
                yield new Command.Ack(queue, in.readLong(), in.readLong());
            }
            case Command.CODE_NACK -> {
                String queue = WireFormat.readString(in, "nack.queue");
                WireFormat.require(in, Long.BYTES, "nack.messageId");
                yield new Command.Nack(queue, in.readLong());
            }
            case Command.CODE_RELEASE -> {
                String queue = WireFormat.readString(in, "release.queue");
                WireFormat.require(in, Long.BYTES, "release.messageId");
                yield new Command.Release(queue, in.readLong());
            }
            case Command.CODE_BEGIN_TRANSACTION -> new Command.BeginTransaction();
            case Command.CODE_COMMIT_TRANSACTION -> {
                WireFormat.require(in, Long.BYTES, "commit.txnId");
                yield new Command.CommitTransaction(in.readLong());
            }
            case Command.CODE_ROLLBACK_TRANSACTION -> {
                WireFormat.require(in, Long.BYTES, "rollback.txnId");
                yield new Command.RollbackTransaction(in.readLong());
            }
            case Command.CODE_PREPARE_TRANSACTION -> {
                WireFormat.require(in, Long.BYTES, "prepare.txnId");
                long txnId = in.readLong();
                yield new Command.PrepareTransaction(txnId, WireFormat.readXid(in, "prepare.xid"));
            }
            case Command.CODE_COMMIT_PREPARED ->
                    new Command.CommitPrepared(WireFormat.readXid(in, "commitPrepared.xid"));
            case Command.CODE_ROLLBACK_PREPARED ->
                    new Command.RollbackPrepared(WireFormat.readXid(in, "rollbackPrepared.xid"));
            case Command.CODE_PREPARED_TRANSACTIONS -> new Command.PreparedTransactions();
            case Command.CODE_QUEUE_STATS ->
                    new Command.QueueStats(WireFormat.readString(in, "queueStats.queue"));
            case Command.CODE_PING -> new Command.Ping();
            case Command.CODE_PURGE_QUEUE ->
                    new Command.PurgeQueue(WireFormat.readString(in, "purgeQueue.queue"));
            case Command.CODE_DELETE_QUEUE ->
                    new Command.DeleteQueue(WireFormat.readString(in, "deleteQueue.queue"));
            case Command.CODE_REQUEUE -> {
                String queue = WireFormat.readString(in, "requeue.queue");
                String target = WireFormat.readString(in, "requeue.target");
                WireFormat.require(in, Integer.BYTES, "requeue.max");
                yield new Command.Requeue(queue, target, in.readInt(),
                        WireFormat.readString(in, "requeue.after"));
            }
            case Command.CODE_BROKER_INFO -> new Command.BrokerInfo();
            case Command.CODE_SUBSCRIPTION_STATS -> new Command.SubscriptionStats();
            case Command.CODE_PRUNE_LOG -> new Command.PruneLog();
            case Command.CODE_RELOAD_SECURITY -> new Command.ReloadSecurity();
            case Command.CODE_FETCH_RECORDS -> {
                String replicaId = WireFormat.readString(in, "fetchRecords.replicaId");
                WireFormat.require(in, Long.BYTES * 3 + Integer.BYTES, "fetchRecords.position");
                long fromSequence = in.readLong();
                long lastEpoch = in.readLong();
                int maxRecords = in.readInt();
                long waitMillis = in.readLong();
                if (fromSequence < 0 || lastEpoch < 0 || waitMillis < 0) {
                    throw new ProtocolException("fetchRecords: negative sequence, epoch or wait");
                }
                int logFormat = readLogFormat(in, "fetchRecords.logFormat");
                long epoch = 0L;
                String lastLeader = "";
                if (version >= Protocol.V13) {
                    WireFormat.require(in, Long.BYTES, "fetchRecords.epoch");
                    epoch = in.readLong();
                    if (epoch < 0) {
                        throw new ProtocolException("fetchRecords: negative epoch " + epoch);
                    }
                    lastLeader = WireFormat.readString(in, "fetchRecords.lastLeader");
                }
                // Clamped rather than refused: a replica asking for more than the cap is not
                // misbehaving, and the leader deciding how much to send is the leader's business.
                yield new Command.FetchRecords(replicaId, fromSequence, lastEpoch,
                        Math.min(Math.max(maxRecords, 1), Protocol.MAX_FETCH_RECORDS), waitMillis,
                        logFormat, epoch, lastLeader);
            }
            case Command.CODE_REQUEST_VOTE -> {
                String candidateId = WireFormat.readString(in, "requestVote.candidateId");
                WireFormat.require(in, Long.BYTES * 3 + 1, "requestVote.position");
                long epoch = in.readLong();
                long lastSequence = in.readLong();
                long lastEpoch = in.readLong();
                boolean preVote = WireFormat.readBoolean(in);
                if (epoch <= 0 || lastSequence < 0 || lastEpoch < 0) {
                    throw new ProtocolException("requestVote: implausible epoch or position");
                }
                yield new Command.RequestVote(candidateId, epoch, lastSequence, lastEpoch, preVote);
            }
            case Command.CODE_PROMOTE -> {
                WireFormat.require(in, 1, "promote.force");
                yield new Command.Promote(WireFormat.readBoolean(in));
            }
            case Command.CODE_CHANGE_MEMBERSHIP -> {
                WireFormat.require(in, 1, "changeMembership.add");
                boolean add = WireFormat.readBoolean(in);
                String brokerId = WireFormat.readString(in, "changeMembership.brokerId");
                String host = WireFormat.readString(in, "changeMembership.host");
                WireFormat.require(in, Integer.BYTES, "changeMembership.port");
                int port = in.readInt();
                if (brokerId.isBlank()) {
                    throw new ProtocolException("changeMembership: no broker id");
                }
                if (add && (host.isBlank() || port < 1 || port > 65535)) {
                    // Only when adding: a removal names a broker that is already in the log with an
                    // address of its own, and asking the operator to repeat it would be asking them
                    // to get it right twice.
                    throw new ProtocolException("changeMembership: adding '" + brokerId
                            + "' needs the host and port the other brokers will reach it at, got '"
                            + host + "':" + port);
                }
                yield new Command.ChangeMembership(add, brokerId, host, port);
            }
            case Command.CODE_REPLICATION_STATUS -> new Command.ReplicationStatus();
            default -> throw new ProtocolException("unknown command code 0x"
                    + Integer.toHexString(type & 0xFF));
        };
        if (type != Command.CODE_CONNECT) {
            requireNothingLeft(in, command);
        }
        return new CommandEnvelope(correlationId, command);
    }

    /** Decodes one frame, length prefix already stripped. */
    public ResponseEnvelope decodeResponse(ByteBuf in) {
        WireFormat.require(in, Protocol.HEADER_BYTES, "frame header");
        byte type = in.readByte();
        readAndCheckFlags(in);
        int correlationId = in.readInt();

        Response response = switch (type) {
            case Response.CODE_CONNECTED -> {
                WireFormat.require(in, Integer.BYTES, "connected.protocolVersion");
                yield new Response.Connected(in.readInt(),
                        WireFormat.readString(in, "connected.sessionId"));
            }
            case Response.CODE_OK -> new Response.Ok();
            case Response.CODE_PUT_ACCEPTED -> {
                WireFormat.require(in, Long.BYTES, "putAccepted.messageId");
                yield new Response.PutAccepted(in.readLong());
            }
            case Response.CODE_DELIVERED -> {
                WireFormat.require(in, Long.BYTES, "delivered.messageId");
                long messageId = in.readLong();
                String queue = WireFormat.readString(in, "delivered.queue");
                WireFormat.require(in, 1 + Long.BYTES * 2 + Integer.BYTES * 2, "delivered.header");
                byte priority = in.readByte();
                long enqueueTime = in.readLong();
                long expiryTime = in.readLong();
                int redeliveryCount = in.readInt();
                int abandonedCount = in.readInt();
                Map<String, PropertyValue> properties = WireFormat.readProperties(in, "delivered.properties");
                yield new Response.Delivered(messageId, queue, priority, enqueueTime, expiryTime,
                        redeliveryCount, abandonedCount, properties,
                        WireFormat.readBytes(in, "delivered.body", Protocol.MAX_BODY_BYTES));
            }
            case Response.CODE_PUBLISHED -> {
                WireFormat.require(in, Integer.BYTES, "published.delivered");
                int delivered = in.readInt();
                if (delivered < 0) {
                    throw new ProtocolException(
                            "published.delivered: negative count " + delivered);
                }
                yield new Response.Published(delivered);
            }
            case Response.CODE_SUBSCRIBED -> new Response.Subscribed(
                    WireFormat.readString(in, "subscribed.subscription"),
                    WireFormat.readString(in, "subscribed.queue"));
            case Response.CODE_NO_MESSAGE -> new Response.NoMessage();
            case Response.CODE_TRANSACTION_BEGUN -> {
                WireFormat.require(in, Long.BYTES, "transactionBegun.txnId");
                yield new Response.TransactionBegun(in.readLong());
            }
            case Response.CODE_STATS -> {
                WireFormat.require(in, Integer.BYTES, "stats.count");
                int count = in.readInt();
                if (count < 0) {
                    throw new ProtocolException("stats.count: negative count " + count);
                }
                List<Response.QueueDepth> queues = new ArrayList<>(Math.min(count, 1024));
                for (int i = 0; i < count; i++) {
                    String queue = WireFormat.readString(in, "stats.queue");
                    WireFormat.require(in, 1 + Integer.BYTES * 4 + Long.BYTES * 2, "stats.counters");
                    queues.add(new Response.QueueDepth(queue, WireFormat.readBoolean(in),
                            in.readInt(), in.readInt(), in.readInt(), in.readInt(),
                            in.readLong(), in.readLong()));
                }
                yield new Response.Stats(queues);
            }
            case Response.CODE_SUBSCRIPTIONS -> {
                WireFormat.require(in, Integer.BYTES, "subscriptions.count");
                int count = in.readInt();
                if (count < 0) {
                    throw new ProtocolException("subscriptions.count: negative count " + count);
                }
                List<Response.SubscriptionInfo> subscriptions =
                        new ArrayList<>(Math.min(count, 1024));
                for (int i = 0; i < count; i++) {
                    String name = WireFormat.readString(in, "subscriptions.name");
                    String filter = WireFormat.readString(in, "subscriptions.filter");
                    String selector = WireFormat.readString(in, "subscriptions.selector");
                    WireFormat.require(in, 1, "subscriptions.durable");
                    boolean durable = WireFormat.readBoolean(in);
                    String queue = WireFormat.readString(in, "subscriptions.queue");
                    WireFormat.require(in, Integer.BYTES * 2, "subscriptions.counters");
                    subscriptions.add(new Response.SubscriptionInfo(name, filter, selector, durable,
                            queue, in.readInt(), in.readInt()));
                }
                yield new Response.Subscriptions(subscriptions);
            }
            case Response.CODE_PREPARED_TRANSACTIONS -> {
                WireFormat.require(in, Integer.BYTES, "preparedTransactions.count");
                int count = in.readInt();
                if (count < 0) {
                    throw new ProtocolException(
                            "preparedTransactions.count: negative count " + count);
                }
                List<Xid> branches = new ArrayList<>(Math.min(count, 1024));
                for (int i = 0; i < count; i++) {
                    branches.add(WireFormat.readXid(in, "preparedTransactions.xid"));
                }
                yield new Response.PreparedTransactions(branches);
            }
            case Response.CODE_PONG -> new Response.Pong();
            case Response.CODE_PURGED -> {
                WireFormat.require(in, Long.BYTES, "purged.messagesRemoved");
                yield new Response.Purged(in.readLong());
            }
            case Response.CODE_BROKER_INFO -> {
                String release = WireFormat.readString(in, "brokerInfo.version");
                WireFormat.require(in, Integer.BYTES * 6 + Long.BYTES * 10 + 2, "brokerInfo.counters");
                int newest = in.readInt();
                yield new Response.BrokerInfo(release, newest, in.readLong(), in.readInt(),
                        in.readLong(), in.readLong(), in.readInt(), in.readInt(), in.readInt(),
                        in.readLong(), in.readLong(), in.readLong(), in.readInt(),
                        in.readLong(), in.readLong(), in.readLong(), in.readLong(),
                        WireFormat.readBoolean(in), WireFormat.readBoolean(in),
                        // A broker that knows of these two and agreed version 12 agreed it with a
                        // client that does not. So a client which gets here at version 12 is talking
                        // to a 0.1.x broker, and that speaks one version.
                        version >= Protocol.V13
                                ? readAtLeastOne(in, "brokerInfo.oldestProtocolVersion")
                                : newest,
                        readLogFormat(in, "brokerInfo.logFormat"));
            }
            case Response.CODE_PRUNED -> {
                WireFormat.require(in, Long.BYTES * 3 + Integer.BYTES * 2, "pruned.counters");
                yield new Response.Pruned(in.readLong(), in.readInt(), in.readLong(),
                        in.readInt(), in.readLong());
            }
            case Response.CODE_RECORDS -> {
                WireFormat.require(in, Long.BYTES * 3 + Integer.BYTES, "records.header");
                long epoch = in.readLong();
                long fromSequence = in.readLong();
                long leaderNextSequence = in.readLong();
                int count = in.readInt();
                if (count < 0 || count > Protocol.MAX_FETCH_RECORDS) {
                    throw new ProtocolException("records.count: implausible count " + count);
                }
                List<byte[]> records = new ArrayList<>(Math.min(count, 256));
                for (int i = 0; i < count; i++) {
                    records.add(WireFormat.readBytes(in, "records.record", Protocol.MAX_FRAME_BYTES));
                }
                yield new Response.Records(epoch, fromSequence, leaderNextSequence, records);
            }
            case Response.CODE_REQUEUED -> {
                WireFormat.require(in, Integer.BYTES * 8, "requeued.counts");
                yield new Response.Requeued(in.readInt(), in.readInt(), in.readInt(), in.readInt(),
                        in.readInt(), in.readInt(), in.readInt(), in.readInt(),
                        WireFormat.readString(in, "requeued.next"));
            }
            case Response.CODE_PROMOTED -> {
                WireFormat.require(in, Long.BYTES * 2, "promoted.epoch");
                yield new Response.Promoted(in.readLong(), in.readLong());
            }
            case Response.CODE_MEMBERSHIP -> {
                WireFormat.require(in, 1, "membership.succeeded");
                boolean succeeded = WireFormat.readBoolean(in);
                String detail = WireFormat.readString(in, "membership.detail");
                List<String> members = readStrings(in, "membership.members");
                List<String> leaving = readStrings(in, "membership.membersLeaving");
                yield new Response.Membership(succeeded, detail, members, leaving);
            }
            case Response.CODE_REPLICATION -> {
                String role = WireFormat.readString(in, "replication.role");
                WireFormat.require(in, Long.BYTES, "replication.epoch");
                long epoch = in.readLong();
                String leaderId = WireFormat.readString(in, "replication.leaderId");
                WireFormat.require(in, Long.BYTES + 1 + Integer.BYTES, "replication.counters");
                long nextSequence = in.readLong();
                boolean acceptingWrites = WireFormat.readBoolean(in);
                int minimumReplicas = in.readInt();
                String state = WireFormat.readString(in, "replication.state");
                String votedFor = WireFormat.readString(in, "replication.votedFor");
                WireFormat.require(in, Integer.BYTES * 2 + Long.BYTES, "replication.cluster");
                int clusterSize = in.readInt();
                long lastEpoch = in.readLong();
                int count = in.readInt();
                if (count < 0) {
                    throw new ProtocolException("replication.replicas: negative count " + count);
                }
                List<Response.ReplicaPosition> replicas = new ArrayList<>(Math.min(count, 64));
                for (int i = 0; i < count; i++) {
                    String replicaId = WireFormat.readString(in, "replication.replicaId");
                    WireFormat.require(in, Long.BYTES * 2 + 1, "replication.replicaPosition");
                    replicas.add(new Response.ReplicaPosition(replicaId, in.readLong(),
                            in.readLong(), WireFormat.readBoolean(in)));
                }
                yield new Response.Replication(role, epoch, leaderId, nextSequence,
                        acceptingWrites, minimumReplicas, state, votedFor, clusterSize, lastEpoch,
                        replicas);
            }
            case Response.CODE_VOTE -> {
                WireFormat.require(in, Long.BYTES + 1, "vote.epoch");
                long epoch = in.readLong();
                boolean granted = WireFormat.readBoolean(in);
                yield new Response.Vote(epoch, granted,
                        WireFormat.readString(in, "vote.voterId"),
                        WireFormat.readString(in, "vote.reason"),
                        readLogFormat(in, "vote.logFormat"));
            }
            case Response.CODE_LOG_MISMATCH -> {
                WireFormat.require(in, Long.BYTES * 3, "logMismatch");
                long epoch = in.readLong();
                long resumeFromSequence = in.readLong();
                long leaderNextSequence = in.readLong();
                boolean discardEpoch = false;
                if (version >= Protocol.V13) {
                    WireFormat.require(in, 1, "logMismatch.discardEpoch");
                    discardEpoch = WireFormat.readBoolean(in);
                }
                yield new Response.LogMismatch(epoch, resumeFromSequence, leaderNextSequence,
                        discardEpoch);
            }
            case Response.CODE_RESEED -> {
                WireFormat.require(in, Long.BYTES * 4, "reseed");
                yield new Response.Reseed(in.readLong(), in.readLong(), in.readLong(), in.readLong());
            }
            case Response.CODE_ERROR -> {
                WireFormat.require(in, Integer.BYTES, "error.code");
                yield new Response.Error(ErrorCode.fromWireValue(in.readInt()),
                        WireFormat.readString(in, "error.message"));
            }
            default -> throw new ProtocolException("unknown response code 0x"
                    + Integer.toHexString(type & 0xFF));
        };
        if (type != Response.CODE_CONNECTED && type != Response.CODE_ERROR) {
            requireNothingLeft(in, response);
        }
        return new ResponseEnvelope(correlationId, response);
    }

    /** The newest log format a broker reads, as it states it or, before version 13, as is known. */
    private int readLogFormat(ByteBuf in, String what) {
        if (version < Protocol.V13) {
            return Protocol.LOG_FORMAT_BEFORE_IT_WAS_STATED;
        }
        return readAtLeastOne(in, what);
    }

    private static int readAtLeastOne(ByteBuf in, String what) {
        WireFormat.require(in, Integer.BYTES, what);
        int number = in.readInt();
        if (number < 1) {
            throw new ProtocolException(what + ": expected at least 1, got " + number);
        }
        return number;
    }

    /**
     * Refuses a frame that goes on after its last field.
     *
     * <p>Two ends that have agreed a version agree on where each frame stops, so more of it means one
     * of them changed a frame and did not change the version. Read past in silence, that is a field
     * lost with nothing to show for it. Version 12 never checked, and frames of version 12 are still
     * read as leniently as its own releases read them. The three frames of the handshake are never
     * checked, because what follows their last known field is how a later release adds to them.
     */
    private void requireNothingLeft(ByteBuf in, Object frame) {
        if (version >= Protocol.V13 && in.isReadable()) {
            throw new ProtocolException(in.readableBytes() + " bytes left over after a "
                    + frame.getClass().getSimpleName() + " in protocol version " + version);
        }
    }

    /**
     * Writes the mechanism and whatever it needs.
     *
     * <p>The mechanism byte comes first so a reader knows how much to expect before it reads any of
     * it, and so a broker can refuse a mechanism without parsing a credential it will not use.
     */
    private static void encodeCredentials(ByteBuf out, Credentials credentials) {
        out.writeByte(credentials.mechanism());
        switch (credentials) {
            case Credentials.Anonymous ignored -> { }
            case Credentials.Password password -> {
                WireFormat.writeString(out, password.username());
                byte[] secret = password.passwordBytes();
                try {
                    WireFormat.writeBytes(out, secret);
                } finally {
                    // The frame now holds the only copy that has to exist.
                    java.util.Arrays.fill(secret, (byte) 0);
                }
            }
        }
    }

    private static Credentials decodeCredentials(ByteBuf in) {
        WireFormat.require(in, 1, "connect.mechanism");
        byte mechanism = in.readByte();
        return switch (mechanism) {
            case Credentials.MECHANISM_ANONYMOUS -> Credentials.anonymous();
            case Credentials.MECHANISM_PASSWORD -> {
                String username = WireFormat.readString(in, "connect.username");
                byte[] secret = WireFormat.readBytes(in, "connect.password", MAX_PASSWORD_BYTES);
                // fromBytes wipes the array it is given.
                yield Credentials.Password.fromBytes(username, secret);
            }
            default -> throw new ProtocolException(
                    "unknown authentication mechanism " + (mechanism & 0xFF));
        };
    }

    /**
     * A password longer than this is refused before anything is allocated for it. Generous for a
     * passphrase and far below anything worth using as a way to make the broker allocate.
     */
    private static final int MAX_PASSWORD_BYTES = 4096;

    private static void readAndCheckFlags(ByteBuf in) {
        byte flags = in.readByte();
        if (flags != 0) {
            // Refusing unknown flags keeps the option of giving them meaning later without an older
            // server misreading a frame that relies on them.
            throw new ProtocolException(
                    "flags must be zero, got 0x" + Integer.toHexString(flags & 0xFF));
        }
    }

    /**
     * A bounded list of short strings, used for the two halves of a membership.
     *
     * <p>Bounded because every length on this wire is: a count read off a socket decides how many
     * times a loop runs, and a decoder that trusts one can be made to allocate whatever a sender
     * says. The cap is far above any cluster worth running and far below anything that costs
     * memory.
     */
    private static final int MAX_MEMBERS = 1024;

    private static void writeStrings(io.netty.buffer.ByteBuf out, List<String> values) {
        out.writeInt(values.size());
        for (String value : values) {
            WireFormat.writeString(out, value);
        }
    }

    private static List<String> readStrings(io.netty.buffer.ByteBuf in, String what) {
        WireFormat.require(in, Integer.BYTES, what + ".count");
        int count = in.readInt();
        if (count < 0 || count > MAX_MEMBERS) {
            throw new ProtocolException(what + ": implausible count " + count);
        }
        List<String> values = new ArrayList<>(Math.min(count, 16));
        for (int i = 0; i < count; i++) {
            values.add(WireFormat.readString(in, what));
        }
        return values;
    }

}
