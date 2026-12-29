package com.relaymq.core.wal;

import com.relaymq.api.PropertyType;
import com.relaymq.api.PropertyValue;

import com.relaymq.core.Membership;
import com.relaymq.api.txn.Xid;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts {@link LogRecord} values to and from their on-disk byte form.
 *
 * <p>The encoding is a one byte discriminator followed by a type specific payload. Strings are
 * length prefixed UTF-8 rather than {@code DataOutput#writeUTF} so that message properties are not
 * silently capped at 64 KiB. Everything is big endian.
 *
 * <p>This format is versioned by the segment header, not per record; see
 * {@link LogSegment#FORMAT_VERSION}. A reader that does not recognise a discriminator fails loudly
 * instead of skipping, because silently ignoring a record would corrupt the recovered queue state.
 */
public final class RecordCodec {

    static final byte TYPE_PUT = 1;
    static final byte TYPE_ACK = 2;
    static final byte TYPE_REDELIVER = 3;
    static final byte TYPE_TXN_COMMIT = 4;
    static final byte TYPE_TXN_ROLLBACK = 5;
    static final byte TYPE_QUEUE_DEFINE = 6;
    static final byte TYPE_QUEUE_PURGE = 7;
    static final byte TYPE_QUEUE_DELETE = 8;
    static final byte TYPE_EPOCH_BEGIN = 9;
    static final byte TYPE_DELIVERY_SETTLED = 10;
    static final byte TYPE_MEMBERSHIP = 11;
    static final byte TYPE_PUBLISH = 12;
    static final byte TYPE_SUBSCRIPTION_CREATE = 13;
    static final byte TYPE_SUBSCRIPTION_DELETE = 14;
    static final byte TYPE_TXN_PREPARE = 15;

    private RecordCodec() {
    }

    /** Encodes a record as discriminator plus payload. The framing is added by {@link LogSegment}. */
    public static byte[] encode(LogRecord record) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(256);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            switch (record) {
                case LogRecord.Put r -> {
                    out.writeByte(TYPE_PUT);
                    out.writeLong(r.txnId());
                    out.writeLong(r.messageId());
                    writeString(out, r.queue());
                    out.writeByte(r.priority());
                    out.writeLong(r.enqueueTime());
                    out.writeLong(r.expiryTime());
                    out.writeInt(r.redeliveryCount());
                    writeProperties(out, r.properties());
                    out.writeInt(r.body().length);
                    out.write(r.body());
                    writeDeliveryKey(out, r.deliveryKey());
                    out.writeInt(r.abandonedCount());
                }
                case LogRecord.Ack r -> {
                    out.writeByte(TYPE_ACK);
                    out.writeLong(r.txnId());
                    writeString(out, r.queue());
                    out.writeLong(r.messageId());
                }
                case LogRecord.Redeliver r -> {
                    out.writeByte(TYPE_REDELIVER);
                    writeString(out, r.queue());
                    out.writeLong(r.messageId());
                    out.writeInt(r.redeliveryCount());
                    out.writeInt(r.abandonedCount());
                }
                case LogRecord.TxnPrepare r -> {
                    out.writeByte(TYPE_TXN_PREPARE);
                    out.writeLong(r.txnId());
                    out.writeInt(r.xid().formatId());
                    // Length-prefixed, both of them. XA caps each at 64 bytes, so a byte would do
                    // for the length, but a short costs one more byte per prepare and means a
                    // reader never has to care whether the cap was enforced by the writer.
                    writeBytes(out, r.xid().globalTransactionId());
                    writeBytes(out, r.xid().branchQualifier());
                }
                case LogRecord.TxnCommit r -> {
                    out.writeByte(TYPE_TXN_COMMIT);
                    out.writeLong(r.txnId());
                }
                case LogRecord.TxnRollback r -> {
                    out.writeByte(TYPE_TXN_ROLLBACK);
                    out.writeLong(r.txnId());
                }
                case LogRecord.QueueDefine r -> {
                    out.writeByte(TYPE_QUEUE_DEFINE);
                    writeString(out, r.queue());
                    out.writeInt(r.maxRedelivery());
                    writeString(out, r.deadLetterQueue());
                    out.writeLong(r.visibilityTimeoutMillis());
                    // Appended, so a define written by an older build still reads: see
                    // readTrailingInt. That is why this is not next to maxRedelivery, where it
                    // belongs by meaning.
                    out.writeInt(r.maxAbandoned());
                }
                case LogRecord.QueuePurge r -> {
                    out.writeByte(TYPE_QUEUE_PURGE);
                    writeString(out, r.queue());
                }
                case LogRecord.QueueDelete r -> {
                    out.writeByte(TYPE_QUEUE_DELETE);
                    writeString(out, r.queue());
                }
                case LogRecord.DeliverySettled r -> {
                    out.writeByte(TYPE_DELIVERY_SETTLED);
                    writeDeliveryKey(out, r.deliveryKey());
                }
                case LogRecord.EpochBegin r -> {
                    out.writeByte(TYPE_EPOCH_BEGIN);
                    out.writeLong(r.epoch());
                    writeString(out, r.leaderId());
                }
                case LogRecord.MembershipChange r -> {
                    out.writeByte(TYPE_MEMBERSHIP);
                    writeMembers(out, r.membership().current());
                    writeMembers(out, r.membership().previous());
                }
                case LogRecord.Publish r -> {
                    out.writeByte(TYPE_PUBLISH);
                    out.writeLong(r.txnId());
                    writeString(out, r.topic());
                    out.writeByte(r.priority());
                    out.writeLong(r.enqueueTime());
                    out.writeLong(r.expiryTime());
                    writeProperties(out, r.properties());
                    out.writeInt(r.body().length);
                    out.write(r.body());
                    out.writeInt(r.fanout().size());
                    for (LogRecord.Publish.Fanout entry : r.fanout()) {
                        writeString(out, entry.subscription());
                        out.writeLong(entry.messageId());
                    }
                }
                case LogRecord.SubscriptionCreate r -> {
                    out.writeByte(TYPE_SUBSCRIPTION_CREATE);
                    writeString(out, r.name());
                    writeString(out, r.topicFilter());
                    writeString(out, r.selector());
                }
                case LogRecord.SubscriptionDelete r -> {
                    out.writeByte(TYPE_SUBSCRIPTION_DELETE);
                    writeString(out, r.name());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("encoding a record to a byte array cannot fail", e);
        }
        return bytes.toByteArray();
    }

    /** Decodes discriminator plus payload back into a record. */
    public static LogRecord decode(byte[] frame, int offset, int length) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(frame, offset, length));
        byte type = in.readByte();
        LogRecord record = switch (type) {
            case TYPE_PUT -> decodePut(in);
            case TYPE_ACK -> new LogRecord.Ack(in.readLong(), readString(in), in.readLong());
            case TYPE_REDELIVER -> new LogRecord.Redeliver(readString(in), in.readLong(),
                    in.readInt(), readTrailingInt(in, 0));
            case TYPE_TXN_PREPARE -> {
                long txnId = in.readLong();
                int formatId = in.readInt();
                byte[] global = readBytes(in, "global transaction id");
                byte[] branch = readBytes(in, "branch qualifier");
                try {
                    yield new LogRecord.TxnPrepare(txnId, new Xid(formatId, global, branch));
                } catch (IllegalArgumentException e) {
                    // The Xid's own rules, applied to bytes off the disk. A record that breaks them
                    // was not written by this broker, so it is corruption rather than a bad caller.
                    throw new CorruptLogException(
                            "a prepare record named an unusable branch: " + e.getMessage(), e);
                }
            }
            case TYPE_TXN_COMMIT -> new LogRecord.TxnCommit(in.readLong());
            case TYPE_TXN_ROLLBACK -> new LogRecord.TxnRollback(in.readLong());
            case TYPE_QUEUE_DEFINE -> {
                String queue = readString(in);
                int maxRedelivery = in.readInt();
                String deadLetterQueue = readString(in);
                long visibilityTimeoutMillis = in.readLong();
                yield new LogRecord.QueueDefine(queue, maxRedelivery,
                        readTrailingInt(in, LogRecord.QueueDefine.UNRECORDED),
                        deadLetterQueue, visibilityTimeoutMillis);
            }
            case TYPE_QUEUE_PURGE -> new LogRecord.QueuePurge(readString(in));
            case TYPE_QUEUE_DELETE -> new LogRecord.QueueDelete(readString(in));
            case TYPE_EPOCH_BEGIN -> new LogRecord.EpochBegin(in.readLong(), readString(in));
            case TYPE_DELIVERY_SETTLED -> {
                DeliveryKey key = readDeliveryKey(in);
                if (key == null) {
                    throw new CorruptLogException("a delivery-settled record named no delivery");
                }
                yield new LogRecord.DeliverySettled(key);
            }
            case TYPE_MEMBERSHIP -> {
                List<Membership.Member> current = readMembers(in);
                List<Membership.Member> previous = readMembers(in);
                yield new LogRecord.MembershipChange(new Membership(current, previous));
            }
            case TYPE_PUBLISH -> decodePublish(in);
            case TYPE_SUBSCRIPTION_CREATE -> new LogRecord.SubscriptionCreate(
                    readString(in), readString(in), readString(in));
            case TYPE_SUBSCRIPTION_DELETE -> new LogRecord.SubscriptionDelete(readString(in));
            default -> throw new CorruptLogException("unknown record type " + type);
        };
        if (in.available() > 0) {
            // Every decoder above reads to the end of what this build writes, so bytes left over
            // are a field this build has never heard of. Reading the record without it is the
            // quiet way to be wrong: the record parses, the broker carries on, and whatever the
            // field meant is dropped. A segment stamped with a newer format is refused at its
            // header long before this, so on replay this is damage; from a leader, it is how a
            // replica on an older release finds out, and applyReplicated says so.
            throw new CorruptLogException("a record of type " + type + " has " + in.available()
                    + " byte(s) after the last field this build reads");
        }
        return record;
    }

    private static LogRecord.Put decodePut(DataInputStream in) throws IOException {
        long txnId = in.readLong();
        long messageId = in.readLong();
        String queue = readString(in);
        byte priority = in.readByte();
        long enqueueTime = in.readLong();
        long expiryTime = in.readLong();
        int redeliveryCount = in.readInt();
        Map<String, PropertyValue> props = readProperties(in);
        int bodyLength = in.readInt();
        if (bodyLength < 0) {
            throw new CorruptLogException("negative body length " + bodyLength);
        }
        byte[] body = in.readNBytes(bodyLength);
        if (body.length != bodyLength) {
            throw new CorruptLogException("truncated body: wanted " + bodyLength + " got " + body.length);
        }
        DeliveryKey deliveryKey = readDeliveryKey(in);
        return new LogRecord.Put(txnId, messageId, queue, priority, enqueueTime, expiryTime,
                redeliveryCount, props, body, deliveryKey, readTrailingInt(in, 0));
    }

    private static LogRecord.Publish decodePublish(DataInputStream in) throws IOException {
        long txnId = in.readLong();
        String topic = readString(in);
        byte priority = in.readByte();
        long enqueueTime = in.readLong();
        long expiryTime = in.readLong();
        Map<String, PropertyValue> props = readProperties(in);
        int bodyLength = in.readInt();
        if (bodyLength < 0) {
            throw new CorruptLogException("negative body length " + bodyLength);
        }
        byte[] body = in.readNBytes(bodyLength);
        if (body.length != bodyLength) {
            throw new CorruptLogException("truncated body: wanted " + bodyLength
                    + " got " + body.length);
        }
        int entries = in.readInt();
        if (entries <= 0) {
            // Zero is as wrong as negative here: a publication with no subscriptions is never
            // written, so a record claiming none is damage rather than an empty delivery.
            throw new CorruptLogException("a publish record claims " + entries
                    + " subscriptions, and every one that is written has at least one");
        }
        // Each entry costs at least five bytes -- a one byte length, one character of name, and
        // eight for the id -- so a count that could not fit in what is left is a corrupt length
        // rather than an allocation to attempt.
        if (entries > in.available() / 5 + 1) {
            throw new CorruptLogException("a publish record claims " + entries
                    + " subscriptions, which cannot fit in the " + in.available()
                    + " byte(s) that follow");
        }
        List<LogRecord.Publish.Fanout> fanout = new ArrayList<>(entries);
        for (int i = 0; i < entries; i++) {
            fanout.add(new LogRecord.Publish.Fanout(readString(in), in.readLong()));
        }
        return new LogRecord.Publish(txnId, topic, priority, enqueueTime, expiryTime, props, body,
                fanout);
    }

    /** How many bytes {@code properties} come to when a record or a frame carries them. */
    public static long encodedSize(Map<String, PropertyValue> properties) {
        long bytes = Integer.BYTES;
        for (Map.Entry<String, PropertyValue> e : properties.entrySet()) {
            bytes += encodedSize(e.getKey()) + 1 + switch (e.getValue()) {
                case PropertyValue.BooleanValue v -> 1;
                case PropertyValue.ByteValue v -> Byte.BYTES;
                case PropertyValue.ShortValue v -> Short.BYTES;
                case PropertyValue.IntValue v -> Integer.BYTES;
                case PropertyValue.LongValue v -> Long.BYTES;
                case PropertyValue.FloatValue v -> Float.BYTES;
                case PropertyValue.DoubleValue v -> Double.BYTES;
                case PropertyValue.StringValue v -> encodedSize(v.value());
            };
        }
        return bytes;
    }

    /** How many bytes a string comes to, counted without encoding it. */
    public static long encodedSize(String value) {
        long bytes = Integer.BYTES;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            // Half of a pair is two of the four bytes the pair comes to. One without its other half
            // is written as a single '?', and is counted here as two: over, never under.
            bytes += c < 0x80 ? 1 : c < 0x800 || Character.isSurrogate(c) ? 2 : 3;
        }
        return bytes;
    }

    /** How many bytes a delivery key comes to, or nothing if there is none. */
    public static long encodedSize(DeliveryKey key) {
        return key == null ? 0 : encodedSize(key.sender()) + encodedSize(key.link())
                + Integer.BYTES + key.tagNoCopy().length;
    }

    /**
     * Writes message properties: a count, then each name, its type code and its value.
     *
     * <p>The type code is what makes a selector answerable. A property whose type was dropped on the
     * way to disk comes back a string, and {@code "2" > 1} is false where {@code 2 > 1} is true, so a
     * recovered broker would answer the same selector differently from the one that took the put.
     * See {@link com.relaymq.api.PropertyType}.
     *
     * <p>Values go down in their natural width rather than as text. For the floating point types
     * that is also the only exact encoding: a {@code float} written as its four bytes reads back the
     * same float, whereas text has to be rendered and re-parsed.
     */
    private static void writeProperties(DataOutputStream out, Map<String, PropertyValue> props)
            throws IOException {
        out.writeInt(props.size());
        for (Map.Entry<String, PropertyValue> e : props.entrySet()) {
            writeString(out, e.getKey());
            PropertyValue value = e.getValue();
            out.writeByte(value.type().code());
            switch (value) {
                case PropertyValue.BooleanValue v -> out.writeBoolean(v.value());
                case PropertyValue.ByteValue v -> out.writeByte(v.value());
                case PropertyValue.ShortValue v -> out.writeShort(v.value());
                case PropertyValue.IntValue v -> out.writeInt(v.value());
                case PropertyValue.LongValue v -> out.writeLong(v.value());
                case PropertyValue.FloatValue v -> out.writeFloat(v.value());
                case PropertyValue.DoubleValue v -> out.writeDouble(v.value());
                case PropertyValue.StringValue v -> writeString(out, v.value());
            }
        }
    }

    private static Map<String, PropertyValue> readProperties(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            throw new CorruptLogException("negative property count " + count);
        }
        Map<String, PropertyValue> props = new LinkedHashMap<>(Math.max(4, count * 2));
        for (int i = 0; i < count; i++) {
            String name = readString(in);
            props.put(name, readPropertyValue(in, name));
        }
        return props;
    }

    private static PropertyValue readPropertyValue(DataInputStream in, String name) throws IOException {
        byte code = in.readByte();
        PropertyType type;
        try {
            type = PropertyType.ofCode(code);
        } catch (IllegalArgumentException e) {
            // A code this broker does not know is damage, not a newer format to skip over: the value
            // behind it has an unknown width, so there is no way to read past it to the body.
            throw new CorruptLogException(
                    "property " + name + " has unknown type code " + code);
        }
        return switch (type) {
            case BOOLEAN -> PropertyValue.of(in.readBoolean());
            case BYTE -> PropertyValue.of(in.readByte());
            case SHORT -> PropertyValue.of(in.readShort());
            case INT -> PropertyValue.of(in.readInt());
            case LONG -> PropertyValue.of(in.readLong());
            case FLOAT -> PropertyValue.of(in.readFloat());
            case DOUBLE -> PropertyValue.of(in.readDouble());
            case STRING -> PropertyValue.of(readString(in));
        };
    }

    /**
     * Writes a delivery key, or one byte saying there is none.
     *
     * <p>A flag rather than an empty string, because 'no key' and 'a key with empty parts' are
     * different and only one of them is legal.
     */
    private static void writeDeliveryKey(DataOutputStream out, DeliveryKey key) throws IOException {
        if (key == null) {
            out.writeByte(0);
            return;
        }
        out.writeByte(1);
        writeString(out, key.sender());
        writeString(out, key.link());
        byte[] tag = key.tagNoCopy();
        out.writeInt(tag.length);
        out.write(tag);
    }

    /**
     * Reads a delivery key, treating the end of the payload as 'none'.
     *
     * <p>The end-of-payload case is what lets a broker carrying this change open a log written
     * before it, with no migration -- for a field that is absent from almost every record anyway.
     */
    /**
     * Reads a field added to the end of a record type after that type was already being written.
     *
     * <p>Same device as {@link #readDeliveryKey}: a record written by an older build simply ends
     * here, and gets the default. This is how every change to a record is made, so that one decoder
     * reads every format this build opens and an upgrade rewrites nothing.
     *
     * <p>It is half of the arrangement. The device lets a newer build read an older record; it does
     * nothing to stop an older build reading a newer one, which it would do happily, dropping the
     * field. That half is {@link LogSegment#FORMAT_VERSION}, raised with every field added here.
     *
     * @param absent what a record written before this field existed should be read as
     */
    private static int readTrailingInt(DataInputStream in, int absent) throws IOException {
        if (in.available() < Integer.BYTES) {
            return absent;
        }
        return in.readInt();
    }

    private static DeliveryKey readDeliveryKey(DataInputStream in) throws IOException {
        if (in.available() == 0) {
            return null;
        }
        if (in.readByte() == 0) {
            return null;
        }
        String sender = readString(in);
        String link = readString(in);
        int tagLength = in.readInt();
        if (tagLength < 1 || tagLength > DeliveryKey.MAX_TAG_BYTES) {
            throw new CorruptLogException("delivery tag length " + tagLength + " is out of range");
        }
        byte[] tag = in.readNBytes(tagLength);
        if (tag.length != tagLength) {
            throw new CorruptLogException("truncated delivery tag: wanted " + tagLength
                    + " got " + tag.length);
        }
        return new DeliveryKey(sender, link, tag);
    }

    private static void writeMembers(DataOutputStream out, List<Membership.Member> members)
            throws IOException {
        out.writeInt(members.size());
        for (Membership.Member member : members) {
            writeString(out, member.id());
            writeString(out, member.host());
            out.writeInt(member.port());
        }
    }

    /**
     * Reads one of a membership record's two lists.
     *
     * <p>A member that does not survive its own constructor -- a blank id, a port outside the legal
     * range -- is reported as a corrupt log rather than thrown as an argument error. By the time
     * these bytes are being read they are not an argument: they came off a disk, and the question
     * being answered is whether this log can be trusted, which is what {@link CorruptLogException}
     * is for. Letting the constructor's own exception out would have replay fail with a message
     * about a parameter nobody passed.
     */
    private static List<Membership.Member> readMembers(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            throw new CorruptLogException("negative member count " + count);
        }
        List<Membership.Member> members = new ArrayList<>(Math.min(count, 16));
        for (int i = 0; i < count; i++) {
            String id = readString(in);
            String host = readString(in);
            int port = in.readInt();
            try {
                members.add(new Membership.Member(id, host, port));
            } catch (IllegalArgumentException e) {
                throw new CorruptLogException("a membership record is unreadable: " + e.getMessage());
            }
        }
        return members;
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.write(utf8);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            throw new CorruptLogException("negative string length " + length);
        }
        byte[] utf8 = in.readNBytes(length);
        if (utf8.length != length) {
            throw new CorruptLogException("truncated string: wanted " + length + " got " + utf8.length);
        }
        return new String(utf8, StandardCharsets.UTF_8);
    }

    /** An opaque identifier, length-prefixed with a short because XA caps these at 64 bytes. */
    private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
        out.writeShort(value.length);
        out.write(value);
    }

    private static byte[] readBytes(DataInputStream in, String what) throws IOException {
        // readShort is signed, and a length never is. Read unsigned so that a corrupt length comes
        // out as an implausible size rather than a negative one that readNBytes would refuse with a
        // less helpful message.
        int length = in.readUnsignedShort();
        byte[] value = in.readNBytes(length);
        if (value.length != length) {
            throw new CorruptLogException("truncated " + what + ": wanted " + length
                    + " got " + value.length);
        }
        return value;
    }
}
