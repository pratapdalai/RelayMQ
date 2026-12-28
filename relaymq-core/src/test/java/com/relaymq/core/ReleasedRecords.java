package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;
import com.relaymq.core.wal.DeliveryKey;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.RecordCodec;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One of every record a broker writes, and the program that has a released broker write them.
 *
 * <p>{@link ReleasedFormatTest} reads what each release made of this list and expects this list
 * back. The bytes it reads were not produced by the build under test, which is the point: they came
 * from the jars in a published archive, by running {@link #main} with those jars on the class path.
 *
 * <pre>
 *   mvn -q -pl relaymq-core -am test-compile
 *   java -cp "RELEASE/lib/*:relaymq-core/target/test-classes" com.relaymq.core.ReleasedRecords \
 *        relaymq-core/src/test/resources/released/X.Y.Z
 * </pre>
 *
 * <p>(A semicolon in place of the colon on Windows.) Only this class is taken from the build; every
 * class it calls is the release's own. That works for as long as the constructors used here still
 * exist in the release being run, which is the reason this list is built with the longest
 * constructor of each record and nothing cleverer.
 *
 * <h2>Adding a release</h2>
 *
 * <p>Run it against every release that changes {@code LogSegment.FORMAT_VERSION}, once that release
 * is published, and commit the directory it writes. A field added to a record since a fixture was
 * written is not in that fixture, and reads back as its default; say so in the list a fixture is
 * compared with, as {@link ReleasedFormatTest} explains, and never by regenerating an old fixture
 * with a new build -- a fixture a current build wrote proves that a build can read itself.
 */
public final class ReleasedRecords {

    private ReleasedRecords() {
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Every property type there is, at a value its neighbours' widths would get wrong. */
    static Map<String, PropertyValue> everyPropertyType() {
        Map<String, PropertyValue> properties = new LinkedHashMap<>();
        properties.put("flag", PropertyValue.of(true));
        properties.put("tiny", PropertyValue.of((byte) -7));
        properties.put("small", PropertyValue.of((short) -30_000));
        properties.put("retries", PropertyValue.of(2_000_000_000));
        properties.put("total", PropertyValue.of(-9_000_000_000_000_000_000L));
        properties.put("ratio", PropertyValue.of(0.1f));
        properties.put("price", PropertyValue.of(1234.5678901234567d));
        properties.put("région", PropertyValue.of("Zürich \u2014 東京"));
        return properties;
    }

    /** The list. Appended to, never reordered: a fixture is compared with it line for line. */
    static List<LogRecord> all() {
        Membership.Member a = new Membership.Member("broker-a", "10.0.0.1", 7001);
        Membership.Member b = new Membership.Member("broker-b", "broker-b.example.com", 7002);
        Membership.Member c = new Membership.Member("broker-c", "10.0.0.3", 7003);
        Membership.Member d = new Membership.Member("broker-d", "10.0.0.4", 7004);

        List<LogRecord> records = new ArrayList<>();
        // A put as an AMQP sender on a recovering link leaves it: claimed, redelivered, abandoned.
        records.add(new LogRecord.Put(LogRecord.AUTOCOMMIT, 42L, "ORDERS", (byte) 9,
                1_700_000_000_000L, 1_700_000_060_000L, 3, everyPropertyType(),
                utf8("a body, with non-ASCII in it: \u00e9\u00e8 \u2603"),
                DeliveryKey.of("container-1", "sender-link", new byte[] {0, 1, (byte) 0xFF}), 5));
        // And as nearly every put is: in a transaction or not, unclaimed, with nothing optional.
        records.add(new LogRecord.Put(77L, 43L, "ORDERS", (byte) 0, 1L, 0L, 0, Map.of(),
                new byte[0], null, 0));
        records.add(new LogRecord.Ack(LogRecord.AUTOCOMMIT, "ORDERS", 42L));
        records.add(new LogRecord.Ack(77L, "ORDERS", 43L));
        records.add(new LogRecord.Redeliver("ORDERS", 42L, 4, 6));
        records.add(new LogRecord.TxnPrepare(77L, new Xid(0x52454C59,
                new byte[] {1, 2, 3, 4, 5, 6, 7, 8}, new byte[] {9, 10})));
        records.add(new LogRecord.TxnPrepare(78L, new Xid(-1, new byte[] {1}, new byte[0])));
        records.add(new LogRecord.TxnCommit(77L));
        records.add(new LogRecord.TxnRollback(78L));
        records.add(new LogRecord.QueueDefine("ORDERS", 5, 100, "ORDERS.DLQ", 30_000L));
        records.add(new LogRecord.QueueDefine("PLAIN", 0, 0, "", 0L));
        records.add(new LogRecord.QueuePurge("ORDERS"));
        records.add(new LogRecord.QueueDelete("PLAIN"));
        records.add(new LogRecord.EpochBegin(12L, "broker-a"));
        records.add(new LogRecord.DeliverySettled(
                DeliveryKey.of("container-1", "sender-link", new byte[] {0, 1, (byte) 0xFF})));
        records.add(new LogRecord.MembershipChange(Membership.of(List.of(a, b, c))));
        records.add(new LogRecord.MembershipChange(
                new Membership(List.of(a, b, d), List.of(a, b, c))));
        records.add(new LogRecord.Publish(LogRecord.AUTOCOMMIT, "orders.eu.created", (byte) 7,
                1_700_000_000_500L, 1_700_000_090_000L, everyPropertyType(), utf8("published"),
                List.of(new LogRecord.Publish.Fanout("RelayMQ.SUB.billing", 50L),
                        new LogRecord.Publish.Fanout("RelayMQ.SUB.audit", 51L))));
        records.add(new LogRecord.Publish(79L, "orders.us", (byte) 4, 2L, 0L, Map.of(),
                new byte[0], List.of(new LogRecord.Publish.Fanout("RelayMQ.SUB.billing", 52L))));
        records.add(new LogRecord.SubscriptionCreate("billing", "orders.#", "retries > 2"));
        records.add(new LogRecord.SubscriptionCreate("audit", "orders.*.created", ""));
        records.add(new LogRecord.SubscriptionDelete("audit"));
        return records;
    }

    /** What the consensus file in a fixture was written to say. */
    static final long VOTED_IN_EPOCH = 12L;
    static final String VOTED_FOR = "broker-b";
    static final long FLOOR_SEQUENCE = 4_096L;
    static final long FLOOR_EPOCH = 9L;

    static Membership consensusMembership() {
        return new Membership(
                List.of(new Membership.Member("broker-a", "10.0.0.1", 7001),
                        new Membership.Member("broker-b", "broker-b.example.com", 7002),
                        new Membership.Member("broker-d", "10.0.0.4", 7004)),
                List.of(new Membership.Member("broker-a", "10.0.0.1", 7001),
                        new Membership.Member("broker-b", "broker-b.example.com", 7002),
                        new Membership.Member("broker-c", "10.0.0.3", 7003)));
    }

    /**
     * Writes {@code records.hex} and {@code consensus} into the directory named, using whatever
     * build of the broker is on the class path, and records which log format that build writes.
     */
    public static void main(String[] args) throws IOException, ReflectiveOperationException {
        if (args.length != 1) {
            System.err.println("usage: ReleasedRecords <directory to write the fixture into>");
            System.exit(2);
        }
        Path directory = Path.of(args[0]);
        Files.createDirectories(directory);

        StringBuilder hex = new StringBuilder();
        hex.append("# One record per line, as RecordCodec.encode wrote it, in the order of\n");
        hex.append("# ReleasedRecords.all(). Written by a released build; never edit or regenerate.\n");
        // Read by reflection, and not for show. The constant is a compile-time one, so naming it
        // here would have the compiler copy this build's value into this class, and the fixture
        // would claim the format of the build that compiled it instead of the release that ran.
        int format = LogSegment.class.getField("FORMAT_VERSION").getInt(null);
        hex.append("format ").append(format).append('\n');
        for (LogRecord record : all()) {
            hex.append(HexFormat.of().formatHex(RecordCodec.encode(record))).append('\n');
        }
        Files.writeString(directory.resolve("records.hex"), hex, StandardCharsets.US_ASCII);

        Files.deleteIfExists(directory.resolve("consensus"));
        ConsensusState consensus = ConsensusState.open(directory);
        consensus.recordVote(VOTED_IN_EPOCH, VOTED_FOR);
        consensus.recordEpochFloor(FLOOR_SEQUENCE, FLOOR_EPOCH);
        consensus.recordMembership(consensusMembership());

        System.out.println("wrote " + all().size() + " records and a consensus file to "
                + directory.toAbsolutePath());
    }
}
