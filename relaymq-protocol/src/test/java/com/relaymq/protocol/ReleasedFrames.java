package com.relaymq.protocol;

import com.relaymq.api.PropertyValue;
import com.relaymq.api.txn.Xid;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/**
 * One of every frame either end of a connection sends, and the program that has a released build
 * write them.
 *
 * <p>{@link ReleasedFramesTest} holds this build to what each release made of these two lists. The
 * bytes it compares with were not produced by the build under test, which is the point: they came
 * from the jars in a published archive, by running {@link #main} with those jars on the class path.
 *
 * <pre>
 *   mvn -q -pl relaymq-protocol -am test-compile      (at the release's own tag)
 *   java -cp "RELEASE/lib/*:relaymq-protocol/target/test-classes" \
 *        com.relaymq.protocol.ReleasedFrames \
 *        relaymq-protocol/src/test/resources/released/X.Y.Z
 * </pre>
 *
 * <p>(A semicolon in place of the colon on Windows.) Only this class is taken from the build; every
 * class it calls is the release's own. At the tag, because this file moves on: the version of it
 * that wrote 0.1.0's fixture called a codec that had no version to be given.
 *
 * <h2>Adding a release</h2>
 *
 * <p>Run it against every release that changes {@link Protocol#VERSION}, once that release is
 * published, and commit the file it writes. Never regenerate an old one: a fixture a current build
 * wrote proves that a build can read itself.
 */
public final class ReleasedFrames {

    /** Four different bytes, so that a correlation id written backwards is a different one. */
    static final int CORRELATION = 0x01020304;

    private static final Xid BRANCH = new Xid(0x52454C59, new byte[] {1, 2, 3, 4, 5, 6, 7, 8},
            new byte[] {9, 10});
    private static final Xid BARE_BRANCH = new Xid(-1, new byte[] {1}, new byte[0]);

    private ReleasedFrames() {
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * What a client sends. Appended to, never reordered: a fixture is compared with it line for
     * line.
     *
     * <p>In the newest shape. An older version leaves out what it has no place for, which is what
     * comparing them with that version's fixture checks.
     *
     * <p>Numbers that sit next to each other are different numbers, so that two written in the
     * wrong order are two wrong numbers. No message here has more than one property, because the
     * order a map gives them in changes from one run to the next, and so would the bytes.
     */
    static List<Command> commands() {
        List<Command> commands = new ArrayList<>();
        commands.add(new Command.Connect(12, "reporting-service", Credentials.anonymous()));
        commands.add(new Command.Connect(12, "Z\u00fcrich \u2603",
                Credentials.password("alice", "p\u00e4ssword".toCharArray())));
        commands.add(new Command.DefineQueue("ORDERS", true, 5, 100, "ORDERS.DLQ", 30_000L));
        commands.add(new Command.DefineQueue("PLAIN", false, 0, 0, null, 0L));
        commands.add(new Command.Put("ORDERS", (byte) 9, 60_000L, 77L,
                Map.of("retries", PropertyValue.of(2_000_000_000)), utf8("a body \u2603")));
        commands.add(new Command.Put("ORDERS", (byte) 0, 0L, 0L, Map.of(), new byte[0]));
        // The other seven property types, one message each.
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("flag", PropertyValue.of(true)), new byte[] {0, 1, (byte) 0xFF}));
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("tiny", PropertyValue.of((byte) -7)), new byte[0]));
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("small", PropertyValue.of((short) -30_000)), new byte[0]));
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("total", PropertyValue.of(-9_000_000_000_000_000_000L)), new byte[0]));
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("ratio", PropertyValue.of(0.1f)), new byte[0]));
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("price", PropertyValue.of(1234.5678901234567d)), new byte[0]));
        commands.add(new Command.Put("ORDERS", (byte) 4, 0L, 0L,
                Map.of("r\u00e9gion", PropertyValue.of("Z\u00fcrich \u2014 \u6771\u4eac")),
                new byte[0]));
        commands.add(new Command.Get("ORDERS", 0L, ""));
        commands.add(new Command.Get("ORDERS", 25_000L, "retries > 2"));
        commands.add(new Command.Ack("ORDERS", 42L, 0L));
        commands.add(new Command.Ack("ORDERS", 43L, 77L));
        commands.add(new Command.Nack("ORDERS", 42L));
        commands.add(new Command.Release("ORDERS", 42L));
        commands.add(new Command.BeginTransaction());
        commands.add(new Command.CommitTransaction(77L));
        commands.add(new Command.RollbackTransaction(78L));
        commands.add(new Command.PrepareTransaction(77L, BRANCH));
        commands.add(new Command.CommitPrepared(BRANCH));
        commands.add(new Command.RollbackPrepared(BARE_BRANCH));
        commands.add(new Command.PreparedTransactions());
        commands.add(new Command.Publish("orders.eu.created", (byte) 7, 90_000L, 79L,
                Map.of("retries", PropertyValue.of(3)), utf8("published")));
        commands.add(new Command.Publish("orders.us", (byte) 4, 0L, 0L, Map.of(), new byte[0]));
        commands.add(new Command.Subscribe("billing", "orders.#", "retries > 2", true));
        commands.add(new Command.Subscribe("audit", "orders.*.created", "", false));
        commands.add(new Command.Unsubscribe("audit"));
        commands.add(new Command.SubscriptionStats());
        commands.add(new Command.QueueStats("ORDERS"));
        commands.add(new Command.QueueStats(""));
        commands.add(new Command.Ping());
        commands.add(new Command.PurgeQueue("ORDERS"));
        commands.add(new Command.DeleteQueue("PLAIN"));
        commands.add(new Command.BrokerInfo());
        commands.add(new Command.PruneLog());
        commands.add(new Command.ReloadSecurity());
        commands.add(new Command.ReplicationStatus());
        commands.add(new Command.Promote(true));
        commands.add(new Command.Promote(false));
        commands.add(new Command.FetchRecords("broker-b", 4_096L, 12L, 256, 1_000L, 3, 13L, ""));
        commands.add(new Command.RequestVote("broker-b", 13L, 4_097L, 12L, true));
        commands.add(new Command.RequestVote("broker-b", 13L, 4_097L, 12L, false));
        commands.add(new Command.ChangeMembership(true, "broker-d", "10.0.0.4", 7004));
        commands.add(new Command.ChangeMembership(false, "broker-c", "", 0));
        commands.add(new Command.Connect(new VersionRange(12, 13), "reporting-service",
                Credentials.anonymous()));
        commands.add(new Command.Connect(new VersionRange(12, 13), "reporting-service",
                Credentials.password("alice", "secret".toCharArray())));
        commands.add(new Command.Requeue("ORDERS.DLQ", "", Integer.MAX_VALUE, ""));
        commands.add(new Command.Requeue("ORDERS.DLQ", "REPAIR", 10, "4.1700000000000.42"));
        return commands;
    }

    /** What a broker answers. Appended to, never reordered, like {@link #commands}. */
    static List<Response> responses() {
        List<Response> responses = new ArrayList<>();
        responses.add(new Response.Connected(12, "3f1d1c1e-8f3a-4a53-8f0c-6f2f5f6f7f80"));
        responses.add(new Response.Ok());
        responses.add(new Response.PutAccepted(42L));
        responses.add(new Response.Delivered(42L, "ORDERS", (byte) 9, 1_700_000_000_000L,
                1_700_000_060_000L, 3, 5, Map.of("retries", PropertyValue.of(2)), utf8("a body")));
        responses.add(new Response.Delivered(43L, "ORDERS", (byte) 0, 1L, 0L, 0, 0, Map.of(),
                new byte[0]));
        responses.add(new Response.NoMessage());
        responses.add(new Response.TransactionBegun(77L));
        responses.add(new Response.Stats(List.of(
                new Response.QueueDepth("ORDERS", true, 7, 6, 5, 4, 3L, 2L),
                new Response.QueueDepth("PLAIN", false, 0, 0, 0, 0, 0L, 0L))));
        responses.add(new Response.Stats(List.of()));
        responses.add(new Response.Pong());
        responses.add(new Response.Purged(12L));
        responses.add(new Response.BrokerInfo("0.1.0", 12, 86_400_000L, 3, 1_001L, 1_002L, 4, 5, 6,
                1_003L, 1_004L, 1_005L, 7, 1_006L, 1_007L, 1_008L, 1_009L, true, false, 11, 2));
        responses.add(new Response.Pruned(4_096L, 2, 8_192L, 3, 16_384L));
        responses.add(new Response.Records(12L, 4_096L, 4_099L,
                List.of(new byte[] {1, 2, 3}, new byte[0], new byte[] {(byte) 0xFF})));
        responses.add(new Response.Records(12L, 4_099L, 4_099L, List.of()));
        responses.add(new Response.Promoted(13L, 4_099L));
        responses.add(new Response.Replication("leader", 12L, "broker-a", 4_099L, true, 1,
                "leader", "broker-a", 3, 12L, List.of(
                        new Response.ReplicaPosition("broker-b", 4_099L, 15L, true),
                        new Response.ReplicaPosition("broker-c", 4_000L, 9_000L, false))));
        responses.add(new Response.Replication("follower", 12L, "", 0L, false, 0, "standalone", "",
                0, 0L, List.of()));
        responses.add(new Response.Vote(13L, true, "broker-c", "", 4));
        responses.add(new Response.Vote(13L, false, "broker-c", "already voted for 'broker-a'", 5));
        responses.add(new Response.LogMismatch(12L, 4_000L, 4_099L, false));
        responses.add(new Response.Membership(true, "added broker-d",
                List.of("broker-a@10.0.0.1:7001", "broker-d@10.0.0.4:7004"), List.of()));
        responses.add(new Response.Membership(false, "that broker is already a member",
                List.of("broker-a@10.0.0.1:7001"), List.of("broker-c@10.0.0.3:7003")));
        responses.add(new Response.Reseed(12L, 4_000L, 11L, 4_099L));
        responses.add(new Response.Published(2));
        responses.add(new Response.Subscribed("billing", "RelayMQ.SUB.billing"));
        responses.add(new Response.Subscriptions(List.of(
                new Response.SubscriptionInfo("billing", "orders.#", "retries > 2", true,
                        "RelayMQ.SUB.billing", 3, 1),
                new Response.SubscriptionInfo("audit", "orders.*.created", "", false,
                        "RelayMQ.SUB.audit", 0, 0))));
        responses.add(new Response.PreparedTransactions(List.of(BRANCH, BARE_BRANCH)));
        // One of every reason for a refusal, spelled out rather than taken from values(): a code
        // added since would otherwise turn up in the middle of a list that only grows at its end.
        responses.add(error(ErrorCode.PROTOCOL_ERROR));
        responses.add(error(ErrorCode.UNSUPPORTED_VERSION));
        responses.add(error(ErrorCode.NOT_CONNECTED));
        responses.add(error(ErrorCode.UNKNOWN_QUEUE));
        responses.add(error(ErrorCode.QUEUE_EXISTS));
        responses.add(error(ErrorCode.UNKNOWN_TRANSACTION));
        responses.add(error(ErrorCode.INVALID_ARGUMENT));
        responses.add(error(ErrorCode.INTERNAL_ERROR));
        responses.add(error(ErrorCode.STORAGE_FAILURE));
        responses.add(error(ErrorCode.LEASE_LAPSED));
        responses.add(error(ErrorCode.AUTHENTICATION_FAILED));
        responses.add(error(ErrorCode.NOT_AUTHORIZED));
        responses.add(error(ErrorCode.TLS_REQUIRED));
        responses.add(error(ErrorCode.NOT_LEADER));
        responses.add(error(ErrorCode.NOT_REPLICATED));
        responses.add(error(ErrorCode.INVALID_SELECTOR));
        responses.add(error(ErrorCode.INVALID_TOPIC));
        responses.add(error(ErrorCode.SUBSCRIPTION_ERROR));
        responses.add(error(ErrorCode.QUEUE_FULL));
        responses.add(error(ErrorCode.STORAGE_LOW));
        responses.add(error(ErrorCode.TOO_MANY_CONNECTIONS));
        responses.add(error(ErrorCode.LOG_FORMAT_UNSUPPORTED));
        responses.add(error(ErrorCode.TOO_MANY_ATTEMPTS));
        responses.add(new Response.Requeued(256, 2, 3, 4, 5, 6, 7, 8, "4.1700000000000.42"));
        return responses;
    }

    private static Response error(ErrorCode code) {
        return new Response.Error(code, "why");
    }

    static byte[] encoded(Command command, int version) {
        ByteBuf out = Unpooled.buffer();
        FrameCodec.at(version).encodeCommand(out, CORRELATION, command);
        return bytes(out);
    }

    static byte[] encoded(Response response, int version) {
        ByteBuf out = Unpooled.buffer();
        FrameCodec.at(version).encodeResponse(out, CORRELATION, response);
        return bytes(out);
    }

    private static byte[] bytes(ByteBuf out) {
        byte[] frame = new byte[out.readableBytes()];
        out.readBytes(frame);
        return frame;
    }

    /**
     * Writes {@code frames.hex} into the directory named, using whatever build is on the class
     * path, and records which protocol version that build speaks.
     */
    public static void main(String[] args) throws IOException, ReflectiveOperationException {
        if (args.length != 1) {
            System.err.println("usage: ReleasedFrames <directory to write the fixture into>");
            System.exit(2);
        }
        Path directory = Path.of(args[0]);
        Files.createDirectories(directory);

        StringBuilder text = new StringBuilder();
        text.append("# One frame per line, length prefix included, in the order of\n");
        text.append("# ReleasedFrames.commands() and then ReleasedFrames.responses(). Written by a\n");
        text.append("# released build; never edit or regenerate.\n");
        // Read by reflection, and not for show. The constant is a compile-time one, so naming it
        // here would have the compiler copy this build's value into this class, and the fixture
        // would claim the version of the build that compiled it instead of the release that ran.
        int version = Protocol.class.getField("VERSION").getInt(null);
        text.append("protocol ").append(version).append('\n');
        for (Command command : commands()) {
            line(text, "command", command, encoded(command, version));
        }
        for (Response response : responses()) {
            line(text, "response", response, encoded(response, version));
        }
        Files.writeString(directory.resolve("frames.hex"), text, StandardCharsets.US_ASCII);

        System.out.println("wrote " + commands().size() + " commands and " + responses().size()
                + " responses of protocol " + version + " to " + directory.toAbsolutePath());
    }

    private static void line(StringBuilder text, String kind, Object frame, byte[] bytes) {
        text.append(kind).append(' ').append(frame.getClass().getSimpleName()).append(' ')
                .append(HexFormat.of().formatHex(bytes)).append('\n');
    }
}
