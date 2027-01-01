package com.relaymq.client.admin;

import com.relaymq.api.json.Json;
import com.relaymq.api.txn.Xid;
import com.relaymq.client.BrokerException;
import com.relaymq.client.BrokerStatistics;
import com.relaymq.client.ClientConfig;
import com.relaymq.client.ClientTlsConfig;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.RelayMqException;
import com.relaymq.client.RelayMqMessage;
import com.relaymq.client.PruneResult;
import com.relaymq.client.RequeueResult;
import com.relaymq.client.ReplicationStatus;
import com.relaymq.client.PutOptions;
import com.relaymq.client.QueueDefinition;
import com.relaymq.client.QueueStatistics;
import com.relaymq.client.SubscriptionStatistics;

import java.io.BufferedReader;
import java.io.Console;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The administrator's command line.
 *
 * <h2>Why a separate entry point</h2>
 *
 * <p>Operations are done by people, usually in a hurry, often at an awkward hour. This exists so
 * that looking at a queue or clearing one does not require writing a program, and so that the
 * questions an operator asks most — how deep is it, is anything stuck, is the log growing — have
 * one-word answers.
 *
 * <h2>Passwords</h2>
 *
 * <p>There is deliberately no {@code --password} flag. A password on a command line is visible in
 * the process table to every other user on the machine and is written verbatim into the shell's
 * history file, where it stays. {@code --user} prompts for it, and {@code --password-stdin} reads it
 * from a pipe for scripts, which is the form that composes with a secret store.
 *
 * <h2>Output</h2>
 *
 * <p>Aligned tables by default, because the reader is a person. {@code --json} switches to one JSON
 * object per command for the cases where the reader is a script, rather than leaving someone to
 * parse a table with {@code awk} and have it break the next time a column is added.
 *
 * <h2>Exit status</h2>
 *
 * <p>{@code 0} for success, {@code 1} for a broker that refused or could not be reached, and
 * {@code 2} for a command line this tool could not make sense of. A script can therefore tell "the
 * broker said no" from "you typed it wrong", which matters when the script is a health check.
 */
public final class AdminCli {

    private static final int EXIT_OK = 0;

    private static final java.util.HexFormat HEX = java.util.HexFormat.of();
    private static final int EXIT_FAILED = 1;
    private static final int EXIT_USAGE = 2;

    private final PrintStream out;
    private final PrintStream err;

    AdminCli(PrintStream out, PrintStream err) {
        this.out = out;
        this.err = err;
    }

    public static void main(String[] args) {
        System.exit(new AdminCli(System.out, System.err).run(args));
    }

    /**
     * Runs one invocation and returns its exit status.
     *
     * <p>Returns rather than calling {@code System.exit} so that the tests can drive it in process.
     * A command line tool that can only be tested by starting a JVM tends not to be tested.
     */
    public int run(String[] args) {
        Options options;
        try {
            options = Options.parse(args);
        } catch (IllegalArgumentException e) {
            err.println("relaymq-admin: " + e.getMessage());
            err.println("try: relaymq-admin --help");
            return EXIT_USAGE;
        }

        if (options.wantsHelp()) {
            printUsage();
            return EXIT_OK;
        }
        if (options.command() == null) {
            err.println("relaymq-admin: no command given");
            printUsage();
            return EXIT_USAGE;
        }

        try (RelayMqClient client = RelayMqClient.connect(options.toClientConfig())) {
            return dispatch(client, options);
        } catch (BrokerException e) {
            // The broker understood and refused. Its message already begins with the error code,
            // which is what a script should branch on, so nothing is added to it here.
            err.println("relaymq-admin: " + e.getMessage());
            return EXIT_FAILED;
        } catch (RelayMqException e) {
            err.println("relaymq-admin: " + e.getMessage());
            return EXIT_FAILED;
        } catch (IllegalArgumentException e) {
            err.println("relaymq-admin: " + e.getMessage());
            return EXIT_USAGE;
        }
    }

    private int dispatch(RelayMqClient client, Options options) {
        List<String> arguments = options.arguments();
        // The two membership commands are the only ones whose exit status depends on what the broker
        // answered rather than on whether it answered. A refusal -- "not the leader", "already a
        // member" -- is a complete, correct answer that a script must still see as a failure, and the
        // broker sends it as a result rather than as an error precisely so the membership comes with
        // it. So these two return their own code and the rest share EXIT_OK below.
        switch (options.command()) {
            case "add-broker" -> {
                return addBroker(client, options, arguments);
            }
            case "remove-broker" -> {
                return removeBroker(client, options,
                        requireArgument(arguments, 0, "broker id"));
            }
            default -> { }
        }
        switch (options.command()) {
            case "queues" -> listQueues(client, options);
            case "subscriptions" -> listSubscriptions(client, options);
            case "transactions" -> listTransactions(client, options);
            case "commit-prepared" -> resolvePrepared(client, options, arguments, true);
            case "rollback-prepared" -> resolvePrepared(client, options, arguments, false);
            case "queue" -> showQueue(client, options, requireArgument(arguments, 0, "queue name"));
            case "info" -> showInfo(client, options);
            case "define" -> defineQueue(client, options, arguments);
            case "purge" -> {
                String queue = requireArgument(arguments, 0, "queue name");
                long removed = client.purgeQueue(queue);
                report(options, "purged", "queue", queue, "messagesRemoved", removed,
                        () -> "purged " + removed + " message(s) from " + queue);
            }
            case "delete" -> {
                String queue = requireArgument(arguments, 0, "queue name");
                long removed = client.deleteQueue(queue);
                report(options, "deleted", "queue", queue, "messagesRemoved", removed,
                        () -> "deleted " + queue + " and " + removed + " message(s)");
            }
            case "requeue" -> requeue(client, options, requireArgument(arguments, 0, "queue name"));
            case "prune" -> prune(client, options);
            case "reload-security" -> {
                client.reloadSecurity();
                report(options, "reloaded", "target", "security", "ok", true,
                        () -> "re-read the user and policy files and the certificate; the"
                                + " broker's audit log says what was in them");
            }
            case "replication" -> showReplication(client, options);
            case "promote" -> promote(client, options);
            case "put" -> put(client, options, arguments);
            case "get" -> get(client, options, arguments);
            default -> throw new IllegalArgumentException("unknown command: " + options.command());
        }
        return EXIT_OK;
    }

    // ----------------------------------------------------------------------------------------
    // Commands
    // ----------------------------------------------------------------------------------------

    private void listQueues(RelayMqClient client, Options options) {
        List<QueueStatistics> queues = client.queueStatistics();
        if (options.json()) {
            out.println(Json.array(queues.stream().map(AdminCli::queueJson).toList()));
            return;
        }
        if (queues.isEmpty()) {
            // Said in words. An empty table looks like a tool that failed quietly.
            out.println("no queues (or none this user may browse)");
            return;
        }
        Table table = new Table("QUEUE", "TYPE", "DEPTH", "IN-FLIGHT", "HELD", "IN-DOUBT",
                "ENQUEUED", "ACKED");
        for (QueueStatistics queue : queues) {
            table.row(queue.queue(),
                    queue.persistent() ? "persistent" : "memory",
                    Long.toString(queue.depth()),
                    Long.toString(queue.inFlight()),
                    Long.toString(queue.held()),
                    Long.toString(queue.inDoubt()),
                    Long.toString(queue.totalEnqueued()),
                    Long.toString(queue.totalAcknowledged()));
        }
        table.print(out);
    }

    private void listSubscriptions(RelayMqClient client, Options options) {
        List<SubscriptionStatistics> subscriptions = client.subscriptionStatistics();
        if (options.json()) {
            out.println(Json.array(subscriptions.stream().map(AdminCli::subscriptionJson).toList()));
            return;
        }
        if (subscriptions.isEmpty()) {
            out.println("no subscriptions (or none this user may browse)");
            return;
        }
        Table table = new Table("SUBSCRIPTION", "TOPIC FILTER", "SELECTOR", "TYPE",
                "DEPTH", "IN-FLIGHT");
        for (SubscriptionStatistics subscription : subscriptions) {
            table.row(subscription.name(),
                    subscription.topicFilter(),
                    // A dash, not a blank. A blank cell in a table reads as a value that failed to
                    // print rather than one that is not there.
                    subscription.selector() == null ? "-" : subscription.selector(),
                    subscription.durable() ? "durable" : "non-durable",
                    Long.toString(subscription.depth()),
                    Long.toString(subscription.inFlight()));
        }
        table.print(out);
    }

    /**
     * Lists the branches this broker has prepared and not resolved.
     *
     * <p>The identifier is printed whole, in the form the two resolving commands take, because the
     * only thing an operator does with this list is copy a line out of it into one of them. Nothing
     * is abbreviated for width: resolving the wrong distributed transaction because two identifiers
     * shared a prefix is the one mistake this table must not help anybody make.
     */
    private void listTransactions(RelayMqClient client, Options options) {
        List<Xid> branches = client.preparedTransactions();
        if (options.json()) {
            out.println(Json.array(branches.stream().map(AdminCli::branchJson).toList()));
            return;
        }
        if (branches.isEmpty()) {
            out.println("no prepared transactions");
            return;
        }
        Table table = new Table("BRANCH", "FORMAT", "GLOBAL TRANSACTION");
        for (Xid branch : branches) {
            table.row(branch.canonical(),
                    Integer.toString(branch.formatId()),
                    HEX.formatHex(branch.globalTransactionId()));
        }
        table.print(out);
    }

    private void resolvePrepared(RelayMqClient client, Options options, List<String> arguments,
                                 boolean commit) {
        String text = requireArgument(arguments, 0, "branch identifier");
        Xid branch;
        try {
            branch = Xid.parse(text);
        } catch (IllegalArgumentException e) {
            // Rethrown as a usage error rather than passed to the broker, so the message names the
            // form rather than coming back as a protocol refusal.
            throw new IllegalArgumentException(e.getMessage(), e);
        }
        if (commit) {
            client.commitPrepared(branch);
        } else {
            client.rollbackPrepared(branch);
        }
        report(options, commit ? "committed" : "rolled back", "branch", branch.canonical(),
                "ok", true,
                () -> (commit ? "committed " : "rolled back ") + branch.canonical());
    }

    private static String branchJson(Xid branch) {
        return Json.object(
                "xid", Json.string(branch.canonical()),
                "formatId", Json.number(branch.formatId()),
                "globalTransactionId", Json.string(HEX.formatHex(branch.globalTransactionId())),
                "branchQualifier", Json.string(HEX.formatHex(branch.branchQualifier())));
    }

    private void showQueue(RelayMqClient client, Options options, String name) {
        QueueStatistics queue = client.queueStatistics(name);
        if (options.json()) {
            out.println(queueJson(queue));
            return;
        }
        Table table = new Table("FIELD", "VALUE");
        table.row("queue", queue.queue());
        table.row("type", queue.persistent() ? "persistent" : "memory");
        table.row("depth", Long.toString(queue.depth()));
        table.row("in flight", Long.toString(queue.inFlight()));
        table.row("held for consumers", Long.toString(queue.held()));
        table.row("in doubt", Long.toString(queue.inDoubt()));
        table.row("outstanding", Long.toString(queue.outstanding()));
        table.row("total enqueued", Long.toString(queue.totalEnqueued()));
        table.row("total acknowledged", Long.toString(queue.totalAcknowledged()));
        table.print(out);
    }

    /** {@code v12}, or {@code v12 to v13, this connection v13} for a broker that speaks several. */
    private static String protocol(BrokerStatistics info, OptionalInt connection) {
        if (info.oldestProtocolVersion() == info.protocolVersion()) {
            return "v" + info.protocolVersion();
        }
        return "v" + info.oldestProtocolVersion() + " to v" + info.protocolVersion()
                + (connection.isPresent() ? ", this connection v" + connection.getAsInt() : "");
    }

    private void showInfo(RelayMqClient client, Options options) {
        BrokerStatistics info = client.brokerStatistics();
        if (options.json()) {
            out.println(Json.object(
                    "version", Json.string(info.version()),
                    "protocolVersion", Json.number(info.protocolVersion()),
                    "oldestProtocolVersion", Json.number(info.oldestProtocolVersion()),
                    "connectionProtocolVersion", client.protocolVersion().isPresent()
                            ? Json.number(client.protocolVersion().getAsInt()) : Json.nothing(),
                    "logFormat", Json.number(info.logFormat()),
                    "uptimeSeconds", Json.number(info.uptime().toSeconds()),
                    "queues", Json.number(info.queues()),
                    "totalDepth", Json.number(info.totalDepth()),
                    "totalInFlight", Json.number(info.totalInFlight()),
                    "openTransactions", Json.number(info.openTransactions()),
                    "parkedRequests", Json.number(info.parkedRequests()),
                    "logSegments", Json.number(info.logSegments()),
                    "logBytes", Json.number(info.logBytes()),
                    "nextLogSequence", Json.number(info.nextLogSequence()),
                    "liveMessages", Json.number(info.liveMessages()),
                    "unsettledDeliveries", Json.number(info.unsettledDeliveries()),
                    "bodyCacheBytes", Json.number(info.bodyCacheBytes()),
                    "bodyCacheMaxBytes", Json.number(info.bodyCacheMaxBytes()),
                    "bodyCacheHits", Json.number(info.bodyCacheHits()),
                    "bodyCacheMisses", Json.number(info.bodyCacheMisses()),
                    "encrypted", Json.bool(info.encrypted()),
                    "authenticationRequired", Json.bool(info.authenticationRequired())));
            return;
        }
        Table table = new Table("FIELD", "VALUE");
        table.row("version", info.version());
        table.row("protocol", protocol(info, client.protocolVersion()));
        table.row("log format", Integer.toString(info.logFormat()));
        table.row("uptime", humanDuration(info.uptime()));
        table.row("queues", Integer.toString(info.queues()));
        table.row("messages waiting", Long.toString(info.totalDepth()));
        table.row("messages in flight", Long.toString(info.totalInFlight()));
        table.row("open transactions", Integer.toString(info.openTransactions()));
        table.row("parked consumers", Integer.toString(info.parkedRequests()));
        table.row("log segments", Integer.toString(info.logSegments()));
        table.row("log size", humanBytes(info.logBytes()));
        table.row("log records written", Long.toString(info.nextLogSequence()));
        table.row("live messages", Long.toString(info.liveMessages()));
        table.row("claimed deliveries", Integer.toString(info.unsettledDeliveries()));
        table.row("redundant log", Math.round(info.redundantFraction() * 100) + "%");
        table.row("body cache", humanBytes(info.bodyCacheBytes())
                + " of " + humanBytes(info.bodyCacheMaxBytes()));
        table.row("body cache hit rate", Math.round(info.bodyCacheHitRate() * 100) + "%");
        table.row("connection", info.encrypted() ? "TLS" : "plaintext");
        table.row("authentication", info.authenticationRequired() ? "required" : "none");
        table.print(out);

        if (!info.encrypted()) {
            err.println("note: this connection is not encrypted");
        }
    }

    private void showReplication(RelayMqClient client, Options options) {
        ReplicationStatus state = client.replicationStatus();
        if (options.json()) {
            out.println(Json.object(
                    "role", Json.string(state.role()),
                    "state", Json.string(state.state()),
                    "epoch", Json.number(state.epoch()),
                    "lastEpoch", Json.number(state.lastEpoch()),
                    "leaderId", Json.string(state.leaderId()),
                    "votedFor", Json.string(state.votedFor()),
                    "clusterSize", Json.number(state.clusterSize()),
                    "nextSequence", Json.number(state.nextSequence()),
                    "acceptingWrites", Json.bool(state.acceptingWrites()),
                    "minimumReplicas", Json.number(state.minimumReplicas()),
                    "replicas", Json.array(state.replicas().stream()
                            .map(replica -> Json.object(
                                    "id", Json.string(replica.id()),
                                    "acknowledgedSequence",
                                            Json.number(replica.acknowledgedSequence()),
                                    "behind", Json.number(replica.behind(state.nextSequence())),
                                    "secondsSinceContact", replica.sinceContact() == null
                                            ? Json.number(-1)
                                            : Json.number(replica.sinceContact().toSeconds()),
                                    "caughtUp", Json.bool(replica.caughtUp())))
                            .toList())));
            return;
        }

        Table summary = new Table("FIELD", "VALUE");
        summary.row("role", state.role());
        summary.row("state", state.state());
        summary.row("epoch", Long.toString(state.epoch()));
        summary.row("log ends at", Long.toString(state.nextSequence())
                + " (epoch " + state.lastEpoch() + ")");
        summary.row("leader", state.leaderId().isBlank() ? "(unknown)" : state.leaderId());
        if (state.electsItsLeader()) {
            summary.row("cluster", state.clusterSize() + " brokers, majority of " + state.quorum());
            summary.row("voted for", state.votedFor().isBlank() ? "(nobody)" : state.votedFor());
        }
        summary.row("minimum replicas", Integer.toString(state.minimumReplicas()));
        summary.row("accepting writes", state.acceptingWrites() ? "yes" : "no");
        summary.print(out);

        if (state.replicas().isEmpty()) {
            out.println();
            out.println(state.isLeader()
                    ? "no replica has fetched from this broker"
                    : "this broker is not following anybody");
            return;
        }
        out.println();
        Table table = new Table("REPLICA", "ACKNOWLEDGED", "BEHIND", "LAST CONTACT", "CAUGHT UP");
        for (ReplicationStatus.Replica replica : state.replicas()) {
            table.row(replica.id(),
                    Long.toString(replica.acknowledgedSequence()),
                    Long.toString(replica.behind(state.nextSequence())),
                    replica.sinceContact() == null ? "never" : humanDuration(replica.sinceContact()),
                    replica.caughtUp() ? "yes" : "no");
        }
        table.print(out);

        if (state.isLeader() && !state.acceptingWrites()) {
            err.println("note: this leader is refusing writes because fewer than "
                    + state.minimumReplicas() + " replica(s) are in contact");
        }
    }

    /**
     * Promotes this broker.
     *
     * <p>Prints the warning on standard error whether or not the promotion was forced, because the
     * thing that goes wrong is not a forced promotion but a second one: two brokers that both lead
     * will both accept writes, and the logs cannot be reconciled afterwards. The CLI cannot check
     * that the old leader is down, so it says what the operator has to check instead.
     */
    private int addBroker(RelayMqClient client, Options options, List<String> arguments) {
        String id = requireArgument(arguments, 0, "broker id");
        String host = requireArgument(arguments, 1, "host the other brokers will reach it at");
        int port = port(requireArgument(arguments, 2, "port"));
        return reportChange(options, client.addBroker(id, host, port));
    }

    private static int port(String value) {
        try {
            int port = Integer.parseInt(value.strip());
            if (port < 1 || port > 65535) {
                throw new NumberFormatException(value);
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("'" + value + "' is not a port between 1 and 65535");
        }
    }

    private int removeBroker(RelayMqClient client, Options options, String id) {
        return reportChange(options, client.removeBroker(id));
    }

    /**
     * Prints what a membership change did, succeeded or not.
     *
     * <p>A refusal exits non-zero but is not an error in the shape the rest of this tool uses: the
     * broker answered, and its answer includes the membership, which is the thing an operator wants
     * to see whether or not their change went through. So the membership is printed either way and
     * the detail is printed as the broker wrote it.
     */
    private int reportChange(Options options, RelayMqClient.ClusterChange change) {
        if (options.json()) {
            out.println(Json.object(
                    "succeeded", Json.bool(change.succeeded()),
                    "detail", Json.string(change.detail()),
                    "joint", Json.bool(change.isJoint()),
                    "members", Json.array(change.members().stream().map(Json::string).toList()),
                    "membersLeaving", Json.array(
                            change.membersLeaving().stream().map(Json::string).toList())));
        } else {
            out.println(change.detail());
            Table cluster = new Table("BROKER", "ROLE IN THE CHANGE");
            for (String member : change.members()) {
                cluster.row(member, change.isJoint() ? "staying or joining" : "member");
            }
            for (String member : change.membersLeaving()) {
                if (!change.members().contains(member)) {
                    cluster.row(member, "leaving");
                }
            }
            cluster.print(out);
            if (change.isJoint()) {
                err.println("note: this cluster is half way through a membership change. Both lists "
                        + "above must agree on every write and every election, so it tolerates "
                        + "fewer failures than either alone until the change finishes.");
            }
        }
        return change.succeeded() ? EXIT_OK : EXIT_FAILED;
    }

    private void promote(RelayMqClient client, Options options) {
        RelayMqClient.Promotion promotion = client.promote(options.force());
        report(options, "promoted", "epoch", Long.toString(promotion.epoch()),
                "nextSequence", promotion.nextSequence(),
                () -> "this broker now leads epoch " + promotion.epoch()
                        + "; its log ends at " + promotion.nextSequence());
        err.println("note: make sure the previous leader is stopped or cannot be reached by "
                + "clients. Two brokers that both lead will both accept writes.");
    }

    /** Moves dead letters, and says of each one that stayed why it did. */
    private void requeue(RelayMqClient client, Options options, String queue) {
        RequeueResult result = client.requeue(queue, options.requeueTo(), options.max());
        if (options.json()) {
            out.println(Json.object(
                    "action", Json.string("requeued"),
                    "queue", Json.string(queue),
                    "moved", Json.number(result.moved()),
                    "inFlight", Json.number(result.inFlight()),
                    "noSource", Json.number(result.noSource()),
                    "noQueue", Json.number(result.noQueue()),
                    "notAuthorized", Json.number(result.notAuthorized()),
                    "queueFull", Json.number(result.queueFull()),
                    "faulty", Json.number(result.faulty())));
            return;
        }
        out.println("requeued " + result.moved() + " message(s) from " + queue
                + (options.requeueTo() == null ? "" : " to " + options.requeueTo()));
        stayed(result.inFlight(), "with a consumer or in an unresolved transaction");
        stayed(result.noSource(), "not dead-lettered by the broker, so there is nowhere to send"
                + " them back to; name a queue with --to");
        stayed(result.noQueue(), "from a queue that is no longer there; name another with --to");
        stayed(result.notAuthorized(), "from a queue this user may not write to");
        stayed(result.queueFull(), "for a queue that is full");
        stayed(result.faulty(), "could not be moved; the broker's log says why");
    }

    private void stayed(int messages, String why) {
        if (messages > 0) {
            out.println("  " + messages + " stayed: " + why);
        }
    }

    private void prune(RelayMqClient client, Options options) {
        PruneResult result = client.pruneLog();
        if (options.json()) {
            out.println(Json.object(
                    "horizonSequence", Json.number(result.horizonSequence()),
                    "segmentsRemoved", Json.number(result.segmentsRemoved()),
                    "bytesReclaimed", Json.number(result.bytesReclaimed()),
                    "segmentsRemaining", Json.number(result.segmentsRemaining()),
                    "bytesRemaining", Json.number(result.bytesRemaining())));
            return;
        }
        if (result.removedNothing()) {
            // The useful answer, not just "nothing happened": the horizon says why.
            out.println("nothing to remove; the oldest record still needed is at sequence "
                    + result.horizonSequence());
            out.println("the log is " + humanBytes(result.bytesRemaining()) + " in "
                    + result.segmentsRemaining() + " segment(s)");
            return;
        }
        out.println("removed " + result.segmentsRemoved() + " segment(s), reclaiming "
                + humanBytes(result.bytesReclaimed()));
        out.println("the log is now " + humanBytes(result.bytesRemaining()) + " in "
                + result.segmentsRemaining() + " segment(s)");
    }

    private void defineQueue(RelayMqClient client, Options options, List<String> arguments) {
        String name = requireArgument(arguments, 0, "queue name");
        QueueDefinition definition = options.memoryOnly()
                ? QueueDefinition.nonPersistent(name)
                : QueueDefinition.persistent(name);
        if (options.deadLetterQueue() != null) {
            definition = definition.withDeadLetterQueue(options.deadLetterQueue());
        }
        if (options.maxRedelivery() >= 0) {
            definition = definition.withMaxRedelivery(options.maxRedelivery());
        }
        if (options.maxAbandoned() >= 0) {
            definition = definition.withMaxAbandoned(options.maxAbandoned());
        }
        if (options.visibilityTimeout() != null) {
            definition = definition.withVisibilityTimeout(options.visibilityTimeout());
        }
        client.defineQueue(definition);
        report(options, "defined", "queue", name, "persistent", !options.memoryOnly(),
                () -> "defined " + (options.memoryOnly() ? "memory-only " : "persistent ")
                        + "queue " + name);
    }

    private void put(RelayMqClient client, Options options, List<String> arguments) {
        String queue = requireArgument(arguments, 0, "queue name");
        String body = requireArgument(arguments, 1, "message body");
        PutOptions putOptions = options.priority() >= 0
                ? PutOptions.defaults().withPriority(options.priority())
                : PutOptions.defaults();
        long id = client.put(queue, body.getBytes(StandardCharsets.UTF_8), putOptions);
        report(options, "put", "queue", queue, "messageId", id,
                () -> "put message " + id + " on " + queue);
    }

    private void get(RelayMqClient client, Options options, List<String> arguments) {
        String queue = requireArgument(arguments, 0, "queue name");
        Optional<RelayMqMessage> received = client.get(queue);
        if (received.isEmpty()) {
            if (options.json()) {
                out.println(Json.object("queue", Json.string(queue), "message", "null"));
            } else {
                out.println(queue + " is empty");
            }
            return;
        }
        RelayMqMessage message = received.get();
        if (options.acknowledge()) {
            client.acknowledge(message);
        } else {
            // Handed straight back, so that looking at a queue does not hide a message from its real
            // consumer for a visibility timeout. Browsing is not consuming -- and released rather
            // than nacked, because it is not failing either: a nack advances the backout count, so
            // five looks at a message would have been enough to dead-letter a live one.
            client.release(message);
        }
        if (options.json()) {
            out.println(Json.object(
                    "queue", Json.string(message.queue()),
                    "messageId", Json.number(message.id()),
                    "priority", Json.number(message.priority()),
                    "redeliveryCount", Json.number(message.redeliveryCount()),
                    "abandonedCount", Json.number(message.abandonedCount()),
                    "acknowledged", Json.bool(options.acknowledge()),
                    "body", Json.string(message.bodyAsString())));
            return;
        }
        out.println("message " + message.id() + " on " + message.queue()
                + " (priority " + message.priority()
                + ", redelivered " + message.redeliveryCount() + " time(s)"
                + (message.abandonedCount() == 0
                        ? ""
                        : ", abandoned " + message.abandonedCount() + " time(s)") + ")");
        out.println(message.bodyAsString());
        if (!options.acknowledge()) {
            out.println("(returned to the queue; pass --ack to consume it)");
        }
    }

    // ----------------------------------------------------------------------------------------
    // Reporting
    // ----------------------------------------------------------------------------------------

    /** One result, as a line of prose or a JSON object. */
    private void report(Options options, String action, String keyName, String keyValue,
                        String valueName, Object value, java.util.function.Supplier<String> prose) {
        if (options.json()) {
            out.println(Json.object(
                    "action", Json.string(action),
                    keyName, Json.string(keyValue),
                    valueName, value instanceof Boolean flag
                            ? Json.bool(flag)
                            : Json.number(((Number) value).longValue())));
        } else {
            out.println(prose.get());
        }
    }

    private static String queueJson(QueueStatistics queue) {
        return Json.object(
                "queue", Json.string(queue.queue()),
                "persistent", Json.bool(queue.persistent()),
                "depth", Json.number(queue.depth()),
                "inFlight", Json.number(queue.inFlight()),
                "held", Json.number(queue.held()),
                "inDoubt", Json.number(queue.inDoubt()),
                "totalEnqueued", Json.number(queue.totalEnqueued()),
                "totalAcknowledged", Json.number(queue.totalAcknowledged()));
    }

    /**
     * One subscription, with the same field names the administration API uses.
     *
     * <p>Deliberately the same, because a script written against one should read the other without
     * being rewritten. The two renderings are separate code for now; the names are the interface.
     */
    private static String subscriptionJson(SubscriptionStatistics subscription) {
        return Json.object(
                "name", Json.string(subscription.name()),
                "topicFilter", Json.string(subscription.topicFilter()),
                // Nothing to translate: the client normalises an absent selector to null before
                // this sees it, and Json.string renders a null as null. Asking hasSelector() here
                // as well would be a second place deciding the same thing, and the branch it added
                // could not be reached through this tool.
                "selector", Json.string(subscription.selector()),
                "durable", Json.bool(subscription.durable()),
                "queue", Json.string(subscription.queue()),
                "depth", Json.number(subscription.depth()),
                "inFlight", Json.number(subscription.inFlight()));
    }

    private static String requireArgument(List<String> arguments, int index, String what) {
        if (arguments.size() <= index) {
            throw new IllegalArgumentException("this command needs a " + what);
        }
        return arguments.get(index);
    }

    static String humanBytes(long bytes) {
        if (bytes < 1024) {
            return bytes + " B";
        }
        String[] units = {"KiB", "MiB", "GiB", "TiB"};
        double value = bytes / 1024.0;
        int unit = 0;
        while (value >= 1024 && unit < units.length - 1) {
            value /= 1024;
            unit++;
        }
        return String.format(Locale.ROOT, "%.1f %s", value, units[unit]);
    }

    static String humanDuration(Duration duration) {
        long seconds = duration.toSeconds();
        if (seconds < 60) {
            return seconds + "s";
        }
        long days = seconds / 86400;
        long hours = (seconds % 86400) / 3600;
        long minutes = (seconds % 3600) / 60;
        if (days > 0) {
            return days + "d " + hours + "h " + minutes + "m";
        }
        if (hours > 0) {
            return hours + "h " + minutes + "m";
        }
        return minutes + "m";
    }

    private void printUsage() {
        out.println("""
                RelayMQ administration

                  relaymq-admin [options] COMMAND [arguments]

                Commands

                  info                     what the broker is and what it is holding
                  queues                   every queue you may browse, with depths
                  subscriptions            every topic subscription you may browse
                  transactions             distributed transactions prepared here and
                                           not yet resolved
                  commit-prepared XID      commit one of them
                  rollback-prepared XID    roll one of them back
                  queue NAME               one queue in detail
                  define NAME              create a queue
                  purge NAME               discard every message on a queue
                  delete NAME              remove a queue and its messages
                  requeue NAME             send the messages on a dead letter queue back
                                           to the queues they came from
                  prune                    discard log records recovery no longer reads
                  reload-security          re-read the user and policy files and the
                                           certificate, and disconnect users whose
                                           line has changed
                  replication              this broker's role and how its replicas
                                           are keeping up
                  promote                  make this broker the leader of a new epoch
                  add-broker ID HOST PORT   add a broker to the cluster, once it has
                                           caught up; HOST and PORT are where the other
                                           brokers will reach it
                  remove-broker ID         stop the cluster counting a broker, this one
                                           included
                  put QUEUE BODY           send a message, for a smoke test
                  get QUEUE                look at the next message

                Connection

                  --host HOST              default: 127.0.0.1
                  --port PORT              default: 7999
                  --user NAME              authenticate as this user; the password is
                                           prompted for, never taken on the command line
                  --password-stdin         read the password from standard input instead
                  --tls-trust FILE         PEM of the authority that issued the broker's
                                           certificate; turns TLS on
                  --tls-client-cert FILE   client certificate chain, PEM
                  --tls-client-key FILE    client private key, PEM
                  --insecure-skip-hostname-verification
                                           accept a certificate whose name does not match
                                           the host. Defeats most of what TLS is for.
                  --timeout SECONDS        how long to wait for an answer (default: 30)

                Options

                  --json                   one JSON object per command, for scripts
                  --non-persistent         with 'define': a memory-only queue
                  --dlq QUEUE              with 'define': the dead letter queue
                  --max-redelivery N       with 'define': failures a consumer reported,
                                           before dead-lettering
                  --max-abandoned N        with 'define': deliveries that ended with
                                           nothing said -- a dropped connection, a lease
                                           that ran out -- before dead-lettering
                  --visibility-timeout S   with 'define': lease length, in seconds
                  --to QUEUE               with 'requeue': send them all to this queue
                                           instead
                  --max N                  with 'requeue': the most messages to move
                  --priority N             with 'put': 0 (lowest) to 9 (highest)
                  --ack                    with 'get': consume the message rather than
                                           returning it to the queue
                  --force                  with 'promote': take over even though this
                                           broker is behind, accepting the loss of
                                           records its leader had acknowledged
                  --help                   this message

                Exit status is 0 on success, 1 if the broker refused or could not be
                reached, and 2 if the command line could not be understood.""");
    }

    // ----------------------------------------------------------------------------------------

    /** The parsed command line. */
    record Options(
            String command,
            List<String> arguments,
            String host,
            int port,
            String user,
            char[] password,
            Path tlsTrust,
            Path tlsClientCertificate,
            Path tlsClientKey,
            boolean skipHostnameVerification,
            Duration timeout,
            boolean json,
            boolean memoryOnly,
            String deadLetterQueue,
            int maxRedelivery,
            int maxAbandoned,
            Duration visibilityTimeout,
            int priority,
            boolean acknowledge,
            boolean force,
            String requeueTo,
            long max,
            boolean wantsHelp) {

        static Options parse(String[] args) {
            String command = null;
            List<String> arguments = new ArrayList<>();
            String host = "127.0.0.1";
            int port = 7999;
            String user = null;
            boolean passwordFromStdin = false;
            Path tlsTrust = null;
            Path tlsClientCertificate = null;
            Path tlsClientKey = null;
            boolean skipHostnameVerification = false;
            Duration timeout = Duration.ofSeconds(30);
            boolean json = false;
            boolean memoryOnly = false;
            String deadLetterQueue = null;
            int maxRedelivery = -1;
            int maxAbandoned = -1;
            Duration visibilityTimeout = null;
            int priority = -1;
            boolean acknowledge = false;
            boolean force = false;
            String requeueTo = null;
            long max = Long.MAX_VALUE;
            boolean wantsHelp = false;

            for (int i = 0; i < args.length; i++) {
                String argument = args[i];
                switch (argument) {
                    case "--host" -> host = value(args, ++i, argument);
                    case "--port" -> port = integer(value(args, ++i, argument), argument);
                    case "--user" -> user = value(args, ++i, argument);
                    case "--password-stdin" -> passwordFromStdin = true;
                    case "--tls-trust" -> tlsTrust = Path.of(value(args, ++i, argument));
                    case "--tls-client-cert" ->
                            tlsClientCertificate = Path.of(value(args, ++i, argument));
                    case "--tls-client-key" -> tlsClientKey = Path.of(value(args, ++i, argument));
                    case "--insecure-skip-hostname-verification" -> skipHostnameVerification = true;
                    case "--timeout" -> timeout =
                            Duration.ofSeconds(integer(value(args, ++i, argument), argument));
                    case "--json" -> json = true;
                    case "--non-persistent" -> memoryOnly = true;
                    case "--dlq" -> deadLetterQueue = value(args, ++i, argument);
                    case "--max-redelivery" ->
                            maxRedelivery = integer(value(args, ++i, argument), argument);
                    case "--max-abandoned" ->
                            maxAbandoned = integer(value(args, ++i, argument), argument);
                    case "--visibility-timeout" -> visibilityTimeout =
                            Duration.ofSeconds(integer(value(args, ++i, argument), argument));
                    case "--priority" -> priority = integer(value(args, ++i, argument), argument);
                    case "--ack" -> acknowledge = true;
                    case "--force" -> force = true;
                    case "--to" -> {
                        requeueTo = value(args, ++i, argument);
                        if (requeueTo.isBlank()) {
                            throw new IllegalArgumentException("--to has no queue in it; leave it out to"
                                    + " send each message back where it came from");
                        }
                    }
                    case "--max" -> max = integer(value(args, ++i, argument), argument);
                    case "--help", "-h" -> wantsHelp = true;
                    default -> {
                        if (argument.startsWith("-")) {
                            throw new IllegalArgumentException("unknown option: " + argument);
                        }
                        if (command == null) {
                            command = argument;
                        } else {
                            arguments.add(argument);
                        }
                    }
                }
            }

            if (tlsClientCertificate != null ^ tlsClientKey != null) {
                throw new IllegalArgumentException(
                        "--tls-client-cert and --tls-client-key go together; one without the other "
                                + "is not a usable client certificate");
            }
            char[] password = user == null || wantsHelp
                    ? null
                    : readPassword(user, passwordFromStdin);

            return new Options(command, List.copyOf(arguments), host, port, user, password,
                    tlsTrust, tlsClientCertificate, tlsClientKey, skipHostnameVerification,
                    timeout, json, memoryOnly, deadLetterQueue, maxRedelivery, maxAbandoned,
                    visibilityTimeout,
                    priority, acknowledge, force, requeueTo, max, wantsHelp);
        }

        /**
         * Gets the password without it ever being an argument.
         *
         * <p>From the terminal, which does not echo it and does not record it, or from a pipe for a
         * script. A terminal with no console — which is what a redirected or captured session looks
         * like — is refused rather than silently read from, since the caller may not realise their
         * password is about to be read from whatever is on standard input.
         */
        private static char[] readPassword(String user, boolean fromStdin) {
            if (fromStdin) {
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                    String line = reader.readLine();
                    if (line == null || line.isEmpty()) {
                        throw new IllegalArgumentException(
                                "--password-stdin was given but nothing arrived on standard input");
                    }
                    return line.toCharArray();
                } catch (IOException e) {
                    throw new IllegalArgumentException(
                            "could not read the password from standard input: " + e.getMessage());
                }
            }
            Console console = System.console();
            if (console == null) {
                throw new IllegalArgumentException(
                        "there is no terminal to prompt on; use --password-stdin to pipe the "
                                + "password for user '" + user + "' instead");
            }
            char[] password = console.readPassword("password for %s: ", user);
            if (password == null || password.length == 0) {
                throw new IllegalArgumentException("no password given for user '" + user + "'");
            }
            return password;
        }

        ClientConfig toClientConfig() {
            ClientConfig config = ClientConfig.of(host, port, "relaymq-admin")
                    .withRequestTimeout(timeout);
            if (user != null) {
                config = config.withCredentials(user, password);
                // The client copied it; this process has no further use for it.
                Arrays.fill(password, '\0');
            }
            ClientTlsConfig tls = buildTls();
            return tls == null ? config : config.withTls(tls);
        }

        private ClientTlsConfig buildTls() {
            boolean wantsTls = tlsTrust != null || tlsClientCertificate != null
                    || skipHostnameVerification;
            if (!wantsTls) {
                return null;
            }
            ClientTlsConfig tls = tlsTrust == null
                    ? ClientTlsConfig.systemTrust()
                    : ClientTlsConfig.trusting(tlsTrust);
            if (tlsClientCertificate != null) {
                tls = tls.withClientCertificate(tlsClientCertificate, tlsClientKey);
            }
            if (skipHostnameVerification) {
                tls = tls.insecurelySkippingHostnameVerification();
            }
            return tls;
        }

        private static String value(String[] args, int index, String flag) {
            if (index >= args.length) {
                throw new IllegalArgumentException(flag + " needs a value");
            }
            return args[index];
        }

        private static int integer(String value, String flag) {
            try {
                return Integer.parseInt(value.strip());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(flag + " needs a number, not '" + value + "'");
            }
        }

        @Override
        public String toString() {
            // Never the password, even by accident.
            return "Options[command=" + command + ", host=" + host + ":" + port
                    + ", user=" + user + ", json=" + json + "]";
        }
    }
}
