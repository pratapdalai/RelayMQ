package com.relaymq.server.metrics;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Response;
import com.relaymq.server.BrokerMetrics;
import com.relaymq.server.BrokerVersion;
import com.relaymq.server.ConnectionLimit;
import com.relaymq.server.replication.ReplicationService;

import java.io.IOException;
import java.util.List;
import java.util.Locale;

/**
 * The broker's state, rendered in the Prometheus text exposition format.
 *
 * <p>Rendering is a pure function of the broker's live state and deliberately knows nothing about
 * HTTP, for the reason {@link com.relaymq.server.CommandHandler} knows nothing about sockets: it is
 * what lets the whole of this be tested by reading a string, with no port, no scraper and no
 * waiting. {@link MetricsEndpoint} is the twenty lines that put it on a port.
 *
 * <h2>Counters, not rates</h2>
 *
 * <p>Nothing here reports a rate, although rates are what an operator wants. That is the format's
 * design and worth stating, because getting it wrong is the usual mistake: a counter is exposed as a
 * monotonically increasing total and the scraper divides by elapsed time. An exporter that computed
 * "messages per second" itself would be averaging over an interval of its own choosing, which no
 * query could then widen, narrow or align with anything else. So {@code relaymq_enqueued_total} goes
 * out as a total and {@code rate(relaymq_enqueued_total[5m])} is somebody else's job.
 *
 * <p>Counters restart at zero when the broker does, which the format expects: a scraper detects the
 * reset by the value going backwards and does not report a negative rate. Nothing here is persisted
 * to make a counter survive a restart, because a counter that did would hide the restart.
 *
 * <h2>What a scrape must not do</h2>
 *
 * <p>Contend with the write path. Every number here comes either from an atomic on the log or from a
 * snapshot method the broker already offers its administration commands, and the only lock taken is
 * the one {@code allQueueStats} and {@code logStats} take for as long as it takes to copy some
 * integers. A monitoring system that makes the thing it monitors slower is a monitoring system that
 * gets turned off.
 */
public final class PrometheusExporter {

    /**
     * What a scraper is told the body is.
     *
     * <p>The version in it is the exposition format's, not this broker's. Prometheus has accepted
     * {@code 0.0.4} unchanged for its whole life and treats a missing version as this one anyway;
     * sending it is politeness towards anything stricter.
     */
    public static final String CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";

    private static final String PREFIX = "relaymq_";

    private final QueueManager manager;
    private final ReplicationService replication;
    private final BrokerMetrics broker;
    private final ConnectionLimit connections;

    /** An exporter for a broker with no limit on its connections, which is every test's. */
    public PrometheusExporter(QueueManager manager, ReplicationService replication,
                              BrokerMetrics broker) {
        this(manager, replication, broker, ConnectionLimit.unlimited());
    }

    public PrometheusExporter(QueueManager manager, ReplicationService replication,
                              BrokerMetrics broker, ConnectionLimit connections) {
        this.connections = java.util.Objects.requireNonNull(connections, "connections");
        this.manager = java.util.Objects.requireNonNull(manager, "manager");
        this.replication = java.util.Objects.requireNonNull(replication, "replication");
        this.broker = java.util.Objects.requireNonNull(broker, "broker");
    }

    /** Everything the broker knows about itself, as one scrape. */
    public String render() throws IOException {
        StringBuilder out = new StringBuilder(4_096);
        renderProcess(out);
        renderQueues(out);
        renderLimits(out);
        renderLog(out);
        renderReplication(out);
        return out.toString();
    }

    // ----------------------------------------------------------------------------------------
    // The sections
    // ----------------------------------------------------------------------------------------

    private void renderProcess(StringBuilder out) {
        // The conventional shape for version information: a gauge that is always 1, carrying what
        // you actually wanted as labels. It looks odd and it is the only way to join a version
        // against another series in a query.
        help(out, "build_info", "The running broker's version, as labels on a constant 1.");
        type(out, "build_info", "gauge");
        out.append(PREFIX).append("build_info{version=\"").append(escape(BrokerVersion.VERSION))
                .append("\"} 1\n");

        gauge(out, "uptime_seconds", "How long this broker has been accepting connections.",
                broker.uptimeMillis() / 1000.0);
        gauge(out, "parked_gets", "Get requests parked waiting for a message to arrive.",
                broker.parkedRequests());
    }

    private void renderQueues(StringBuilder out) {
        List<QueueManager.QueueStats> queues = manager.allQueueStats();

        // One HELP and TYPE per family, then every queue's sample under it. Interleaving them --
        // a header per queue -- is the thing a hand-rolled exporter gets wrong, and strict parsers
        // reject the duplicate header rather than ignoring it.
        family(out, "queue_depth", "gauge", "Messages available to be delivered.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_depth", queue.name(), queue.depth());
        }
        family(out, "queue_in_flight", "gauge", "Messages delivered and not yet settled.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_in_flight", queue.name(), queue.inFlight());
        }
        family(out, "queue_held", "gauge", "Deliveries held for a consumer that asked to wait.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_held", queue.name(), queue.held());
        }
        family(out, "queue_in_doubt", "gauge",
                "Messages a prepared transaction has promised away, pending its outcome.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_in_doubt", queue.name(), queue.inDoubt());
        }
        family(out, "queue_enqueued_total", "counter", "Messages that have arrived on this queue.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_enqueued_total", queue.name(), queue.totalEnqueued());
        }
        family(out, "queue_acknowledged_total", "counter",
                "Messages a consumer has acknowledged off this queue.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_acknowledged_total", queue.name(), queue.totalAcknowledged());
        }
        family(out, "queue_persistent", "gauge",
                "1 if this queue survives a restart, 0 if it is in memory only.");
        for (QueueManager.QueueStats queue : queues) {
            queueSample(out, "queue_persistent", queue.name(), queue.persistent() ? 1 : 0);
        }

        // Not per queue: the scan is counted where it happens, across every get, because what an
        // operator is watching for is the ratio of this to deliveries rather than a figure per queue.
        // Far above one means consumers are asking for something the queues mostly have not got, and
        // the broker is walking them to say so.
        counter(out, "selector_scanned_messages_total",
                "Ready messages a selector has been evaluated against, across every get.",
                manager.selectorScans());

        // Topics. Three numbers rather than one, because the question an operator has about a topic
        // is not how many messages went through it but whether anybody was listening: a publication
        // that reached nobody is discarded, silently and by design, and the discarded counter is the
        // only place that shows. Copies divided by publications is the fan-out width.
        gauge(out, "subscriptions",
                "Topic subscriptions this broker is routing publications to.",
                manager.subscriptions().size());
        counter(out, "publications_total",
                "Messages published to a topic.",
                manager.publications());
        counter(out, "publication_copies_total",
                "Copies those publications were fanned out into, one per matching subscription.",
                manager.publicationCopies());
        counter(out, "publications_discarded_total",
                "Publications that matched no subscription and were discarded.",
                manager.publicationsDiscarded());
    }

    /**
     * The limits, and how often each has turned something away.
     *
     * <p>The refusal counters are the point. A limit that is never reached is a line in a start-up
     * banner; one that is being reached is a producer being told no, and the rate of these is how an
     * operator finds out before the producer's owner does. The limits themselves go out beside them
     * so that an alert can be written as a fraction of the limit rather than against a number copied
     * from a command line, with zero meaning what it means on that command line: no limit.
     *
     * <p>There is deliberately no gauge for free disk. The broker samples it when a message arrives
     * and not otherwise, so on a quiet broker the figure would be as old as the last put, and a
     * stale gauge that looks live is worse than none. The machine's own exporter is the place to
     * read it.
     */
    private void renderLimits(StringBuilder out) {
        QueueManager.LimitStats limits = manager.limitStats();
        gauge(out, "connections", "Clients connected on either listener.", connections.open());
        gauge(out, "max_connections",
                "The most clients this broker lets connect, or 0 for no limit.", connections.max());
        counter(out, "connections_refused_total",
                "Connections refused because the broker already had as many as it allows.",
                connections.refused());
        gauge(out, "max_queue_depth",
                "The most messages one queue may hold, or 0 for no limit.", limits.maxQueueDepth());
        gauge(out, "min_free_disk_bytes",
                "Free space below which no new message is accepted, or 0 for no floor.",
                limits.freeSpaceFloor());
        family(out, "puts_refused_total", "counter",
                "Messages refused because a limit had been reached, by which one.");
        refusalSample(out, "queue_full", limits.refusedQueueFull());
        refusalSample(out, "disk_low", limits.refusedLowSpace());
    }

    private void renderLog(StringBuilder out) throws IOException {
        QueueManager.LogStats log = manager.logStats();
        gauge(out, "log_segments", "Segment files the write-ahead log currently has.", log.segments());
        gauge(out, "log_bytes", "Disk the write-ahead log is using.", log.bytes());
        gauge(out, "log_next_sequence", "The sequence the next appended record will be given.",
                log.nextSequence());
        gauge(out, "log_oldest_sequence",
                "The earliest sequence still on disk; above zero once the log has been pruned.",
                manager.oldestSequence());
        gauge(out, "log_live_messages", "Messages whose put records recovery would still have to read.",
                log.liveMessages());
        gauge(out, "log_open_transactions", "Transactions begun and neither committed nor rolled back.",
                log.openTransactions());
        gauge(out, "log_unsettled_deliveries", "Claimed deliveries pinning their put records.",
                log.unsettledDeliveries());
        // Worth an alert rather than a dashboard. Anything above zero for long is a distributed
        // transaction nobody finished, holding messages that no consumer will ever be offered.
        gauge(out, "prepared_transactions",
                "Branches prepared and not yet committed or rolled back.",
                manager.preparedTransactionCount());

        renderForces(out, manager.forceStats());
    }

    /**
     * The fsync histogram, which is the one metric here that needed new instrumentation.
     *
     * <p>Buckets are cumulative, each counting everything at or below its bound, and the
     * {@code +Inf} bucket therefore equals {@code _count}. Emitting them non-cumulatively is the
     * classic error: every quantile a scraper computes comes out wrong and nothing complains.
     *
     * <p>Static, and taking the stats rather than reading them, so a test can hand it timings this
     * machine's disk will not produce. A mutation that dropped the overflow from the {@code +Inf}
     * bucket survived the first campaign for exactly that reason: every fsync in the suite was fast,
     * the overflow bucket was empty, and adding nothing to nothing changed nothing. The bug it
     * stands for only appears on a disk that stalls -- which is the one occasion the histogram
     * exists for.
     */
    static void renderForces(StringBuilder out, WriteAheadLog.ForceStats forces) {
        help(out, "log_force_seconds", "Time spent in fsync on the durability path.");
        type(out, "log_force_seconds", "histogram");
        long[] bounds = forces.bucketUpperNanos();
        long[] counts = forces.bucketCounts();
        long cumulative = 0;
        for (int i = 0; i < bounds.length; i++) {
            cumulative += counts[i];
            out.append(PREFIX).append("log_force_seconds_bucket{le=\"")
                    .append(seconds(bounds[i])).append("\"} ").append(cumulative).append('\n');
        }
        // Everything above the highest bound, which makes this bucket the total.
        cumulative += counts[counts.length - 1];
        out.append(PREFIX).append("log_force_seconds_bucket{le=\"+Inf\"} ")
                .append(cumulative).append('\n');
        out.append(PREFIX).append("log_force_seconds_sum ")
                .append(number(forces.totalNanos() / 1_000_000_000.0)).append('\n');
        out.append(PREFIX).append("log_force_seconds_count ").append(forces.count()).append('\n');
    }

    private void renderReplication(StringBuilder out) {
        Response.Replication state = replication.status();
        ReplicationService.ConsensusCounters counters = replication.consensusCounters();

        // The role as a labelled constant, the same trick as build_info and for the same reason:
        // "leader" is not a number, and a query that wants to alert on there being no leader needs
        // it as a series rather than as a string in a log line.
        family(out, "replication_role", "gauge",
                "1 for the role this broker currently holds, 0 for the others.");
        for (String role : List.of("leader", "follower")) {
            out.append(PREFIX).append("replication_role{role=\"").append(role).append("\"} ")
                    .append(role.equals(state.role()) ? 1 : 0).append('\n');
        }
        gauge(out, "replication_epoch", "The leadership epoch this broker holds.", state.epoch());
        gauge(out, "replication_accepting_writes",
                "1 if this broker can acknowledge a write right now.",
                state.acceptingWrites() ? 1 : 0);
        gauge(out, "replication_cluster_size", "Brokers this one counts towards a majority.",
                state.clusterSize());
        counter(out, "replication_elections_total",
                "Leaderships this broker has stood for, won or lost.", counters.elections());
        counter(out, "replication_records_applied_total",
                "Log records this broker has accepted from a leader.", counters.recordsApplied());
        counter(out, "replication_reseeds_total",
                "Times this broker discarded its log and started again from a leader's base.",
                counters.reseeds());
        gauge(out, "replication_parked_fetches", "Replica fetches parked waiting for a record.",
                replication.parkedFetches());

        List<Response.ReplicaPosition> replicas = state.replicas();
        family(out, "replica_sequence", "gauge", "The sequence a replica has acknowledged holding.");
        for (Response.ReplicaPosition replica : replicas) {
            replicaSample(out, "replica_sequence", replica.replicaId(), replica.acknowledgedSequence());
        }
        family(out, "replica_lag_records", "gauge",
                "How many records a replica is behind this broker's log.");
        for (Response.ReplicaPosition replica : replicas) {
            // Floored at zero. A replica reporting a position beyond the leader's is a replica
            // holding records the leader does not, which is divergence and is reported as such --
            // a negative lag would only make a graph look broken.
            long lag = Math.max(0, state.nextSequence() - replica.acknowledgedSequence());
            replicaSample(out, "replica_lag_records", replica.replicaId(), lag);
        }
        family(out, "replica_last_contact_seconds", "gauge",
                "How long since a replica last fetched from this broker.");
        for (Response.ReplicaPosition replica : replicas) {
            out.append(PREFIX).append("replica_last_contact_seconds{replica=\"")
                    .append(escape(replica.replicaId())).append("\"} ")
                    .append(number(replica.millisSinceContact() / 1000.0)).append('\n');
        }
        family(out, "replica_caught_up", "gauge", "1 if a replica holds everything this broker does.");
        for (Response.ReplicaPosition replica : replicas) {
            replicaSample(out, "replica_caught_up", replica.replicaId(), replica.caughtUp() ? 1 : 0);
        }
    }

    // ----------------------------------------------------------------------------------------
    // Writing the format
    // ----------------------------------------------------------------------------------------

    private static void family(StringBuilder out, String name, String type, String helpText) {
        help(out, name, helpText);
        type(out, name, type);
    }

    private static void help(StringBuilder out, String name, String text) {
        // HELP is the one place a newline or a backslash would break the line-oriented format, so
        // both are escaped here as well as in label values. Quotes need no escaping in HELP.
        out.append("# HELP ").append(PREFIX).append(name).append(' ')
                .append(text.replace("\\", "\\\\").replace("\n", "\\n")).append('\n');
    }

    private static void type(StringBuilder out, String name, String type) {
        out.append("# TYPE ").append(PREFIX).append(name).append(' ').append(type).append('\n');
    }

    private void gauge(StringBuilder out, String name, String helpText, double value) {
        family(out, name, "gauge", helpText);
        out.append(PREFIX).append(name).append(' ').append(number(value)).append('\n');
    }

    private void counter(StringBuilder out, String name, String helpText, long value) {
        family(out, name, "counter", helpText);
        out.append(PREFIX).append(name).append(' ').append(value).append('\n');
    }

    private void queueSample(StringBuilder out, String name, String queue, long value) {
        out.append(PREFIX).append(name).append("{queue=\"").append(escape(queue)).append("\"} ")
                .append(value).append('\n');
    }

    private void refusalSample(StringBuilder out, String reason, long value) {
        out.append(PREFIX).append("puts_refused_total{reason=\"").append(reason).append("\"} ")
                .append(value).append('\n');
    }

    private void replicaSample(StringBuilder out, String name, String replica, long value) {
        out.append(PREFIX).append(name).append("{replica=\"").append(escape(replica)).append("\"} ")
                .append(value).append('\n');
    }

    /**
     * A number the format will accept, whatever the machine's locale.
     *
     * <p>{@code Locale.ROOT} is not decoration. Default formatting on a machine set to most of
     * Europe or to India writes {@code 0,001}, and a scrape of that is not slightly wrong -- the
     * parser rejects the line, so the metric vanishes on exactly the hosts nobody tested on. An
     * integral value is written without a fractional part because the format prefers it and because
     * it keeps the common case exact.
     */
    static String number(double value) {
        if (value == Math.rint(value) && !Double.isInfinite(value)
                && Math.abs(value) < 1e15) {
            return Long.toString((long) value);
        }
        return String.format(Locale.ROOT, "%.6f", value);
    }

    /** A bucket bound, in seconds, from nanoseconds. */
    static String seconds(long nanos) {
        return number(nanos / 1_000_000_000.0);
    }

    /**
     * A label value the format will accept.
     *
     * <p>Queue names come from clients, so this is the one place in the exporter where untrusted
     * text reaches the output. A queue called {@code a"b} would otherwise close the label early and
     * produce a line that parses as something else entirely.
     */
    static String escape(String value) {
        if (value.indexOf('\\') < 0 && value.indexOf('"') < 0 && value.indexOf('\n') < 0) {
            return value;
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}
