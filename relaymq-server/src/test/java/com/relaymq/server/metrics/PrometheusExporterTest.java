package com.relaymq.server.metrics;

import com.relaymq.api.PropertyValue;

import com.relaymq.api.selector.Selector;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.Message;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.topic.Subscription;
import com.relaymq.api.topic.TopicFilter;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.BrokerMetrics;
import com.relaymq.server.replication.ReplicationService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The scrape, read as a string.
 *
 * <p>No socket and no scraper. Rendering is a pure function of the broker's state, which is the
 * whole reason it is a separate class from the endpoint that serves it, so the properties that
 * matter -- that the format is well formed, that a counter is a counter, that a queue name cannot
 * break a line -- are properties of a string and are tested as such.
 *
 * <p>What a test here cannot prove is that Prometheus accepts the output, because Prometheus is not
 * on this machine. So these assert the rules of the exposition format directly and in detail,
 * including the two that are silently fatal: non-cumulative histogram buckets, and a decimal comma.
 */
class PrometheusExporterTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path directory;

    private QueueManager manager;
    private ReplicationService replication;
    private PrometheusExporter exporter;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(directory);
        replication = ReplicationService.standalone(manager);
        exporter = new PrometheusExporter(manager, replication, BrokerMetrics.standalone());
    }

    @AfterEach
    void close() throws IOException {
        replication.close();
        manager.close();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Every sample line, with the comment lines dropped. */
    private static List<String> samples(String scrape) {
        List<String> lines = new ArrayList<>();
        for (String line : scrape.split("\n")) {
            if (!line.isBlank() && !line.startsWith("#")) {
                lines.add(line);
            }
        }
        return lines;
    }

    private static String valueOf(String scrape, String sample) {
        for (String line : samples(scrape)) {
            int space = line.lastIndexOf(' ');
            if (line.substring(0, space).equals(sample)) {
                return line.substring(space + 1);
            }
        }
        throw new AssertionError("no sample '" + sample + "' in:\n" + scrape);
    }

    // ----------------------------------------------------------------------------------------
    // The format itself
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("every sample line is name, optional labels, a space and one number")
    void everyLineIsWellFormed() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("one"));

        String scrape = exporter.render();
        assertFalse(samples(scrape).isEmpty(), "a scrape with no samples is not a scrape");

        for (String line : samples(scrape)) {
            assertTrue(line.matches("^relaymq_[a-z0-9_]+(\\{[^}]*})? -?[0-9.eE+]+$"),
                    "not a well-formed sample line: '" + line + "'");
        }
        assertTrue(scrape.endsWith("\n"), "the format is line-oriented; the last line needs its end");
    }

    @Test
    @DisplayName("each metric family declares HELP and TYPE once, before its samples")
    void headersComeOncePerFamily() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.persistent("SECOND"));

        String scrape = exporter.render();
        List<String> helps = new ArrayList<>();
        List<String> types = new ArrayList<>();
        for (String line : scrape.split("\n")) {
            if (line.startsWith("# HELP ")) {
                helps.add(line.split(" ")[2]);
            } else if (line.startsWith("# TYPE ")) {
                types.add(line.split(" ")[2]);
            }
        }
        assertEquals(helps.size(), helps.stream().distinct().count(),
                "a family declared twice is rejected by a strict parser: " + helps);
        assertEquals(types.size(), types.stream().distinct().count(), "duplicate TYPE: " + types);
        assertEquals(helps, types, "every family needs both, in the same order");

        // Two queues, one header: the mistake this guards against is a header per sample.
        assertEquals(1, helps.stream().filter("relaymq_queue_depth"::equals).count());
        assertEquals(2, samples(scrape).stream()
                .filter(line -> line.startsWith("relaymq_queue_depth{")).count());
    }

    @Test
    @DisplayName("counters are named _total and gauges are not")
    void countersAreNamedAsCounters() throws IOException {
        String scrape = exporter.render();
        for (String line : scrape.split("\n")) {
            if (!line.startsWith("# TYPE ")) {
                continue;
            }
            String[] parts = line.split(" ");
            String name = parts[2];
            String type = parts[3];
            if (type.equals("counter")) {
                assertTrue(name.endsWith("_total"),
                        "a counter is conventionally named _total, and tooling relies on it: " + name);
            } else if (type.equals("gauge")) {
                assertFalse(name.endsWith("_total"),
                        "a gauge named _total will be read as a counter and rate()d: " + name);
            }
        }
    }

    @Test
    @DisplayName("a decimal point, whatever the machine's locale")
    void numbersUseADecimalPoint() {
        // The failure this prevents is invisible on the machine it was written on. Default
        // formatting in much of Europe and in India writes 0,001, and Prometheus does not accept a
        // line with a comma in the number -- it drops the metric, on exactly the hosts nobody tested.
        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.GERMANY);
            assertEquals("0.000100", PrometheusExporter.seconds(100_000L));
            assertEquals("1.500000", PrometheusExporter.number(1.5));
            assertEquals("1", PrometheusExporter.number(1.0), "an exact value stays exact");
            assertEquals("0", PrometheusExporter.number(0.0));
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    @DisplayName("a queue name cannot break out of its label")
    void queueNamesAreEscaped() {
        // Queue names come from clients, so this is where untrusted text reaches the output. A name
        // containing a quote would otherwise close the label early and the rest of the line would
        // parse as something else entirely.
        assertEquals("a\\\"b", PrometheusExporter.escape("a\"b"));
        assertEquals("a\\\\b", PrometheusExporter.escape("a\\b"));
        assertEquals("a\\nb", PrometheusExporter.escape("a\nb"));
        assertEquals("ORDERS", PrometheusExporter.escape("ORDERS"), "the ordinary case is untouched");
    }

    // ----------------------------------------------------------------------------------------
    // The numbers
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("queue depth, in flight and the lifetime totals say what the queue says")
    void queueNumbersMatchTheQueue() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("one"));
        manager.put(ORDERS, bytes("two"));
        Message delivered = manager.get(ORDERS).orElseThrow();
        manager.acknowledge(ORDERS, delivered.id());

        String scrape = exporter.render();
        QueueManager.QueueStats queue = manager.queueStats(ORDERS).orElseThrow();

        assertEquals(String.valueOf(queue.depth()),
                valueOf(scrape, "relaymq_queue_depth{queue=\"ORDERS\"}"));
        assertEquals("2", valueOf(scrape, "relaymq_queue_enqueued_total{queue=\"ORDERS\"}"));
        assertEquals("1", valueOf(scrape, "relaymq_queue_acknowledged_total{queue=\"ORDERS\"}"));
        assertEquals("1", valueOf(scrape, "relaymq_queue_persistent{queue=\"ORDERS\"}"));
    }

    @Test
    @DisplayName("what a prepared transaction is holding is exported per queue and once overall")
    void preparedTransactionsAreExported() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("one"));
        long messageId = manager.get(ORDERS).orElseThrow().id();
        long txn = manager.beginTransaction();
        manager.acknowledge(ORDERS, messageId, txn);
        manager.prepare(txn, new Xid(1, bytes("global-transaction"), bytes("a")));

        String scrape = exporter.render();

        // The alertable one. Anything above zero for long is a distributed transaction nobody
        // finished, holding messages no consumer will ever be offered.
        assertEquals("1", valueOf(scrape, "relaymq_prepared_transactions"));
        assertEquals("1", valueOf(scrape, "relaymq_queue_in_doubt{queue=\"ORDERS\"}"));
        assertEquals("1", valueOf(scrape, "relaymq_queue_in_flight{queue=\"ORDERS\"}"),
                "a reserved message is still in flight; in-doubt says how much of it is");
        assertEquals("0", valueOf(scrape, "relaymq_queue_depth{queue=\"ORDERS\"}"));

        manager.commitPrepared(new Xid(1, bytes("global-transaction"), bytes("a")));
        String after = exporter.render();
        assertEquals("0", valueOf(after, "relaymq_prepared_transactions"));
        assertEquals("0", valueOf(after, "relaymq_queue_in_doubt{queue=\"ORDERS\"}"));
    }

    @Test
    @DisplayName("the selector scan counter reports what filtering cost")
    void selectorScansAreExported() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < 5; i++) {
            manager.put(ORDERS, bytes("message-" + i),
                    QueueManager.PutOptions.defaults()
                            .withProperties(Map.of("region", PropertyValue.of("EU"))));
        }

        assertEquals("0", valueOf(exporter.render(), "relaymq_selector_scanned_messages_total"),
                "nothing has been scanned before any get");

        // A selector nothing matches walks the whole queue, which is the cost worth exporting: the
        // consumer gets NoMessage and the broker did five evaluations to decide it.
        assertTrue(manager.get(ORDERS, Selector.parse("region = 'US'")).isEmpty());

        assertEquals("5", valueOf(exporter.render(), "relaymq_selector_scanned_messages_total"));
        assertTrue(exporter.render().contains("# TYPE relaymq_selector_scanned_messages_total counter"),
                "it is a total the scraper divides, not a rate computed here");
    }

    @Test
    @DisplayName("the subscription gauge counts what is routing, durable or not")
    void subscriptionsAreCounted() throws IOException {
        assertEquals("0", valueOf(exporter.render(), "relaymq_subscriptions"),
                "a broker nobody has subscribed to");

        manager.createSubscription(new Subscription("kept", TopicFilter.parse("orders/#"), "", true));
        manager.createSubscription(
                new Subscription("fleeting", TopicFilter.parse("orders/eu/+"), "", false));

        assertEquals("2", valueOf(exporter.render(), "relaymq_subscriptions"),
                "a non-durable subscription routes publications too, so it counts");
        assertTrue(exporter.render().contains("# TYPE relaymq_subscriptions gauge"),
                "how many exist now, not how many have ever existed");

        manager.deleteSubscription("fleeting");

        assertEquals("1", valueOf(exporter.render(), "relaymq_subscriptions"),
                "a gauge goes down, which is what makes it the wrong shape for the three below");
    }

    @Test
    @DisplayName("publications and the copies they fan out into are counted apart")
    void fanOutIsCounted() throws IOException {
        manager.createSubscription(new Subscription("eu", TopicFilter.parse("orders/eu/#"), "", true));
        manager.createSubscription(new Subscription("all", TopicFilter.parse("#"), "", true));

        manager.publish("orders/eu/new", bytes("one"));

        // The pair is the point: one publication, two copies. Neither number alone says how wide the
        // fan-out is, and the width is what decides whether a topic is cheap.
        assertEquals("1", valueOf(exporter.render(), "relaymq_publications_total"));
        assertEquals("2", valueOf(exporter.render(), "relaymq_publication_copies_total"));

        manager.publish("orders/us/new", bytes("two"));

        assertEquals("2", valueOf(exporter.render(), "relaymq_publications_total"));
        assertEquals("3", valueOf(exporter.render(), "relaymq_publication_copies_total"),
                "only the catch-all matched the second one");

        String scrape = exporter.render();
        assertTrue(scrape.contains("# TYPE relaymq_publications_total counter"));
        assertTrue(scrape.contains("# TYPE relaymq_publication_copies_total counter"));
    }

    @Test
    @DisplayName("a publication nobody wanted is counted as discarded, not as delivered")
    void discardedPublicationsAreCounted() throws IOException {
        manager.createSubscription(new Subscription("eu", TopicFilter.parse("orders/eu/#"), "", true));

        manager.publish("shipping/eu/late", bytes("nobody asked"));

        // This is the counter that answers "is anything listening?", which no queue metric can: a
        // topic with no subscribers has no depth to be zero, because it has no queue at all.
        assertEquals("1", valueOf(exporter.render(), "relaymq_publications_discarded_total"));
        assertEquals("1", valueOf(exporter.render(), "relaymq_publications_total"),
                "it was still a publication the broker accepted");
        assertEquals("0", valueOf(exporter.render(), "relaymq_publication_copies_total"),
                "and it produced nothing, which is why it wrote no bytes");

        manager.publish("orders/eu/new", bytes("somebody asked"));

        assertEquals("1", valueOf(exporter.render(), "relaymq_publications_discarded_total"),
                "a delivered publication must not advance it");
        assertTrue(exporter.render().contains("# TYPE relaymq_publications_discarded_total counter"));
    }

    @Test
    @DisplayName("the fsync histogram's buckets are cumulative and +Inf equals the count")
    void forceBucketsAreCumulative() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        for (int i = 0; i < 20; i++) {
            manager.put(ORDERS, bytes("message-" + i));
        }

        String scrape = exporter.render();
        long previous = -1;
        long infinite = -1;
        for (String line : samples(scrape)) {
            if (!line.startsWith("relaymq_log_force_seconds_bucket{")) {
                continue;
            }
            long value = Long.parseLong(line.substring(line.lastIndexOf(' ') + 1));
            assertTrue(value >= previous,
                    "buckets must not go backwards; emitting them non-cumulatively makes every "
                            + "quantile a scraper computes wrong, and nothing complains: " + line);
            previous = value;
            if (line.contains("le=\"+Inf\"")) {
                infinite = value;
            }
        }
        String count = valueOf(scrape, "relaymq_log_force_seconds_count");
        assertEquals(count, String.valueOf(infinite),
                "the +Inf bucket counts everything, so it is the count by definition");
        assertTrue(Long.parseLong(count) > 0, "the puts above should have forced something");
    }

    @Test
    @DisplayName("the fsync total is seconds, not nanoseconds")
    void forceSumIsInSeconds() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("one"));

        String scrape = exporter.render();
        double sum = Double.parseDouble(valueOf(scrape, "relaymq_log_force_seconds_sum"));
        WriteAheadLog.ForceStats stats = manager.forceStats();

        assertEquals(stats.totalNanos() / 1_000_000_000.0, sum, 1e-6,
                "a sum in the wrong unit is the kind of thing that reads as a nine-hour fsync");
        assertTrue(sum < 60, "and it should be a plausible number of seconds, not " + sum);
    }

    @Test
    @DisplayName("a standalone broker reports itself leader and accepting writes")
    void standaloneReportsItsRole() throws IOException {
        String scrape = exporter.render();
        assertEquals("1", valueOf(scrape, "relaymq_replication_role{role=\"leader\"}"));
        assertEquals("0", valueOf(scrape, "relaymq_replication_role{role=\"follower\"}"));
        assertEquals("1", valueOf(scrape, "relaymq_replication_accepting_writes"),
                "a broker with no replicas to wait for can always acknowledge");
        assertEquals("0", valueOf(scrape, "relaymq_replication_elections_total"),
                "a broker that does not elect its leader has stood in no elections");
    }

    @Test
    @DisplayName("the log numbers follow the log")
    void logNumbersFollowTheLog() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, bytes("one"));

        String scrape = exporter.render();
        QueueManager.LogStats log = manager.logStats();
        assertEquals(String.valueOf(log.nextSequence()), valueOf(scrape, "relaymq_log_next_sequence"));
        assertEquals(String.valueOf(log.segments()), valueOf(scrape, "relaymq_log_segments"));
        assertEquals("0", valueOf(scrape, "relaymq_log_oldest_sequence"),
                "nothing has been pruned, so the log still starts at zero");
        assertEquals("1", valueOf(scrape, "relaymq_log_live_messages"));
    }

    @Test
    @DisplayName("a broker with no queues still renders a valid scrape")
    void anEmptyBrokerRendersValidly() throws IOException {
        // The case a naive exporter breaks on: families with no samples. A HELP and TYPE with
        // nothing under them is legal and means "none", which is the honest answer and is different
        // from the metric being absent.
        String scrape = exporter.render();
        assertTrue(scrape.contains("# TYPE relaymq_queue_depth gauge"));
        assertTrue(samples(scrape).stream().noneMatch(line -> line.startsWith("relaymq_queue_depth{")));
        for (String line : samples(scrape)) {
            assertTrue(line.matches("^relaymq_[a-z0-9_]+(\\{[^}]*})? -?[0-9.eE+]+$"), line);
        }
    }

    @Test
    @DisplayName("the version goes out as labels on a constant, not as a value")
    void versionIsALabel() throws IOException {
        String scrape = exporter.render();
        assertTrue(scrape.contains("# TYPE relaymq_build_info gauge"));
        assertTrue(samples(scrape).stream().anyMatch(
                        line -> line.startsWith("relaymq_build_info{version=\"") && line.endsWith(" 1")),
                "build_info is always 1; the version it carries is in the label, because a version "
                        + "is not a number and a query needs it as a series: " + scrape);
    }

    // ----------------------------------------------------------------------------------------
    // Replication, driven without sockets
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a replica's lag is reported per replica, and falls as it catches up")
    void replicaLagIsReportedPerReplica() throws Exception {
        // A leader whose registry is driven directly. recordFetch is what a real fetch calls, so
        // this is the same bookkeeping a socket would produce, without the socket.
        try (QueueManager leader = QueueManager.open(directory.resolve("leader"));
             ReplicationService service = new ReplicationService(
                     com.relaymq.server.replication.ReplicationConfig.leader("broker-1"), leader)) {

            leader.beginEpoch("broker-1");
            leader.defineQueue(QueueConfig.persistent(ORDERS));
            for (int i = 0; i < 5; i++) {
                leader.put(ORDERS, bytes("message-" + i));
            }
            PrometheusExporter leaderExporter =
                    new PrometheusExporter(leader, service, BrokerMetrics.standalone());

            service.recordFetch("replica-1", 2);
            String behind = leaderExporter.render();
            long end = leader.nextSequence();
            assertEquals("2", valueOf(behind, "relaymq_replica_sequence{replica=\"replica-1\"}"));
            assertEquals(String.valueOf(end - 2),
                    valueOf(behind, "relaymq_replica_lag_records{replica=\"replica-1\"}"));
            assertEquals("0", valueOf(behind, "relaymq_replica_caught_up{replica=\"replica-1\"}"));

            service.recordFetch("replica-1", end);
            String caughtUp = leaderExporter.render();
            assertEquals("0", valueOf(caughtUp, "relaymq_replica_lag_records{replica=\"replica-1\"}"),
                    "a replica that has everything is nought behind, not negative");
            assertEquals("1", valueOf(caughtUp, "relaymq_replica_caught_up{replica=\"replica-1\"}"));
        }
    }

    @Test
    @DisplayName("lag never goes negative, even for a replica ahead of the leader")
    void lagIsFlooredAtZero() throws Exception {
        try (QueueManager leader = QueueManager.open(directory.resolve("ahead"));
             ReplicationService service = new ReplicationService(
                     com.relaymq.server.replication.ReplicationConfig.leader("broker-1"), leader)) {

            leader.beginEpoch("broker-1");
            // A replica claiming a position beyond the leader's log. That is divergence, reported as
            // such elsewhere; here the only question is that the graph does not go below the axis.
            service.recordFetch("replica-1", leader.nextSequence() + 500);

            String scrape = new PrometheusExporter(leader, service, BrokerMetrics.standalone()).render();
            assertEquals("0", valueOf(scrape, "relaymq_replica_lag_records{replica=\"replica-1\"}"));
        }
    }

    // ----------------------------------------------------------------------------------------
    // The histogram, on timings this machine's disk will not produce
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a force slower than every bucket still lands in +Inf")
    void theOverflowBucketCountsTheSlowOnes() {
        // The case no real scrape in this suite reaches: an fsync slower than the highest bound.
        // A mutation that dropped the overflow from the +Inf bucket survived the first campaign,
        // because every force in the tests was fast and the overflow was empty -- so the assertion
        // that +Inf equals the count held either way. It is the stalling disk the histogram is for.
        long[] bounds = {1_000_000L, 10_000_000L};
        long[] counts = {3, 2, 4};
        WriteAheadLog.ForceStats stalling =
                new WriteAheadLog.ForceStats(9, 5_000_000_000L, bounds, counts);

        StringBuilder out = new StringBuilder();
        PrometheusExporter.renderForces(out, stalling);
        String scrape = out.toString();

        assertEquals("3", valueOf(scrape, "relaymq_log_force_seconds_bucket{le=\"0.001000\"}"));
        assertEquals("5", valueOf(scrape, "relaymq_log_force_seconds_bucket{le=\"0.010000\"}"),
                "cumulative: three at or below a millisecond, two more by ten");
        assertEquals("9", valueOf(scrape, "relaymq_log_force_seconds_bucket{le=\"+Inf\"}"),
                "and the four that were slower than every bound, which is the whole point of +Inf");
        assertEquals("9", valueOf(scrape, "relaymq_log_force_seconds_count"));
        assertEquals("5", valueOf(scrape, "relaymq_log_force_seconds_sum"),
                "five seconds across nine forces, in seconds");
    }

    @Test
    @DisplayName("a histogram with nothing in it is still well formed")
    void anEmptyHistogramIsWellFormed() {
        StringBuilder out = new StringBuilder();
        PrometheusExporter.renderForces(out,
                new WriteAheadLog.ForceStats(0, 0, new long[] {1_000_000L}, new long[] {0, 0}));
        String scrape = out.toString();
        assertEquals("0", valueOf(scrape, "relaymq_log_force_seconds_bucket{le=\"+Inf\"}"));
        assertEquals("0", valueOf(scrape, "relaymq_log_force_seconds_count"));
        assertEquals("0", valueOf(scrape, "relaymq_log_force_seconds_sum"),
                "a broker that has forced nothing reports nought, not an absent metric");
    }

    @Test
    @DisplayName("a broker with no limits exports them as zero, and its refusals as nought")
    void anUnlimitedBrokerExportsItsLimitsAsZero() throws IOException {
        String scrape = exporter.render();

        // Present and zero, not absent. An alert written against a series that is missing never
        // fires, and never says that it cannot.
        assertEquals("0", valueOf(scrape, "relaymq_max_queue_depth"));
        assertEquals("0", valueOf(scrape, "relaymq_max_connections"));
        assertEquals("0", valueOf(scrape, "relaymq_min_free_disk_bytes"));
        assertEquals("0", valueOf(scrape, "relaymq_connections"));
        assertEquals("0", valueOf(scrape, "relaymq_connections_refused_total"));
        assertEquals("0", valueOf(scrape, "relaymq_puts_refused_total{reason=\"queue_full\"}"));
        assertEquals("0", valueOf(scrape, "relaymq_puts_refused_total{reason=\"disk_low\"}"));
    }

    @Test
    @DisplayName("the limits, the connections held and every refusal are exported as they stand")
    void limitsAndRefusalsAreExported() throws IOException {
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.limitQueueDepth(1);
        manager.put(ORDERS, bytes("fills it"));
        assertThrows(com.relaymq.core.ResourceLimitException.class,
                () -> manager.put(ORDERS, bytes("refused for depth")));

        manager.defineQueue(QueueConfig.persistent("PAYMENTS"));
        manager.requireFreeSpace(4_096, () -> 1_000);
        for (int i = 0; i < 2; i++) {
            assertThrows(com.relaymq.core.ResourceLimitException.class,
                    () -> manager.put("PAYMENTS", bytes("refused for disk")));
        }

        com.relaymq.server.ConnectionLimit connections = new com.relaymq.server.ConnectionLimit(2);
        connections.admit(false);
        connections.admit(false);
        connections.admit(true);
        for (int i = 0; i < 4; i++) {
            connections.admit(false);
        }

        String scrape = new PrometheusExporter(manager, replication, BrokerMetrics.standalone(),
                connections).render();

        // Every figure different from every other, so that two of them swapped would show.
        assertEquals("1", valueOf(scrape, "relaymq_max_queue_depth"));
        assertEquals("4096", valueOf(scrape, "relaymq_min_free_disk_bytes"));
        assertEquals("2", valueOf(scrape, "relaymq_max_connections"));
        assertEquals("3", valueOf(scrape, "relaymq_connections"),
                "the connection let in past the limit is still a connection");
        assertEquals("4", valueOf(scrape, "relaymq_connections_refused_total"));
        assertEquals("1", valueOf(scrape, "relaymq_puts_refused_total{reason=\"queue_full\"}"));
        assertEquals("2", valueOf(scrape, "relaymq_puts_refused_total{reason=\"disk_low\"}"));
    }

    @Test
    @DisplayName("the stats a caller passes in cannot be changed underneath the record")
    void forceStatsCopiesWhatItIsGiven() {
        // The accessors clone, which is what stops an exporter scribbling on the log's own figures.
        // This is the other half: the arrays handed to the constructor. forceStats() passes a static
        // array of bucket bounds, so a record that kept the reference would share it with every
        // snapshot the log ever takes.
        long[] bounds = {1_000_000L};
        long[] counts = {1, 0};
        WriteAheadLog.ForceStats stats = new WriteAheadLog.ForceStats(1, 500, bounds, counts);

        bounds[0] = 99;
        counts[0] = 99;

        assertEquals(1_000_000L, stats.bucketUpperNanos()[0],
                "the record kept the caller's array rather than a copy of it");
        assertEquals(1, stats.bucketCounts()[0]);
    }
}
