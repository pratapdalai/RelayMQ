package com.relaymq.client;

import com.relaymq.api.PropertyValue;
import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.TestPorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The upgrade itself: stop a released broker, start this build on what it left, and look.
 *
 * <p>Each directory under {@code src/test/resources/golden} is the data directory of a released
 * broker, killed in the middle of the work {@link ReleasedDirectory} describes -- with a message in
 * flight, two transactions prepared and unresolved, a backlog on two subscriptions and a message on
 * a dead-letter queue. Every test here starts the build under test on a copy of each one and asks
 * it, through an ordinary client, for what a customer would expect to still be there.
 *
 * <p>There is no migration step in any of these tests, and that is the claim being tested: an
 * upgrade is replacing the release and starting it.
 */
class UpgradeFromReleaseTest {

    /**
     * The releases whose directories are kept. One per log format is what matters; add a release
     * here when it changes {@code LogSegment.FORMAT_VERSION}, with the directory it wrote.
     */
    private static final List<String> RELEASES = List.of("0.1.0");

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;
    private RelayMqClient client;
    private Path dataDirectory;
    private int port;

    /** What one test does with a broker started on one release's directory. */
    @FunctionalInterface
    private interface Upgraded {
        void check(String release) throws Exception;
    }

    private void onEveryRelease(Upgraded body) throws Exception {
        for (String release : RELEASES) {
            dataDirectory = copyOf(release);
            port = TestPorts.next();
            startBroker();
            try {
                body.check(release);
            } finally {
                stopBroker();
            }
        }
    }

    private static Path golden(String release) throws Exception {
        URL directory = UpgradeFromReleaseTest.class.getResource("/golden/" + release);
        assertNotNull(directory, "no data directory is kept for release " + release);
        return Path.of(directory.toURI());
    }

    /** A copy, because starting a broker on a directory writes to it and a fixture must not move. */
    private Path copyOf(String release) throws Exception {
        Path source = golden(release);
        Path target = tempDir.resolve(release + "-" + System.nanoTime());
        try (var files = Files.walk(source)) {
            for (Path file : files.toList()) {
                Path destination = target.resolve(source.relativize(file).toString());
                if (Files.isDirectory(file)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(file, destination);
                }
            }
        }
        return target;
    }

    private void startBroker() throws Exception {
        manager = QueueManager.open(dataDirectory, WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withPort(port));
        client = RelayMqClient.connect(ClientConfig.of("127.0.0.1", port, "after-the-upgrade")
                .withRequestTimeout(Duration.ofSeconds(10))
                .withConnectTimeout(Duration.ofSeconds(5)));
    }

    @AfterEach
    void stopBroker() throws IOException {
        if (client != null) {
            client.close();
            client = null;
        }
        if (server != null) {
            server.close();
            server = null;
        }
        if (manager != null) {
            manager.close();
            manager = null;
        }
    }

    private void restartBroker() throws Exception {
        stopBroker();
        startBroker();
    }

    /** Takes and acknowledges everything ready on a queue, and returns the bodies in order. */
    private List<String> drain(String queue) {
        List<String> bodies = new ArrayList<>();
        Optional<RelayMqMessage> message;
        while ((message = client.get(queue)).isPresent()) {
            bodies.add(name(message.get()));
            client.acknowledge(message.get());
        }
        return bodies;
    }

    /** A message's body, or the name it carries where the body is too large to be one. */
    private static String name(RelayMqMessage message) {
        return message.propertyText("name").orElseGet(message::bodyAsString);
    }

    private Set<String> queueNames() {
        Set<String> names = new TreeSet<>();
        for (QueueStatistics queue : client.queueStatistics()) {
            names.add(queue.queue());
        }
        return names;
    }

    private SubscriptionStatistics subscription(String name) {
        return client.subscriptionStatistics().stream()
                .filter(subscription -> subscription.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no subscription named " + name));
    }

    @Test
    @DisplayName("the directories kept are the ones the releases wrote, in the formats they wrote")
    void theFixturesAreInTheFormatsTheirReleasesWrote() throws Exception {
        Set<Integer> formats = new HashSet<>();
        for (String release : RELEASES) {
            try (var segments = Files.list(golden(release).resolve("wal"))) {
                for (Path segment : segments.toList()) {
                    int format = ByteBuffer.wrap(Files.readAllBytes(segment)).getInt(8);
                    formats.add(format);
                    assertTrue(format >= LogSegment.OLDEST_READABLE_VERSION
                            && format <= LogSegment.FORMAT_VERSION, release + " is in log format "
                            + format + ", which this build does not claim to read");
                }
            }
        }
        // A format this build says it reads, with no directory here written in it, is a claim that
        // nothing tests. The newest is excused until a release that writes it has been published.
        for (int format = LogSegment.OLDEST_READABLE_VERSION;
                format < LogSegment.FORMAT_VERSION; format++) {
            assertTrue(formats.contains(format), "no directory under src/test/resources/golden"
                    + " was written in log format " + format + ". Keep one from the last release"
                    + " that wrote it; see ReleasedDirectory.");
        }
        assertFalse(formats.isEmpty());
    }

    @Test
    @DisplayName("every queue is there, holding what it held, and the purged and deleted are not")
    void theQueuesComeBack() throws Exception {
        onEveryRelease(release -> {
            Set<String> names = queueNames();
            names.removeIf(name -> name.startsWith("RelayMQ.SUB."));
            assertEquals(Set.of(ReleasedDirectory.ORDERS, ReleasedDirectory.ORDERS_DLQ,
                    ReleasedDirectory.PAYMENTS, ReleasedDirectory.PAYMENTS_DLQ,
                    ReleasedDirectory.SCRATCH), names,
                    release + ": the queue that was deleted stays deleted");

            assertEquals(0, client.queueStatistics(ReleasedDirectory.SCRATCH).depth(),
                    release + ": the queue that was purged stays empty");
            assertEquals(ReleasedDirectory.ORDERS_READY.size(),
                    client.queueStatistics(ReleasedDirectory.ORDERS).depth(), release);

            // In the order they would have been delivered before the upgrade, which also says the
            // message that was in flight when the broker was killed is back at the front, the one
            // that was consumed is gone, and the one rolled back never arrived.
            assertEquals(ReleasedDirectory.ORDERS_READY, drain(ReleasedDirectory.ORDERS), release);
        });
    }

    @Test
    @DisplayName("a message comes back with its properties as the types they were, and its expiry")
    void aMessageIsWhatItWas() throws Exception {
        onEveryRelease(release -> {
            // By selector, which is the broker reading the old properties and not just returning
            // them: a number that had come back as text would not be greater than anything.
            RelayMqMessage order = client.get(ReleasedDirectory.ORDERS, "amount > 100 AND express")
                    .orElseThrow(() -> new AssertionError(release + ": nothing matched"));

            assertEquals("order-3", order.bodyAsString());
            assertEquals(Optional.of(PropertyValue.of("acme \u2014 Zürich")),
                    order.property("customer"));
            assertEquals(Optional.of(PropertyValue.of(250)), order.property("amount"));
            assertEquals(Optional.of(PropertyValue.of(true)), order.property("express"));
            assertEquals(Optional.of(PropertyValue.of(12.5d)), order.property("weight"));
            assertEquals(Optional.of(PropertyValue.of(9_000_000_000L)), order.property("total"));
            assertEquals(0, order.redeliveryCount(), "a kill mid-delivery is not a redelivery");
            client.acknowledge(order);

            RelayMqMessage expiring = client.get(ReleasedDirectory.ORDERS).orElseThrow();
            assertEquals("order-4", expiring.bodyAsString());
            assertEquals(Optional.of(expiring.enqueueTime().plus(ReleasedDirectory.A_CENTURY)),
                    expiring.expiryTime(), release);
            client.acknowledge(expiring);

            // Past 64 KiB, and read back out of the release's segment: it is not in any cache.
            RelayMqMessage big = client.get(ReleasedDirectory.ORDERS).orElseThrow();
            assertArrayEquals(ReleasedDirectory.bigBody(), big.body(), release);
            client.acknowledge(big);
        });
    }

    @Test
    @DisplayName("a transaction prepared before the upgrade is still in doubt, and still resolvable")
    void preparedTransactionsSurvive() throws Exception {
        onEveryRelease(release -> {
            assertEquals(Set.of(ReleasedDirectory.TO_COMMIT, ReleasedDirectory.TO_ROLL_BACK),
                    new HashSet<>(client.preparedTransactions()), release);
            assertEquals(ReleasedDirectory.ORDERS_READY, drain(ReleasedDirectory.ORDERS),
                    release + ": nothing a prepared transaction holds is visible yet");

            client.rollbackPrepared(ReleasedDirectory.TO_ROLL_BACK);
            assertEquals(List.of(), drain(ReleasedDirectory.ORDERS),
                    release + ": rolled back, so its put never happened");

            client.commitPrepared(ReleasedDirectory.TO_COMMIT);
            assertEquals(List.of("order-7-in-doubt"), drain(ReleasedDirectory.ORDERS), release
                    + ": committed, so its put arrives -- and the message it acknowledged,"
                    + " order-1, does not come back");
            assertEquals(List.of(), client.preparedTransactions(), release);
        });
    }

    @Test
    @DisplayName("subscriptions keep their backlog, and go on filtering as they were told to")
    void subscriptionsSurvive() throws Exception {
        onEveryRelease(release -> {
            SubscriptionStatistics billing = subscription("billing");
            SubscriptionStatistics audit = subscription("audit");
            assertEquals(2, client.subscriptionStatistics().size(),
                    release + ": the subscription that was removed stays removed");
            assertEquals(ReleasedDirectory.BILLING_FILTER, billing.topicFilter());
            assertEquals(ReleasedDirectory.BILLING_SELECTOR, billing.selector());
            assertTrue(billing.durable());
            assertEquals(ReleasedDirectory.AUDIT_FILTER, audit.topicFilter());
            assertFalse(audit.hasSelector());

            assertEquals(ReleasedDirectory.BILLING_BACKLOG, drain(billing.queue()), release);
            assertEquals(ReleasedDirectory.AUDIT_BACKLOG, drain(audit.queue()), release);

            // The filter and the selector were read from the old log, and are what routes these.
            byte[] body = "after".getBytes(StandardCharsets.UTF_8);
            assertEquals(1, client.publish("orders/eu/created", body,
                    PutOptions.defaults().withProperty("amount", 50)), "audit only: too small");
            assertEquals(1, client.publish("orders/eu/cancelled", body,
                    PutOptions.defaults().withProperty("amount", 5000)), "billing only");
            assertEquals(0, client.publish("invoices/eu/created", body,
                    PutOptions.defaults().withProperty("amount", 5000)), "neither");
            assertEquals(1, subscription("billing").depth());
            assertEquals(1, subscription("audit").depth());
        });
    }

    @Test
    @DisplayName("a dead-lettered message is still on its queue, and the rule that sent it still holds")
    void deadLetteringSurvives() throws Exception {
        onEveryRelease(release -> {
            RelayMqMessage dead = client.get(ReleasedDirectory.PAYMENTS_DLQ).orElseThrow(
                    () -> new AssertionError(release + ": the dead-letter queue is empty"));
            assertEquals("poison", dead.bodyAsString());
            assertEquals(Optional.of(PropertyValue.of(ReleasedDirectory.PAYMENTS)),
                    dead.property("RELAYMQ_SourceQueue"));
            assertTrue(dead.property("RELAYMQ_RedeliveryCount").orElseThrow()
                            instanceof PropertyValue.IntValue,
                    release + ": a count is a number, which is what a selector on it needs");
            client.acknowledge(dead);
            assertEquals(0, client.queueStatistics(ReleasedDirectory.PAYMENTS).depth());

            // The queue's definition -- how many returns, and where to -- came out of the old log.
            client.put(ReleasedDirectory.PAYMENTS, "poison after the upgrade");
            for (int i = 0; i <= ReleasedDirectory.PAYMENTS_MAX_REDELIVERY; i++) {
                client.negativeAcknowledge(client.get(ReleasedDirectory.PAYMENTS).orElseThrow(
                        () -> new AssertionError(release + ": dead-lettered too early")));
            }
            assertEquals(Optional.empty(), client.get(ReleasedDirectory.PAYMENTS));
            assertEquals(List.of("poison after the upgrade"),
                    drain(ReleasedDirectory.PAYMENTS_DLQ), release);
        });
    }

    @Test
    @DisplayName("the upgraded broker writes on in the same directory, and restarts on the result")
    void theUpgradedBrokerCarriesOn() throws Exception {
        onEveryRelease(release -> {
            client.put(ReleasedDirectory.ORDERS, "written after the upgrade");
            client.acknowledge(client.get(ReleasedDirectory.ORDERS).orElseThrow());

            restartBroker();

            List<String> expected = new ArrayList<>(ReleasedDirectory.ORDERS_READY);
            expected.remove(0);
            expected.add("written after the upgrade");
            assertEquals(expected, drain(ReleasedDirectory.ORDERS),
                    release + ": the release's records and this build's, as one log");
            assertEquals(Set.of(ReleasedDirectory.TO_COMMIT, ReleasedDirectory.TO_ROLL_BACK),
                    new HashSet<>(client.preparedTransactions()),
                    release + ": still in doubt after a second restart");

            // What the release wrote is still what the release wrote, wherever this build writes a
            // later format than it found: its records went into a segment of their own. Where the
            // two formats are the same there is nothing to keep apart, and it wrote on in place.
            try (var segments = Files.list(golden(release).resolve("wal"))) {
                for (Path original : segments.toList()) {
                    byte[] released = Files.readAllBytes(original);
                    if (ByteBuffer.wrap(released).getInt(8) < LogSegment.FORMAT_VERSION) {
                        assertArrayEquals(released, Files.readAllBytes(
                                dataDirectory.resolve("wal").resolve(original.getFileName())),
                                release + ": a segment in an older format was written to");
                    }
                }
            }
        });
    }
}
