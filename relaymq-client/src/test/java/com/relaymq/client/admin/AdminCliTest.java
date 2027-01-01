package com.relaymq.client.admin;

import com.relaymq.api.txn.Xid;
import com.relaymq.client.ClientConfig;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.QueueDefinition;
import com.relaymq.client.SubscriptionStatistics;
import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.TestPorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The administration tool, run in process against a real broker.
 *
 * <p>Driven through {@link AdminCli#run} rather than {@code main} so that the exit status can be
 * checked without starting a JVM per case. A command line tool that can only be tested by launching
 * one tends to go untested, and then the day someone needs it in a hurry is the day its argument
 * parsing turns out to be wrong.
 */
class AdminCliTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path dataDirectory;

    private QueueManager manager;
    private RelayMqServer server;
    private int port;

    private ByteArrayOutputStream out;
    private ByteArrayOutputStream err;

    @BeforeEach
    void startBroker() throws Exception {
        port = TestPorts.next();
        manager = QueueManager.open(dataDirectory, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withPort(port));
        out = new ByteArrayOutputStream();
        err = new ByteArrayOutputStream();
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    /** Prepares a branch on the broker, as a client with a transaction manager behind it would. */
    private Xid prepareABranch(String name) throws Exception {
        Xid xid = new Xid(1, "global-transaction".getBytes(StandardCharsets.UTF_8),
                name.getBytes(StandardCharsets.UTF_8));
        manager.defineQueue(com.relaymq.core.queue.QueueConfig.persistent(ORDERS));
        long txn = manager.beginTransaction();
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8),
                QueueManager.PutOptions.defaults().inTransaction(txn));
        manager.prepare(txn, xid);
        return xid;
    }

    /** Runs the tool with the host and port already filled in. */
    private int cli(String... arguments) {
        String[] full = new String[arguments.length + 4];
        full[0] = "--host";
        full[1] = "127.0.0.1";
        full[2] = "--port";
        full[3] = Integer.toString(port);
        System.arraycopy(arguments, 0, full, 4, arguments.length);
        return new AdminCli(new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8)).run(full);
    }

    private String output() {
        return out.toString(StandardCharsets.UTF_8);
    }

    private String errors() {
        return err.toString(StandardCharsets.UTF_8);
    }

    /**
     * The one printed line that names something.
     *
     * <p>Assertions go against a row rather than the whole table, because the whole table contains
     * more than it looks: {@code "non-durable"} contains {@code "durable"}, and the rule under the
     * header is made of dashes, so a test for either against {@code output()} passes whatever the
     * tool printed.
     */
    private String row(String marker) {
        for (String line : output().split("\\R")) {
            if (line.contains(marker)) {
                return line;
            }
        }
        throw new AssertionError("no line mentioning " + marker + " in:\\n" + output());
    }

    /**
     * One cell of a printed table, found by its column heading.
     *
     * <p>Columns are read from the rule line under the header, which marks each one's span exactly.
     * Asserting this way rather than on a substring is what catches a table whose values are printed
     * under the wrong headings -- two numeric columns swapped read perfectly well as text, and a
     * test looking for "1" somewhere in the row passes either way, while an operator reading
     * "in flight: 400" when the queue is 400 deep acts on it.
     */
    private String cell(String marker, String column) {
        String[] lines = output().split("\\R");
        int rule = -1;
        for (int i = 0; i < lines.length; i++) {
            if (lines[i].startsWith("--")) {
                rule = i;
                break;
            }
        }
        if (rule < 1) {
            throw new AssertionError("no table in:\\n" + output());
        }
        String header = lines[rule - 1];
        String row = row(marker);
        int at = 0;
        for (String span : lines[rule].split(" +")) {
            int end = at + span.length();
            if (header.substring(at, Math.min(end, header.length())).trim().equals(column)) {
                return row.length() <= at ? "" : row.substring(at, Math.min(end, row.length())).trim();
            }
            // Columns are separated by two spaces; see Table.
            at = end + 2;
        }
        throw new AssertionError("no column " + column + " in:\\n" + output());
    }

    private RelayMqClient client() {
        return RelayMqClient.connect(ClientConfig.of("127.0.0.1", port, "test"));
    }

    @Test
    @DisplayName("define, queues and queue all agree with each other")
    void definesAndLists() {
        assertEquals(0, cli("define", ORDERS, "--dlq", "ORDERS.DLQ", "--max-redelivery", "3"));
        assertTrue(output().contains("defined persistent queue ORDERS"), output());

        out.reset();
        assertEquals(0, cli("queues"));
        String table = output();
        assertTrue(table.contains("QUEUE"), table);
        assertTrue(table.contains(ORDERS), table);
        assertTrue(table.contains("persistent"), table);
        assertTrue(table.contains("HELD"), "an operator needs to see what is being held: " + table);

        out.reset();
        assertEquals(0, cli("queue", ORDERS));
        assertTrue(output().contains("depth"), output());
        assertTrue(output().contains("held for consumers"), output());
    }

    @Test
    @DisplayName("an empty broker says so rather than printing an empty table")
    void anEmptyBrokerSaysSo() {
        assertEquals(0, cli("queues"));

        assertTrue(output().contains("no queues"), output());
    }

    @Test
    @DisplayName("put and get round-trip a message from the command line")
    void putAndGet() {
        cli("define", ORDERS);
        out.reset();

        assertEquals(0, cli("put", ORDERS, "hello from the cli"));
        assertTrue(output().contains("put message 1 on ORDERS"), output());

        out.reset();
        assertEquals(0, cli("get", ORDERS, "--ack"));
        assertTrue(output().contains("hello from the cli"), output());

        // Consumed, so the queue is empty again.
        out.reset();
        assertEquals(0, cli("get", ORDERS));
        assertTrue(output().contains("is empty"), output());
    }

    @Test
    @DisplayName("get puts the message back unless told to consume it")
    void getDoesNotConsumeByDefault() {
        cli("define", ORDERS);
        cli("put", ORDERS, "still needed");
        out.reset();

        assertEquals(0, cli("get", ORDERS));
        assertTrue(output().contains("returned to the queue"), output());

        // And the real consumer can still have it.
        try (RelayMqClient client = client()) {
            assertEquals("still needed", client.receive(ORDERS).orElseThrow().bodyAsString());
        }
    }

    @Test
    @DisplayName("browsing a queue does not spend the message's tolerance for poison")
    void browsingCostsTheMessageNothing() {
        // A limit of two, so that the third look would dead-letter the message if looking counted.
        cli("define", ORDERS, "--dlq", "ORDERS.DLQ", "--max-redelivery", "2");
        cli("define", "ORDERS.DLQ");
        cli("put", ORDERS, "still needed");

        for (int look = 1; look <= 6; look++) {
            out.reset();
            assertEquals(0, cli("get", ORDERS), "look " + look + ": " + errors());
            assertTrue(output().contains("still needed"), "look " + look + ": " + output());
            assertTrue(output().contains("redelivered 0 time(s)"),
                    "look " + look + " must not report a failure nobody reported: " + output());
            assertFalse(output().contains("abandoned"),
                    "look " + look + " must not report an abandonment either: " + output());
        }

        out.reset();
        assertEquals(0, cli("queue", "ORDERS.DLQ"));
        assertTrue(output().contains("depth               0"),
                "six looks at a message must not dead-letter it: " + output());
    }

    @Test
    @DisplayName("purge empties a queue and reports the count")
    void purgeReportsTheCount() {
        cli("define", ORDERS);
        cli("put", ORDERS, "one");
        cli("put", ORDERS, "two");
        out.reset();

        assertEquals(0, cli("purge", ORDERS));

        assertTrue(output().contains("purged 2 message(s) from ORDERS"), output());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("delete removes the queue")
    void deleteRemovesTheQueue() {
        cli("define", ORDERS);
        cli("put", ORDERS, "doomed");
        out.reset();

        assertEquals(0, cli("delete", ORDERS));

        assertTrue(output().contains("deleted ORDERS and 1 message(s)"), output());
        assertTrue(manager.queueNames().isEmpty());
    }

    @Test
    @DisplayName("info reports the broker, and warns that the connection is in the clear")
    void infoReportsTheBroker() {
        cli("define", ORDERS);
        cli("put", ORDERS, "waiting");
        out.reset();
        err.reset();

        assertEquals(0, cli("info"));

        String report = output();
        assertTrue(report.contains("v12 to v14, this connection v14"), report);
        assertTrue(report.lines().anyMatch(line -> line.matches("\\W*log format\\W+1\\W*")), report);
        assertTrue(report.contains("messages waiting"), report);
        assertTrue(report.contains("log size"), report);
        assertTrue(report.contains("body cache"),
                "a delivery can cost a disk read, so the cache belongs in the operator's view: "
                        + report);
        assertTrue(report.contains("hit rate"), report);
        assertTrue(errors().contains("not encrypted"),
                "an unencrypted admin session is worth saying out loud: " + errors());
    }

    @Test
    @DisplayName("info --json gives each version a name of its own")
    void infoAsJsonNamesTheVersions() {
        assertEquals(0, cli("--json", "info"));

        String json = output();
        assertTrue(json.contains("\"protocolVersion\":14"), json);
        assertTrue(json.contains("\"oldestProtocolVersion\":12"), json);
        assertTrue(json.contains("\"connectionProtocolVersion\":14"), json);
        assertTrue(json.contains("\"logFormat\":1"), json);
    }

    @Test
    @DisplayName("a prune that removes nothing explains why")
    void anUnproductivePruneExplainsItself() {
        cli("define", ORDERS);
        cli("put", ORDERS, "never acknowledged");
        out.reset();

        assertEquals(0, cli("prune"));

        String report = output();
        assertTrue(report.contains("nothing to remove"), report);
        assertTrue(report.contains("oldest record still needed"),
                "a prune that did nothing should say what is holding the log: " + report);
    }

    @Test
    @DisplayName("--json prints one parseable object per command")
    void jsonOutputIsMachineReadable() {
        cli("define", ORDERS);
        cli("put", ORDERS, "one");
        out.reset();

        assertEquals(0, cli("--json", "queues"));

        String json = output().strip();
        assertTrue(json.startsWith("[{") && json.endsWith("}]"), json);
        assertTrue(json.contains("\"queue\":\"ORDERS\""), json);
        assertTrue(json.contains("\"depth\":1"), json);
        assertTrue(json.contains("\"persistent\":true"), json);
        assertTrue(json.contains("\"held\":0"), json);
    }

    @Test
    @DisplayName("a queue name with a quote in it cannot break the JSON")
    void jsonEscapesWhatTheBrokerReturns() {
        // The broker will take this name, so the tool has to handle getting it back. A name is data,
        // not something a formatter may assume is well behaved.
        try (RelayMqClient client = client()) {
            client.defineQueue(QueueDefinition.persistent("WEIRD\"NAME"));
        }
        out.reset();

        assertEquals(0, cli("--json", "queues"));

        assertTrue(output().contains("\"WEIRD\\\"NAME\""),
                "the quote should be escaped, not emitted raw: " + output());
    }

    @Test
    @DisplayName("the broker's refusal is reported with its code, and exits non-zero")
    void brokerRefusalsExitNonZero() {
        int status = cli("queue", "NO.SUCH.QUEUE");

        assertEquals(1, status);
        assertTrue(errors().contains("UNKNOWN_QUEUE"), errors());
    }

    @Test
    @DisplayName("a command line that makes no sense exits differently from a refusal")
    void usageErrorsAreDistinguishable() {
        assertEquals(2, cli("--nonsense"), "an unknown option is a usage error");
        assertEquals(2, cli("purge"), "a missing queue name is a usage error");
        assertEquals(2, cli(), "no command at all is a usage error");
        assertTrue(errors().contains("queue name"), errors());
    }

    @Test
    @DisplayName("--help works without a broker to talk to")
    void helpNeedsNoBroker() {
        int status = new AdminCli(new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8))
                .run(new String[]{"--help"});

        assertEquals(0, status);
        assertTrue(output().contains("relaymq-admin"), output());
        assertTrue(output().contains("reload-security"), output());
        // The one thing the help must promise, because it is a security property of the tool.
        assertTrue(output().contains("never taken on the command line"), output());
    }

    @Test
    @DisplayName("replication reports a standalone broker as a leader with no replicas")
    void replicationReportsAStandaloneBroker() {
        int status = cli("replication");

        assertEquals(0, status);
        assertTrue(output().contains("leader"), output());
        assertTrue(output().contains("no replica has fetched from this broker"), output());
    }

    @Test
    @DisplayName("subscriptions lists what subscribed, with its filter and its selector")
    void listsSubscriptions() {
        try (RelayMqClient client = client()) {
            client.subscribe("shipping", "orders/+/shipped", null, true);
            client.subscribe("big-orders", "orders/#", "amount > 1000", false);
        }

        assertEquals(0, cli("subscriptions"));

        assertTrue(output().contains("SUBSCRIPTION"), output());
        assertTrue(output().contains("SELECTOR"), "the selector is a column: " + output());

        String durable = row("shipping");
        assertTrue(durable.contains("orders/+/shipped"), durable);
        assertTrue(durable.contains("durable"), durable);
        assertFalse(durable.contains("non-durable"),
                "a durable subscription must not be printed as a non-durable one: " + durable);
        // A dash, not a blank: a blank cell reads as a value that failed to print rather than one
        // that is not there. Asserted on the row, because the rule under the header is dashes.
        assertTrue(durable.contains(" - "), "an absent selector prints as a dash: " + durable);

        String selected = row("big-orders");
        assertTrue(selected.contains("orders/#"), selected);
        assertTrue(selected.contains("amount > 1000"), selected);
        assertTrue(selected.contains("non-durable"), selected);
    }

    @Test
    @DisplayName("subscriptions says so in words when there are none")
    void listsNoSubscriptions() {
        assertEquals(0, cli("subscriptions"));

        // An empty table looks like a tool that failed quietly.
        assertTrue(output().contains("no subscriptions"), output());
    }

    @Test
    @DisplayName("subscriptions --json names every field, and null for an absent selector")
    void subscriptionsJsonIsComplete() {
        try (RelayMqClient client = client()) {
            client.subscribe("shipping", "orders/+/shipped", null, true);
        }

        assertEquals(0, cli("--json", "subscriptions"));

        String json = output();
        for (String field : new String[]{"\"name\"", "\"topicFilter\"", "\"selector\"",
                "\"durable\"", "\"queue\"", "\"depth\"", "\"inFlight\""}) {
            assertTrue(json.contains(field), field + " missing from " + json);
        }
        // null rather than "", so that a script can tell "no selector" from one it cannot see.
        assertTrue(json.contains("\"selector\":null"), json);
    }

    @Test
    @DisplayName("the client reports an absent selector as absent, not as an empty one")
    void anAbsentSelectorIsNull() {
        try (RelayMqClient client = client()) {
            client.subscribe("shipping", "orders/+/shipped", null, true);

            SubscriptionStatistics subscription = client.subscriptionStatistics().get(0);

            // The broker sends an empty string where there is no selector; the client turns that
            // into null once, here, so that no caller has to decide for itself what an empty
            // selector would mean. Everything downstream -- the table's dash, the JSON null, a
            // console's "none" -- is reading this.
            assertNull(subscription.selector());
            assertFalse(subscription.hasSelector());
        }
    }

    @Test
    @DisplayName("the CLI and the admin API answer the same question the same way")
    void theCliAgreesWithTheApi() {
        try (RelayMqClient client = client()) {
            client.subscribe("shipping", "orders/+/shipped", null, true);
            client.publish("orders/eu/shipped", "one".getBytes(StandardCharsets.UTF_8));

            assertEquals(0, cli("subscriptions"));

            // Both go through the same command, so the depth the table prints is the depth the
            // broker holds -- not a number the tool worked out from a queue name it guessed.
            assertEquals(1, client.subscriptionStatistics().get(0).depth());
            // Read by column, so that the one message is under DEPTH and not under IN-FLIGHT. The
            // two are different facts about a subscriber and an operator acts differently on each.
            assertEquals("1", cell("shipping", "DEPTH"));
            assertEquals("0", cell("shipping", "IN-FLIGHT"));
        }
    }

    @Test
    @DisplayName("replication --json names every field a monitor would scrape")
    void replicationJsonIsComplete() {
        int status = cli("--json", "replication");

        assertEquals(0, status);
        String json = output();
        for (String field : new String[]{"\"role\"", "\"epoch\"", "\"leaderId\"",
                "\"nextSequence\"", "\"acceptingWrites\"", "\"minimumReplicas\"",
                "\"replicas\""}) {
            assertTrue(json.contains(field), field + " missing from " + json);
        }
    }

    @Test
    @DisplayName("promoting a broker that already leads is refused, and says so")
    void promotingALeaderIsRefused() {
        int status = cli("promote");

        assertEquals(1, status);
        assertTrue(errors().contains("already leads"), errors());
    }

    @Test
    @DisplayName("a broker that is not there is a failure, not a crash")
    void anAbsentBrokerIsReportedPlainly() throws Exception {
        server.close();
        server = null;

        int status = cli("info");

        assertEquals(1, status);
        assertNotEquals("", errors(), "the operator must be told something");
        assertTrue(errors().startsWith("relaymq-admin:"), errors());
    }

    // ----------------------------------------------------------------------------------------
    // Changing the cluster
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a standalone broker refuses to change a membership it does not have")
    void aStandaloneBrokerRefusesToChangeItsMembership() {
        // Which is the honest answer rather than an error: this broker answered, and what it said is
        // that there is nothing here to change. A fixed-role pair is configured, not voted on.
        assertNotEquals(0, cli("add-broker", "broker-2", "127.0.0.1", "7999"),
                "a refusal has to show up in the exit status or a script will not see it");
        assertTrue(output().contains("not in a cluster that elects"), output());
    }

    @Test
    @DisplayName("a refused change still prints the membership, and as parseable JSON")
    void aRefusedChangeStillPrintsTheMembership() {
        assertNotEquals(0, cli("--json", "remove-broker", "broker-2"));
        String json = output();
        assertTrue(json.contains("\"succeeded\":false"), json);
        assertTrue(json.contains("\"members\""), json);
        assertTrue(json.contains("\"joint\""), json);
    }

    @Test
    @DisplayName("adding a broker needs an id, a host and a port")
    void addingABrokerNeedsAnIdAHostAndAPort() {
        assertNotEquals(0, cli("add-broker"));
        assertTrue(errors().contains("broker id"), errors());
        assertNotEquals(0, cli("add-broker", "broker-2"));
        assertTrue(errors().contains("reach it at"), errors());
        assertNotEquals(0, cli("add-broker", "broker-2", "127.0.0.1"));
        assertTrue(errors().contains("port"), errors());
    }

    @Test
    @DisplayName("a port that is not a port is refused before the broker is troubled")
    void aPortThatIsNotAPortIsRefused() {
        assertNotEquals(0, cli("add-broker", "broker-2", "127.0.0.1", "70000"));
        assertTrue(errors().contains("between 1 and 65535"), errors());
        assertNotEquals(0, cli("add-broker", "broker-2", "127.0.0.1", "not-a-port"));
        assertTrue(errors().contains("between 1 and 65535"), errors());
    }

    @Test
    @DisplayName("removing a broker needs to say which one")
    void removingABrokerNeedsToSayWhichOne() {
        assertNotEquals(0, cli("remove-broker"));
        assertTrue(errors().contains("broker id"), errors());
    }

    // ------------------------------------------------------- prepared transactions

    @Test
    @DisplayName("the in-doubt list prints the identifier whole, ready to be pasted back")
    void listsPreparedTransactions() throws Exception {
        Xid branch = prepareABranch("a");

        assertEquals(0, cli("transactions"));

        // Whole, not elided. Two branches of one global transaction differ only at the end, and an
        // operator who resolved the wrong one because a table shortened it has no way back.
        assertEquals(branch.canonical(), cell(branch.canonical(), "BRANCH"));
        assertEquals("1", cell(branch.canonical(), "FORMAT"));
    }

    @Test
    @DisplayName("nothing in doubt is said in words, not with an empty table")
    void saysWhenNothingIsInDoubt() {
        assertEquals(0, cli("transactions"));
        assertTrue(output().contains("no prepared transactions"), output());
    }

    @Test
    @DisplayName("the in-doubt list can be read as JSON")
    void listsPreparedTransactionsAsJson() throws Exception {
        Xid branch = prepareABranch("a");

        assertEquals(0, cli("--json", "transactions"));

        assertTrue(output().contains("\"xid\":\"" + branch.canonical() + "\""), output());
        assertTrue(output().contains("\"branchQualifier\":\"61\""), output());
    }

    @Test
    @DisplayName("a branch is committed by name")
    void commitsAPreparedTransaction() throws Exception {
        Xid branch = prepareABranch("a");

        assertEquals(0, cli("commit-prepared", branch.canonical()));

        assertTrue(output().contains("committed " + branch.canonical()), output());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        assertTrue(manager.preparedTransactions().isEmpty());
    }

    @Test
    @DisplayName("a branch is rolled back by name")
    void rollsBackAPreparedTransaction() throws Exception {
        Xid branch = prepareABranch("a");

        assertEquals(0, cli("rollback-prepared", branch.canonical()));

        assertTrue(output().contains("rolled back " + branch.canonical()), output());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("resolving needs a branch, and a real one")
    void refusesAMissingOrMalformedBranch() {
        assertNotEquals(0, cli("commit-prepared"));
        assertTrue(errors().contains("branch identifier"), errors());

        err.reset();
        assertNotEquals(0, cli("rollback-prepared", "not-an-xid"));
        assertTrue(errors().contains("formatId"), errors());
    }

    @Test
    @DisplayName("a branch this broker does not hold is reported as a failure")
    void refusesAnUnknownBranch() {
        assertNotEquals(0, cli("commit-prepared", "1:6161:6262"));
        assertTrue(errors().contains("no prepared transaction"), errors());
    }

    @Test
    @DisplayName("the queue listing shows what a prepared transaction is holding")
    void theQueueListingShowsWhatIsInDoubt() throws Exception {
        manager.defineQueue(com.relaymq.core.queue.QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8));
        long messageId = manager.get(ORDERS).orElseThrow().id();
        long txn = manager.beginTransaction();
        manager.acknowledge(ORDERS, messageId, txn);
        manager.prepare(txn, new Xid(1, "g".getBytes(StandardCharsets.UTF_8),
                "a".getBytes(StandardCharsets.UTF_8)));

        assertEquals(0, cli("queues"));

        // The figure an operator needs when a queue has one message in flight and no consumers:
        // whether anybody is working on it, or whether its outcome was decided somewhere else.
        assertEquals("0", cell(ORDERS, "DEPTH"));
        assertEquals("1", cell(ORDERS, "IN-FLIGHT"));
        assertEquals("0", cell(ORDERS, "HELD"));
        assertEquals("1", cell(ORDERS, "IN-DOUBT"));
    }

    @Test
    @DisplayName("the queue detail shows it too")
    void theQueueDetailShowsWhatIsInDoubt() throws Exception {
        manager.defineQueue(com.relaymq.core.queue.QueueConfig.persistent(ORDERS));
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8));
        long messageId = manager.get(ORDERS).orElseThrow().id();
        long txn = manager.beginTransaction();
        manager.acknowledge(ORDERS, messageId, txn);
        manager.prepare(txn, new Xid(1, "g".getBytes(StandardCharsets.UTF_8),
                "a".getBytes(StandardCharsets.UTF_8)));

        assertEquals(0, cli("queue", ORDERS));

        assertEquals("1", cell("in doubt", "VALUE"));
    }

    /** Has a message of a queue given up on. */
    private void deadLetter(String queue) throws Exception {
        manager.put(queue, "x".getBytes(StandardCharsets.UTF_8));
        manager.negativeAcknowledge(queue, manager.get(queue).orElseThrow().id());
    }

    private void defineWithDeadLetters(String queue) throws Exception {
        manager.defineQueue(new com.relaymq.core.queue.QueueConfig(queue, true, 0, "DEAD",
                java.time.Duration.ofSeconds(30)));
    }

    @Test
    @DisplayName("requeue sends dead letters back and says why any stayed")
    void requeueSendsThemBack() throws Exception {
        defineWithDeadLetters(ORDERS);
        defineWithDeadLetters("GONE");
        deadLetter(ORDERS);
        deadLetter(ORDERS);
        deadLetter("GONE");
        manager.deleteQueue("GONE");
        manager.put("DEAD", new byte[1]);

        assertEquals(0, cli("requeue", "DEAD", "--max", "1"));
        assertTrue(output().contains("requeued 1 message(s) from DEAD"), output());
        assertFalse(output().contains("stayed"), output());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());

        out.reset();
        assertEquals(0, cli("requeue", "DEAD"));
        assertTrue(output().contains("requeued 1 message(s) from DEAD"), output());
        assertTrue(output().contains("  1 stayed: from a queue that is no longer there"), output());
        assertTrue(output().contains("  1 stayed: not dead-lettered by the broker"), output());

        out.reset();
        assertEquals(0, cli("--json", "requeue", "DEAD", "--to", ORDERS));
        assertEquals("{\"action\":\"requeued\",\"queue\":\"DEAD\",\"moved\":2,\"inFlight\":0,"
                + "\"noSource\":0,\"noQueue\":0,\"notAuthorized\":0,\"queueFull\":0,"
                + "\"faulty\":0}", output().strip());
        assertEquals(4, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("requeue refuses what makes no sense before it asks the broker, and after")
    void requeueRefusals() {
        assertEquals(2, cli("requeue"));
        assertEquals(2, cli("requeue", "DEAD", "--max", "0"));
        assertEquals(2, cli("requeue", "DEAD", "--max", "some"));
        assertEquals(2, cli("requeue", "DEAD", "--to", ""), "a script whose variable is not set");
        assertTrue(errors().contains("leave it out to send each message back"), errors());
        assertEquals(1, cli("requeue", "DEAD"));
        assertTrue(errors().contains("UNKNOWN_QUEUE"), errors());
    }
}
