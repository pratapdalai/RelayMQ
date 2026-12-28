package com.relaymq.client;

import com.relaymq.api.txn.Xid;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Fills a broker with a known state, so that the data directory it leaves can be kept and opened by
 * every later build.
 *
 * <p>{@link UpgradeFromReleaseTest} starts the build under test on a copy of each directory under
 * {@code src/test/resources/golden} and expects to find what this class put there. Those
 * directories were written by released brokers, started from their published archives and driven
 * by {@link #main} with the release's own client on the class path:
 *
 * <pre>
 *   mvn -q -pl relaymq-client -am test-compile
 *   RELEASE/bin/relaymq --data DATA --port 7999 --amqp-port off &amp;
 *   java -cp "RELEASE/lib/*:relaymq-client/target/test-classes" \
 *        com.relaymq.client.ReleasedDirectory 127.0.0.1 7999
 *   # it prints READY and waits; kill the broker hard, then this, and keep DATA
 * </pre>
 *
 * <p>The broker is killed, not stopped, and while this client is still connected. A directory that
 * was shut down cleanly is the easy case, and it is not the one an upgrade after an outage gets.
 * It also leaves a message in flight, which a tidy disconnection would have handed back.
 *
 * <p>Every step checks what the broker answered, so a directory this produces is known to hold what
 * the constants here say. Nothing in it may be changed afterwards, and a release's directory is
 * never regenerated with a later build: that would be a build reading its own writing.
 */
public final class ReleasedDirectory {

    private ReleasedDirectory() {
    }

    static final String ORDERS = "ORDERS";
    static final String ORDERS_DLQ = "ORDERS.DLQ";
    static final String PAYMENTS = "PAYMENTS";
    static final String PAYMENTS_DLQ = "PAYMENTS.DLQ";
    static final String SCRATCH = "SCRATCH";
    static final String GONE = "GONE";

    /** How many times a payment may be returned before it is dead-lettered. */
    static final int PAYMENTS_MAX_REDELIVERY = 1;

    /** Long enough that the message is still unexpired whenever the test runs. */
    static final Duration A_CENTURY = Duration.ofDays(36_500);

    /** Holds an acknowledgement of {@code order-1} and a put of {@code order-7-in-doubt}. */
    static final Xid TO_COMMIT = new Xid(0x52454C59,
            "upgrade-to-commit".getBytes(StandardCharsets.UTF_8), new byte[] {1});

    /** Holds a put of {@code order-8-in-doubt}. */
    static final Xid TO_ROLL_BACK = new Xid(0x52454C59,
            "upgrade-to-roll-back".getBytes(StandardCharsets.UTF_8), new byte[] {2});

    /** What is ready on {@code ORDERS} once the broker has been killed and started again. */
    static final List<String> ORDERS_READY = List.of(
            "order-3", "order-4", "order-big", "order-5-committed", "order-6-committed");

    static final List<String> BILLING_BACKLOG = List.of("pub-2", "pub-3", "pub-4");
    static final List<String> AUDIT_BACKLOG = List.of("pub-1", "pub-2", "pub-4");

    static final String BILLING_FILTER = "orders/#";
    static final String BILLING_SELECTOR = "amount > 100";
    static final String AUDIT_FILTER = "orders/+/created";

    /** A body past 64 KiB, so that it is read back out of the log and not out of a cache. */
    static byte[] bigBody() {
        byte[] body = new byte[100 * 1024];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i * 31 + (i >>> 8));
        }
        return body;
    }

    private static PutOptions amount(int amount) {
        return PutOptions.defaults().withProperty("amount", amount);
    }

    private static void check(boolean condition, String what) {
        if (!condition) {
            throw new IllegalStateException("the broker did not do what this directory is"
                    + " supposed to record: " + what);
        }
    }

    private static RelayMqMessage take(RelayMqClient client, String queue, String expectedBody) {
        Optional<RelayMqMessage> message = client.get(queue);
        check(message.isPresent(), queue + " had nothing where " + expectedBody + " was expected");
        check(message.get().bodyAsString().equals(expectedBody), queue + " delivered "
                + message.get().bodyAsString() + " where " + expectedBody + " was expected");
        return message.get();
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length != 2) {
            System.err.println("usage: ReleasedDirectory <host> <port>");
            System.exit(2);
        }
        RelayMqClient client = RelayMqClient.connect(
                ClientConfig.of(args[0], Integer.parseInt(args[1]), "released-directory"));

        client.defineQueue(QueueDefinition.persistent(ORDERS_DLQ));
        client.defineQueue(QueueDefinition.persistent(ORDERS)
                .withMaxRedelivery(3).withDeadLetterQueue(ORDERS_DLQ));
        client.defineQueue(QueueDefinition.persistent(PAYMENTS_DLQ));
        client.defineQueue(QueueDefinition.persistent(PAYMENTS)
                .withMaxRedelivery(PAYMENTS_MAX_REDELIVERY).withDeadLetterQueue(PAYMENTS_DLQ));
        client.defineQueue(QueueDefinition.persistent(SCRATCH));
        client.defineQueue(QueueDefinition.persistent(GONE));

        // Plain puts, one of each kind of thing a put can carry.
        client.put(ORDERS, "order-1");
        client.put(ORDERS, "order-2".getBytes(StandardCharsets.UTF_8),
                PutOptions.defaults().withPriority(PutOptions.MAX_PRIORITY));
        client.put(ORDERS, "order-3".getBytes(StandardCharsets.UTF_8), PutOptions.defaults()
                .withProperty("customer", "acme \u2014 Zürich")
                .withProperty("amount", 250)
                .withProperty("express", true)
                .withProperty("weight", 12.5d)
                .withProperty("total", 9_000_000_000L));
        client.put(ORDERS, "order-4".getBytes(StandardCharsets.UTF_8),
                PutOptions.defaults().withTimeToLive(A_CENTURY));
        client.put(ORDERS, bigBody(), PutOptions.defaults().withProperty("name", "order-big"));

        // Consumed and gone: the urgent one comes first whatever order it was put in.
        client.acknowledge(take(client, ORDERS, "order-2"));

        // Returned once, so it carries a count.
        client.negativeAcknowledge(take(client, ORDERS, "order-1"));

        // A queue emptied and a queue removed. Before any transaction is left open: a broker will
        // not delete a queue while one is, since it cannot know what the transaction holds.
        client.put(SCRATCH, "scratch-1");
        client.put(SCRATCH, "scratch-2");
        client.put(SCRATCH, "scratch-3");
        check(client.purgeQueue(SCRATCH) == 3, "the purge did not remove three messages");
        client.put(GONE, "gone-1");
        client.deleteQueue(GONE);

        // A transaction that committed, and one that did not.
        ClientTransaction committed = client.beginTransaction();
        committed.put(ORDERS, "order-5-committed");
        committed.put(ORDERS, "order-6-committed");
        committed.commit();
        ClientTransaction rolledBack = client.beginTransaction();
        rolledBack.put(ORDERS, "order-rolled-back");
        rolledBack.rollback();

        // Two prepared and left: the state that has to survive everything.
        ClientTransaction toCommit = client.beginTransaction();
        RelayMqMessage returned = take(client, ORDERS, "order-1");
        check(returned.redeliveryCount() == 1, "order-1 came back with a redelivery count of "
                + returned.redeliveryCount());
        toCommit.acknowledge(returned);
        toCommit.put(ORDERS, "order-7-in-doubt");
        toCommit.prepare(TO_COMMIT);
        ClientTransaction toRollBack = client.beginTransaction();
        toRollBack.put(ORDERS, "order-8-in-doubt");
        toRollBack.prepare(TO_ROLL_BACK);

        // A poison message, returned until the queue gives up on it.
        client.put(PAYMENTS, "poison");
        int deliveries = 0;
        Optional<RelayMqMessage> poison;
        while ((poison = client.get(PAYMENTS)).isPresent()) {
            deliveries++;
            check(deliveries <= PAYMENTS_MAX_REDELIVERY + 1, "poison is still being redelivered");
            client.negativeAcknowledge(poison.get());
        }
        check(deliveries == PAYMENTS_MAX_REDELIVERY + 1, "poison was delivered " + deliveries
                + " time(s) before it was dead-lettered");
        check(client.queueStatistics(PAYMENTS_DLQ).depth() == 1, "poison is not on the DLQ");

        // Subscriptions: one with a selector, one without, and one that came and went.
        client.subscribe("billing", BILLING_FILTER, BILLING_SELECTOR, true);
        client.subscribe("audit", AUDIT_FILTER, true);
        client.subscribe("temp", "orders/#", true);
        client.unsubscribe("temp");
        List<Integer> fanOut = new ArrayList<>();
        fanOut.add(client.publish("orders/eu/created", "pub-1".getBytes(StandardCharsets.UTF_8),
                amount(50)));
        fanOut.add(client.publish("orders/us/created", "pub-2".getBytes(StandardCharsets.UTF_8),
                amount(150)));
        fanOut.add(client.publish("orders/eu/cancelled", "pub-3".getBytes(StandardCharsets.UTF_8),
                amount(500)));
        ClientTransaction publishing = client.beginTransaction();
        publishing.publish("orders/eu/created", "pub-4".getBytes(StandardCharsets.UTF_8),
                amount(1000));
        publishing.commit();
        check(fanOut.equals(List.of(1, 2, 1)), "the publications reached " + fanOut
                + " subscription(s)");

        // And one in flight when the broker dies: taken, never answered, connection still open.
        take(client, ORDERS, "order-3");

        System.out.println("READY: kill the broker now, then this process");
        System.out.flush();
        Thread.sleep(Long.MAX_VALUE);
    }
}
