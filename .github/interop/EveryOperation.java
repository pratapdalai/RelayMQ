import com.relaymq.api.txn.Xid;
import com.relaymq.client.ClientConfig;
import com.relaymq.client.ClientTransaction;
import com.relaymq.client.PutOptions;
import com.relaymq.client.QueueDefinition;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.RelayMqMessage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Every operation the public client has, once, against whatever broker is listening, with whatever
 * release's client is on the class path. Compiled against the older of the two releases, so it uses
 * nothing newer. Run by .github/scripts/interop-test.sh.
 *
 * <p>usage: EveryOperation PORT [the protocol version the connection must agree]
 */
public class EveryOperation {

    private static int checks;

    public static void main(String[] args) {
        int port = Integer.parseInt(args[0]);
        String run = "R" + Long.toString(System.nanoTime(), 36).toUpperCase();
        String orders = run + ".ORDERS";
        String plain = run + ".PLAIN";
        try (RelayMqClient client = RelayMqClient.connect(ClientConfig.of("127.0.0.1", port, "every"))) {
            check("session", client.sessionId().isPresent());
            client.ping();

            client.defineQueue(QueueDefinition.persistent(orders));
            check("define twice", !client.defineQueueIfAbsent(QueueDefinition.persistent(orders)));
            client.defineQueue(QueueDefinition.persistent(plain));

            long first = client.put(orders, "one");
            long second = client.putAsync(orders, bytes("two"), PutOptions.defaults()).join();
            check("ids rise", second > first);

            RelayMqMessage one = client.get(orders).orElseThrow();
            check("body", new String(one.body(), StandardCharsets.UTF_8).equals("one"));
            client.negativeAcknowledge(one);
            RelayMqMessage again = client.receive(orders, Duration.ofSeconds(5)).orElseThrow();
            check("redelivered", again.id() == one.id() && again.redeliveryCount() == 1);
            client.release(again);
            again = client.receive(orders, Duration.ofSeconds(5)).orElseThrow();
            check("release is not a failure", again.redeliveryCount() == 1);
            client.acknowledge(again);
            client.acknowledge(client.get(orders).orElseThrow());
            check("empty", client.get(orders).isEmpty());
            check("a wait runs out", client.receive(orders, Duration.ofMillis(200)).isEmpty());

            try (ClientTransaction transaction = client.beginTransaction()) {
                transaction.put(orders, "kept");
                transaction.commit();
            }
            try (ClientTransaction transaction = client.beginTransaction()) {
                transaction.put(orders, "dropped");
                transaction.rollback();
            }
            check("one committed", client.queueStatistics(orders).depth() == 1);

            Xid commit = new Xid(7, bytes(run + "-c"), bytes("b"));
            Xid abort = new Xid(7, bytes(run + "-r"), bytes("b"));
            ClientTransaction toCommit = client.beginTransaction();
            toCommit.put(orders, "prepared and committed");
            toCommit.prepare(commit);
            ClientTransaction toAbort = client.beginTransaction();
            toAbort.put(orders, "prepared and rolled back");
            toAbort.prepare(abort);
            check("both in doubt",
                    client.preparedTransactions().containsAll(List.of(commit, abort)));
            client.commitPrepared(commit);
            client.rollbackPrepared(abort);
            check("two on the queue", client.queueStatistics(orders).depth() == 2);

            String topic = run.toLowerCase() + "/eu";
            String name = run + "-billing";
            client.subscribe(name, run.toLowerCase() + "/#", true);
            check("fan-out", client.publish(topic, "published") == 1);
            check("subscription listed", client.subscriptionStatistics().stream()
                    .anyMatch(s -> s.toString().contains(name) && s.toString().contains("1")));
            client.unsubscribe(name);

            check("queues listed", client.queueStatistics().size() >= 2);
            check("purged", client.purgeQueue(orders) == 2);
            check("deleted", client.deleteQueue(plain) == 0);
            client.deleteQueue(orders);
            client.pruneLog();
            check("status", client.replicationStatus() != null);
            System.out.println("    " + checks + " checks passed; the broker said: "
                    + client.brokerStatistics());
            if (args.length > 1) {
                String agreed = agreedVersion(client).orElse("nothing: this client cannot say");
                if (!agreed.contains(args[1])) {
                    throw new AssertionError("FAILED: agreed " + agreed + " and not " + args[1]);
                }
                System.out.println("    the connection agreed protocol version " + args[1]);
            }
        }
    }

    /** Asked by reflection because the released clients have no such method. */
    private static Optional<String> agreedVersion(RelayMqClient client) {
        try {
            return Optional.of(String.valueOf(
                    RelayMqClient.class.getMethod("protocolVersion").invoke(client)));
        } catch (ReflectiveOperationException e) {
            return Optional.empty();
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void check(String what, boolean holds) {
        if (!holds) {
            throw new AssertionError("FAILED: " + what);
        }
        checks++;
    }
}
