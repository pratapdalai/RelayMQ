package com.relaymq.client;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transactions through the client.
 *
 * <p>The case that matters is consume-and-produce: acknowledging one message and sending another as
 * a single step. Done without a transaction, a crash in between either loses the second message or
 * reprocesses the first.
 */
@Timeout(60)
class ClientTransactionTest extends BrokerTestBase {

    private static final String ORDERS = "ORDERS";
    private static final String SHIPPING = "SHIPPING";

    @Test
    @DisplayName("a committed transaction makes all of its puts visible at once")
    void commitAppliesEverythingTogether() {
        try (RelayMqClient client = connect("committer");
             RelayMqClient observer = connect("observer")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            try (ClientTransaction txn = client.beginTransaction()) {
                txn.put(ORDERS, "a");
                txn.put(ORDERS, "b");
                txn.put(ORDERS, "c");

                assertEquals(Optional.empty(), observer.get(ORDERS),
                        "nobody may see uncommitted work");

                txn.commit();
                assertTrue(txn.isResolved());
            }

            assertEquals(3, observer.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("a rolled back transaction leaves nothing behind")
    void rollbackDiscardsEverything() {
        try (RelayMqClient client = connect("roller-back")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            try (ClientTransaction txn = client.beginTransaction()) {
                txn.put(ORDERS, "doomed");
                txn.rollback();
            }

            assertEquals(Optional.empty(), client.get(ORDERS));
        }
    }

    @Test
    @DisplayName("closing without committing rolls back, so work is never left open")
    void closeWithoutCommitRollsBack() {
        try (RelayMqClient client = connect("forgetful")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            try (ClientTransaction txn = client.beginTransaction()) {
                txn.put(ORDERS, "never-committed");
                // No commit, no rollback: just leaving the block.
            }

            assertEquals(Optional.empty(), client.get(ORDERS),
                    "an unresolved transaction must roll back rather than linger");
        }
    }

    @Test
    @DisplayName("an exception inside the block rolls the transaction back")
    void exceptionInsideTheBlockRollsBack() {
        try (RelayMqClient client = connect("thrower")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            assertThrows(IllegalStateException.class, () -> {
                try (ClientTransaction txn = client.beginTransaction()) {
                    txn.put(ORDERS, "abandoned");
                    throw new IllegalStateException("something went wrong mid-transaction");
                }
            });

            assertEquals(Optional.empty(), client.get(ORDERS));
        }
    }

    @Test
    @DisplayName("consuming one message and producing another is a single atomic step")
    void consumeAndProduceAtomically() {
        try (RelayMqClient client = connect("forwarder")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.defineQueue(QueueDefinition.persistent(SHIPPING));
            client.put(ORDERS, "order-1");

            RelayMqMessage order = client.get(ORDERS).orElseThrow();
            try (ClientTransaction txn = client.beginTransaction()) {
                txn.acknowledge(order);
                txn.put(SHIPPING, "shipment-for-" + order.id());
                txn.commit();
            }

            assertEquals(0, client.queueStatistics(ORDERS).depth());
            assertEquals(1, client.queueStatistics(SHIPPING).depth());
            assertEquals(Optional.empty(), client.get(ORDERS));
        }
    }

    @Test
    @DisplayName("rolling back a transactional acknowledgement returns the message for redelivery")
    void rollingBackAnAcknowledgementRedelivers() {
        try (RelayMqClient client = connect("retrier")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            client.defineQueue(QueueDefinition.persistent(SHIPPING));
            client.put(ORDERS, "order-1");

            RelayMqMessage order = client.get(ORDERS).orElseThrow();
            try (ClientTransaction txn = client.beginTransaction()) {
                txn.acknowledge(order);
                txn.put(SHIPPING, "shipment");
                txn.rollback();
            }

            RelayMqMessage again = client.get(ORDERS).orElseThrow();
            assertEquals(order.id(), again.id(), "the order must come back");
            assertEquals(1, again.redeliveryCount());
            assertEquals(0, client.queueStatistics(SHIPPING).depth(),
                    "and the shipment must not have been sent");
        }
    }

    @Test
    @DisplayName("a resolved transaction cannot be used again")
    void refusesReuseAfterResolution() {
        try (RelayMqClient client = connect("reuser")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            ClientTransaction txn = client.beginTransaction();
            txn.put(ORDERS, "a");
            txn.commit();

            assertThrows(IllegalStateException.class, () -> txn.put(ORDERS, "b"));
            assertThrows(IllegalStateException.class, txn::commit);
            assertThrows(IllegalStateException.class, txn::rollback);
        }
    }

    @Test
    @DisplayName("one client's transaction cannot be used by another")
    void transactionsAreIsolatedBetweenClients() {
        try (RelayMqClient owner = connect("owner");
             RelayMqClient intruder = connect("intruder")) {
            owner.defineQueue(QueueDefinition.persistent(ORDERS));

            try (ClientTransaction txn = owner.beginTransaction()) {
                txn.put(ORDERS, "owned");

                // The intruder knows the id but has no claim on it. There is deliberately no typed
                // method for resolving a transaction you do not hold, so this goes through the
                // escape hatch, which reports an error rather than throwing one.
                Response answer = intruder.sendAsync(new Command.CommitTransaction(txn.id())).join();

                Response.Error refusal = assertInstanceOf(Response.Error.class, answer);
                assertEquals(ErrorCode.UNKNOWN_TRANSACTION, refusal.errorCode());

                txn.commit();
            }

            assertEquals(1, owner.queueStatistics(ORDERS).depth());
        }
    }

    @Test
    @DisplayName("several transactions can be open on one client at once")
    void severalTransactionsAtOnce() {
        try (RelayMqClient client = connect("multi")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));

            ClientTransaction first = client.beginTransaction();
            ClientTransaction second = client.beginTransaction();
            assertFalse(first.id() == second.id(), "transaction ids must be distinct");

            first.put(ORDERS, "from-first");
            second.put(ORDERS, "from-second");

            first.commit();
            second.rollback();

            assertEquals(1, client.queueStatistics(ORDERS).depth());
            assertEquals("from-first", client.get(ORDERS).orElseThrow().bodyAsString());
        }
    }

    @Test
    @DisplayName("a committed transaction survives a broker restart")
    void committedWorkSurvivesARestart() throws Exception {
        try (RelayMqClient client = connect("durable-txn")) {
            client.defineQueue(QueueDefinition.persistent(ORDERS));
            try (ClientTransaction txn = client.beginTransaction()) {
                txn.put(ORDERS, "committed");
                txn.commit();
            }
        }

        restartBroker();

        try (RelayMqClient client = connect("after-restart")) {
            assertEquals("committed", client.get(ORDERS).orElseThrow().bodyAsString());
        }
    }
}
