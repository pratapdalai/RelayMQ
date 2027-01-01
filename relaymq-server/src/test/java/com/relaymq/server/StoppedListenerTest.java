package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import jakarta.jms.Connection;
import jakarta.jms.Session;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * What a stopped listener leaves in a queue manager that goes on.
 *
 * <p>Whoever opened the queue manager decides when it stops, and may start another listener on it. The
 * clients of the first are gone by then, and nothing may still be held for them.
 */
class StoppedListenerTest {

    private static final String ORDERS = "ORDERS";

    /** More than there are broker threads, so that some sessions have to wait for their turn to end. */
    private static final int CLIENTS = 30;

    @TempDir
    Path directory;

    private QueueManager manager;
    private RelayMqServer server;

    @BeforeEach
    void start() throws Exception {
        manager = QueueManager.open(directory);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withAmqpPort(0));
    }

    @AfterEach
    void stop() throws Exception {
        server.close();
        manager.close();
    }

    private void put(int messages) throws Exception {
        for (int i = 0; i < messages; i++) {
            manager.put(ORDERS, new byte[] {1});
        }
    }

    private void assertNothingIsHeld(int messages) {
        QueueManager.QueueStats stats = manager.queueStats(ORDERS).orElseThrow();
        assertEquals(0, stats.inFlight(), "held for clients that are gone: " + stats);
        assertEquals(messages, stats.depth(), "and there for the next: " + stats);
    }

    @Test
    @DisplayName("what was delivered, and what an open transaction took, is back when the listener has stopped")
    void sessionsGiveBackWhatTheyHeld() throws Exception {
        put(2 * CLIENTS);
        for (int i = 0; i < CLIENTS; i++) {
            // Left open: it is the broker that ends these connections.
            TestClient client = TestClient.openAndConnect("127.0.0.1", server.port(), "client-" + i);
            long txn = assertInstanceOf(Response.TransactionBegun.class,
                    client.send(new Command.BeginTransaction())).txnId();
            Response.Delivered taken = assertInstanceOf(Response.Delivered.class,
                    client.send(Command.Get.immediate(ORDERS)));
            assertInstanceOf(Response.Ok.class,
                    client.send(new Command.Ack(ORDERS, taken.messageId(), txn)));
            assertInstanceOf(Response.Delivered.class, client.send(Command.Get.immediate(ORDERS)));
        }

        server.close();

        assertNothingIsHeld(2 * CLIENTS);
    }

    @Test
    @DisplayName("and the same for clients of the AMQP port")
    void amqpLinksGiveBackWhatTheyHeld() throws Exception {
        put(2 * CLIENTS);
        JmsConnectionFactory factory = new JmsConnectionFactory("amqp://127.0.0.1:" + server.amqpPort()
                + "?jms.prefetchPolicy.all=1");
        for (int i = 0; i < CLIENTS; i++) {
            Connection connection = factory.createConnection();
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            assertNotNull(session.createConsumer(session.createQueue(ORDERS)).receive(10_000));
        }

        server.close();

        assertNothingIsHeld(2 * CLIENTS);
    }
}
