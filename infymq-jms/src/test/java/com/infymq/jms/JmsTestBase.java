package com.infymq.jms;

import com.infymq.client.InfyMqClient;
import com.infymq.client.QueueDefinition;
import com.infymq.client.QueueStatistics;
import com.infymq.core.QueueManager;
import com.infymq.core.wal.WriteAheadLog;
import com.infymq.server.InfyMqServer;
import com.infymq.server.ServerConfig;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Runs a real broker for each JMS test.
 *
 * <p>The provider is tested through the JMS interfaces against the real server, because what a JMS
 * provider gets wrong is where its own semantics meet the broker's: when an acknowledgement is
 * actually sent, what a rollback gives back, what a stopped connection does. None of that can be
 * seen against a stub.
 */
abstract class JmsTestBase {

    @TempDir
    Path dataDirectory;

    protected QueueManager manager;
    protected InfyMqServer server;
    protected int port;
    protected InfyMqConnectionFactory factory;

    /** The raw client used to define queues and read depths, which JMS itself cannot do. */
    protected InfyMqClient admin;

    private final List<Connection> openConnections = new ArrayList<>();

    @BeforeEach
    void startBroker() throws Exception {
        port = findFreePort();
        manager = QueueManager.open(dataDirectory, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = InfyMqServer.start(manager, ServerConfig.ephemeral().withPort(port));
        factory = new InfyMqConnectionFactory("127.0.0.1", port)
                .withRequestTimeout(Duration.ofSeconds(10));
        admin = InfyMqClient.connect(
                com.infymq.client.ClientConfig.of("127.0.0.1", port, "jms-test-admin")
                        .withRequestTimeout(Duration.ofSeconds(10)));
    }

    @AfterEach
    void stopBroker() throws Exception {
        for (Connection connection : List.copyOf(openConnections)) {
            try {
                connection.close();
            } catch (JMSException e) {
                // A test may already have closed it, or broken it on purpose.
            }
        }
        openConnections.clear();
        if (admin != null) {
            admin.close();
            admin = null;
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

    /** A connection that the teardown will close even if the test fails partway. */
    protected Connection openConnection() throws JMSException {
        Connection connection = factory.createConnection();
        openConnections.add(connection);
        return connection;
    }

    /** A started connection, which is what a test that receives anything needs. */
    protected Connection startedConnection() throws JMSException {
        Connection connection = openConnection();
        connection.start();
        return connection;
    }

    protected void definePersistent(String queue) {
        admin.defineQueue(QueueDefinition.persistent(queue));
    }

    protected void defineNonPersistent(String queue) {
        admin.defineQueue(QueueDefinition.nonPersistent(queue));
    }

    /** A durable queue whose leases lapse quickly, for the tests about redelivery. */
    protected void defineWithShortLease(String queue, Duration lease) {
        admin.defineQueue(QueueDefinition.persistent(queue).withVisibilityTimeout(lease));
    }

    protected QueueStatistics stats(String queue) {
        return admin.queueStatistics(queue);
    }

    private static int findFreePort() throws IOException {
        try (ServerSocket probe = new ServerSocket(0)) {
            return probe.getLocalPort();
        }
    }

    protected static void awaitTrue(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + 15_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted waiting for " + what);
            }
        }
        fail("timed out waiting for " + what);
    }
}
