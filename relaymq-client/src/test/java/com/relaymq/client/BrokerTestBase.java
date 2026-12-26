package com.relaymq.client;

import com.relaymq.core.QueueManager;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Runs a real broker for each test.
 *
 * <p>The client is tested against the actual server rather than a stub, because the things most
 * likely to be wrong — framing, correlation, what the broker does when a connection drops — are
 * exactly the things a stub would be written to agree with.
 *
 * <p>The port is chosen and fixed rather than left ephemeral, so that a test can stop the broker and
 * start another one at the same address, which is what a reconnection needs.
 */
abstract class BrokerTestBase {

    @TempDir
    Path dataDirectory;

    protected QueueManager manager;
    protected RelayMqServer server;
    protected int port;

    @BeforeEach
    void startBroker() throws Exception {
        port = findFreePort();
        openBroker();
    }

    @AfterEach
    void stopBroker() throws Exception {
        closeBroker();
    }

    private void openBroker() throws Exception {
        manager = QueueManager.open(dataDirectory, WriteAheadLog.Config.durable(), Clock.systemUTC());
        server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withPort(port));
    }

    private void closeBroker() throws IOException {
        if (server != null) {
            server.close();
            server = null;
        }
        if (manager != null) {
            manager.close();
            manager = null;
        }
    }

    /** Stops the broker and starts another on the same port and data directory. */
    protected void restartBroker() throws Exception {
        closeBroker();
        openBroker();
    }

    /** Stops the broker without starting another. */
    protected void shutDownBroker() throws IOException {
        closeBroker();
    }

    protected ClientConfig clientConfig(String clientId) {
        return ClientConfig.of("127.0.0.1", port, clientId)
                .withRequestTimeout(Duration.ofSeconds(10))
                .withConnectTimeout(Duration.ofSeconds(5));
    }

    /** A client that retries quickly, so reconnection tests do not spend their time waiting. */
    protected ClientConfig quickReconnectConfig(String clientId) {
        return clientConfig(clientId).withReconnectPolicy(new ReconnectPolicy(
                true, ReconnectPolicy.UNLIMITED,
                Duration.ofMillis(20), Duration.ofMillis(200), 1.5));
    }

    protected RelayMqClient connect(String clientId) {
        return RelayMqClient.connect(clientConfig(clientId));
    }

    private static int findFreePort() throws IOException {
        try (ServerSocket probe = new ServerSocket(0)) {
            return probe.getLocalPort();
        }
    }

    /** Waits for something another thread does, such as a reconnection. */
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
