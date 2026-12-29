package com.relaymq.server;

import com.relaymq.api.PropertyValue;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.replication.ReplicationConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Messages near the size of a frame, and runs of messages past it, between brokers.
 *
 * <p>A frame is 16 MiB. Whatever a broker accepts has to fit in one twice more: on its way to a
 * consumer, and on its way to a replica, which takes a batch at a time.
 */
class LargeMessageTest {

    /** Named so that a refusal cannot be taken for one about transactions, which is told apart by text. */
    private static final String ORDERS = "transaction.orders";

    @TempDir
    Path tempDir;

    private QueueManager leaderManager;
    private RelayMqServer leader;
    private QueueManager followerManager;
    private RelayMqServer follower;

    @BeforeEach
    void startLeader() throws Exception {
        leaderManager = QueueManager.open(tempDir.resolve("leader"));
        leaderManager.defineQueue(new QueueConfig(ORDERS, true, 5, null, Duration.ofSeconds(30)));
        leader = RelayMqServer.start(leaderManager, replicating()
                .withReplication(ReplicationConfig.leader("leader")));
    }

    private void startFollower() throws Exception {
        followerManager = QueueManager.open(tempDir.resolve("follower"),
                WriteAheadLog.Config.durable(), Clock.systemUTC(), ReplicationRole.FOLLOWER);
        follower = RelayMqServer.start(followerManager, replicating().withReplication(
                ReplicationConfig.follower("follower", "127.0.0.1", leader.port())
                        .withFetchWait(Duration.ofMillis(50))));
    }

    private void awaitCaughtUp() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (followerManager.nextSequence() < leaderManager.nextSequence()) {
            if (System.nanoTime() > deadline) {
                fail("the follower is at " + followerManager.nextSequence() + " of "
                        + leaderManager.nextSequence());
            }
            Thread.sleep(10);
        }
    }

    private static ServerConfig replicating() {
        return ServerConfig.ephemeral().withSecurity(TestBrokers.lettingAnybodyReplicate());
    }

    @AfterEach
    void stop() throws IOException {
        for (RelayMqServer server : new RelayMqServer[] {follower, leader}) {
            if (server != null) {
                server.close();
            }
        }
        for (QueueManager manager : new QueueManager[] {followerManager, leaderManager}) {
            if (manager != null) {
                manager.close();
            }
        }
    }

    @Test
    @DisplayName("a follower behind by a run of large messages catches up")
    void catchesUpOverLargeMessages() throws Exception {
        for (int i = 0; i < 20; i++) {
            leaderManager.put(ORDERS, new byte[1024 * 1024]);
        }
        // A batch that could not be sent is a failure here even though the follower, told so, would
        // ask for less and catch up all the same.
        try (LogLines log = new LogLines("com.relaymq.server")) {
            startFollower();
            awaitCaughtUp();
            assertEquals(java.util.List.of(), log.with("could not send"));
            assertEquals(java.util.List.of(), log.with("refused a fetch"));
        }
        assertEquals(20, followerManager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("the core's limits on a message are the protocol's on a frame and on a body")
    void theTwoLimitsAreTheSameLimit() {
        assertEquals(Protocol.MAX_BODY_BYTES, QueueManager.MAX_BODY_BYTES);
        assertEquals(Protocol.MAX_FRAME_BYTES - 4 * 1024, QueueManager.MAX_MESSAGE_BYTES);
    }

    @Test
    @DisplayName("the largest message accepted is delivered and replicated, and a larger one refused")
    void whatIsAcceptedCanBeSent() throws Exception {
        startFollower();
        int properties = 100_000;
        Map<String, PropertyValue> text =
                Map.of("p", PropertyValue.of("x".repeat(properties - 14)));
        int fits = QueueManager.MAX_MESSAGE_BYTES - 4 - ORDERS.length() - properties;

        try (TestClient client = TestClient.openAndConnect("127.0.0.1", leader.port(), "large")) {
            // Small enough to arrive in a frame, and one byte too large to be sent on in one.
            Response.Error refusal = assertInstanceOf(Response.Error.class, client.send(
                    new Command.Put(ORDERS, (byte) 4, 0L, Command.NO_TRANSACTION, text,
                            new byte[fits + 1])));
            assertEquals(ErrorCode.INVALID_ARGUMENT, refusal.errorCode());
            assertTrue(refusal.message().contains("the limit is " + QueueManager.MAX_MESSAGE_BYTES),
                    refusal.message());

            assertInstanceOf(Response.PutAccepted.class, client.send(new Command.Put(ORDERS,
                    (byte) 4, 0L, Command.NO_TRANSACTION, text, new byte[fits])));
            Response.Delivered delivered = assertInstanceOf(Response.Delivered.class,
                    client.send(new Command.Get(ORDERS, Command.Get.NO_WAIT)));
            assertEquals(fits, delivered.body().length);
            assertEquals(text, delivered.properties());
        }
        awaitCaughtUp();
        assertEquals(1, followerManager.queueStats(ORDERS).orElseThrow().depth());
    }
}
