package com.relaymq.server.replication;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the wait for the replicas makes of a leadership that ended, and of a broker on its own. */
class WriteConcernTest {

    private static final String ORDERS = "ORDERS";

    @TempDir
    Path tempDir;

    private final ScheduledExecutorService timeouts = Executors.newSingleThreadScheduledExecutor();
    private QueueManager manager;

    @BeforeEach
    void open() throws Exception {
        manager = QueueManager.open(tempDir);
        manager.defineQueue(QueueConfig.persistent(ORDERS));
    }

    @AfterEach
    void close() throws Exception {
        timeouts.shutdownNow();
        manager.close();
    }

    @Test
    @DisplayName("a write is not vouched for by a later leadership, whatever the replicas have by then")
    void aLaterLeadershipDoesNotVouch() throws Exception {
        try (ReplicationService replication = new ReplicationService(ReplicationConfig.leader("leader")
                .withMinimumReplicas(1).withLeaseTimeout(Duration.ofHours(1)), manager)) {
            replication.start();
            WriteConcern writeConcern = new WriteConcern(manager, replication, timeouts);
            WriteConcern.Promise promise = writeConcern.beforeWriting();
            manager.put(ORDERS, new byte[] {1});

            // All of it before the wait is registered, so that nobody is there to be told.
            manager.demote("other");
            replication.registry().leadershipLost();
            manager.assumeLeadership(manager.epoch() + 1, "leader");
            replication.recordFetch("replica", manager.nextSequence());

            assertFalse(promise.isKept());
            assertEquals(WriteConcern.Outcome.LEADERSHIP_ENDED, promise.kept().getNow(null));
            assertEquals(0, replication.registry().waitingWrites());
            assertEquals(WriteConcern.Outcome.REPLICATED,
                    writeConcern.beforeWriting().kept().getNow(null), "a write of this one is another");
        }
    }

    @Test
    @DisplayName("a broker with no replicas is asked for nothing")
    void aLoneBrokerWaitsForNothing() throws Exception {
        try (ReplicationService replication =
                     new ReplicationService(ReplicationConfig.standalone(), manager)) {
            replication.start();
            WriteConcern writeConcern = new WriteConcern(manager, replication, timeouts);
            assertNull(writeConcern.refusal());
            WriteConcern.Promise promise = writeConcern.beforeWriting();
            assertTrue(promise.asksForNothing());
            manager.put(ORDERS, new byte[] {1});
            assertTrue(promise.isKept());
            CompletableFuture<WriteConcern.Outcome> kept = promise.kept();
            assertEquals(WriteConcern.Outcome.REPLICATED, kept.getNow(null));
            assertEquals(0, replication.registry().waitingWrites());
        }
    }
}
