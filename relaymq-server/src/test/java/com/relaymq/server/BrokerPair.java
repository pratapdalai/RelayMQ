package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.replication.ReplicationConfig;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;

/**
 * A leader and its follower, for a test about what a client does when they change places.
 *
 * <p>Roles are assigned and changed by hand and not elected, so that they change when the test says
 * and nothing it asserts waits for an election timeout.
 */
public final class BrokerPair implements AutoCloseable {

    /** One of the two, and what it stores in. */
    public static final class Broker implements AutoCloseable {
        public final String id;
        public final int port;
        public final QueueManager manager;
        private final RelayMqServer server;

        private Broker(String id, int port, Path directory, ReplicationRole role,
                       ReplicationConfig replication) throws Exception {
            this.id = id;
            this.port = port;
            this.manager = QueueManager.open(directory.resolve(id), WriteAheadLog.Config.durable(),
                    Clock.systemUTC(), role);
            this.server = RelayMqServer.start(manager, ServerConfig.ephemeral().withPort(port)
                    .withSecurity(TestBrokers.lettingAnybodyReplicate())
                    .withReplication(replication));
        }

        /** How many messages a queue has here, which a follower answers as well as a leader. */
        public long depth(String queue) {
            return manager.queueStats(queue).orElseThrow().depth();
        }

        /** Stops it, as far as anybody connected to it can tell without warning. */
        @Override
        public void close() throws IOException {
            server.close();
            manager.close();
        }
    }

    /** Leads to begin with. */
    public final Broker first;

    /** Follows to begin with. */
    public final Broker second;

    public BrokerPair(Path directory) throws Exception {
        first = new Broker("broker-a", TestPorts.next(), directory, ReplicationRole.LEADER,
                ReplicationConfig.leader("broker-a"));
        second = new Broker("broker-b", TestPorts.next(), directory, ReplicationRole.FOLLOWER,
                ReplicationConfig.follower("broker-b", "127.0.0.1", first.port)
                        .withFetchWait(Duration.ofMillis(50))
                        .withRetryDelay(Duration.ofMillis(20)));
    }

    /** Waits until the second holds everything the first has written. */
    public void awaitCopied() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (second.manager.nextSequence() < first.manager.nextSequence()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the follower stopped at " + second.manager.nextSequence()
                        + " of " + first.manager.nextSequence());
            }
            Thread.sleep(10);
        }
    }

    /** Has the second lead, with everything the first had, and the first go on running and follow. */
    public void changePlaces() throws Exception {
        awaitCopied();
        first.manager.demote(second.id);
        second.manager.promote(second.id);
    }

    /** Stops the first without warning and has the second lead. */
    public void loseTheFirst() throws Exception {
        awaitCopied();
        first.close();
        second.manager.promote(second.id);
    }

    @Override
    public void close() throws IOException {
        second.close();
        first.close();
    }
}
