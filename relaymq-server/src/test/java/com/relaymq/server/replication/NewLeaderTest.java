package com.relaymq.server.replication;

import com.relaymq.core.Membership;
import com.relaymq.core.QueueManager;
import com.relaymq.core.ReplicationRole;
import com.relaymq.core.wal.LogRecord;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.RecordCodec;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.TestPorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a broker promises in the first moment that it leads.
 *
 * <p>The broker is one that was started to join a cluster and so was configured with nobody to wait
 * for, and it has learned from its log since that it is one of three. The moment is held still by asking
 * from inside it: the first record of a leadership is written when this broker leads already and
 * nothing that the consensus loop does afterwards has been done.
 */
class NewLeaderTest {

    @TempDir
    Path tempDir;

    private final Deque<AutoCloseable> open = new ArrayDeque<>();
    private final ScheduledExecutorService timeouts = Executors.newSingleThreadScheduledExecutor();
    private final CompletableFuture<FirstWrite> firstWrite = new CompletableFuture<>();
    private QueueManager manager;
    private ReplicationService replication;

    /** What a client would have heard of a write in that moment. */
    private record FirstWrite(String refusal, WriteConcern.Promise promise,
                              CompletableFuture<WriteConcern.Outcome> answer, boolean answeredAtOnce) {
    }

    @AfterEach
    void close() throws Exception {
        while (!open.isEmpty()) {
            open.pop().close();
        }
        timeouts.shutdownNow();
    }

    private ReplicationConfig.Peer voter(String id, boolean votesForUs) throws IOException {
        int port = TestPorts.next();
        open.push(new ScriptedBroker(port, command -> switch (command) {
            case Command.Connect c -> new Response.Connected(Protocol.VERSION, "scripted");
            case Command.RequestVote v -> new Response.Vote(0, votesForUs, id, "", LogSegment.FORMAT_VERSION);
            default -> new Response.Error(ErrorCode.NOT_LEADER, "no leader");
        }));
        return new ReplicationConfig.Peer(id, "127.0.0.1", port);
    }

    private void joinAClusterOfThree(boolean electable, Duration electionTimeout) throws Exception {
        List<ReplicationConfig.Peer> others =
                List.of(voter("first", electable), voter("second", electable));
        manager = QueueManager.open(tempDir, WriteAheadLog.Config.durable(), Clock.systemUTC(),
                ReplicationRole.FOLLOWER);
        open.push(manager);
        replication = new ReplicationService(ReplicationConfig.joining("third", others)
                .withElectionTimeout(electionTimeout)
                .withRetryDelay(Duration.ofMillis(20)), manager);
        open.push(replication);
        replication.start();
        assertFalse(replication.writeConcernApplies(), "it has been told of no cluster yet");

        WriteConcern writeConcern = new WriteConcern(manager, replication, timeouts);
        manager.onLogAppend(end -> {
            if (manager.role() == ReplicationRole.LEADER && !firstWrite.isDone()) {
                String refusal = writeConcern.refusal();
                WriteConcern.Promise promise = writeConcern.beforeWriting();
                CompletableFuture<WriteConcern.Outcome> answer = promise.kept();
                firstWrite.complete(new FirstWrite(refusal, promise, answer, answer.isDone()));
            }
        });
        Membership three = Membership.of(List.of(others.get(0).asMember(), others.get(1).asMember(),
                new Membership.Member("third", "127.0.0.1", TestPorts.next())));
        manager.applyReplicated(1, manager.nextSequence(),
                List.of(RecordCodec.encode(new LogRecord.MembershipChange(three))));
    }

    private void assertTheFirstWriteWaited() throws Exception {
        FirstWrite write = firstWrite.get(20, TimeUnit.SECONDS);
        assertNotNull(write.refusal(), "none of the others has been heard from");
        assertFalse(write.answeredAtOnce(), "one disk of three has it");
        assertFalse(write.answer().isDone(), "and it is not given up for a leadership that goes on: "
                + write.answer().getNow(null));
        assertEquals(1, replication.registry().waitingWrites(), "it waits, once");

        replication.recordFetch("first", manager.nextSequence());
        assertEquals(WriteConcern.Outcome.REPLICATED, write.answer().get(5, TimeUnit.SECONDS));
        assertEquals(0, replication.registry().waitingWrites());
        assertTrue(write.promise().isKept());
    }

    @Test
    @DisplayName("a broker promoted by hand asks for a majority of its cluster from the start")
    void promoted() throws Exception {
        joinAClusterOfThree(false, Duration.ofSeconds(30));
        assertTrue(replication.promote(true).succeeded());
        assertTheFirstWriteWaited();
    }

    @Test
    @DisplayName("and so does one that is elected")
    void elected() throws Exception {
        joinAClusterOfThree(true, Duration.ofSeconds(3));
        firstWrite.get(20, TimeUnit.SECONDS);
        assertTheFirstWriteWaited();
    }
}
