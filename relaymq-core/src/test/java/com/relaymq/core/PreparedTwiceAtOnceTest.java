package com.relaymq.core;

import com.relaymq.api.txn.Xid;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.FailingDisk;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One branch name, asked for by a second transaction while the first is at the disk with it.
 *
 * <p>Both used to be told that they were prepared. The name then led to whichever finished last, and
 * the other held its messages with nobody able to say how it ended.
 */
@Timeout(60)
class PreparedTwiceAtOnceTest {

    private static final String ORDERS = "ORDERS";
    private static final String IN_MEMORY = "IN.MEMORY";
    private static final Xid BRANCH = new Xid(1, bytes("global-transaction"), bytes("a"));
    private static final Xid ANOTHER = new Xid(1, bytes("global-transaction"), bytes("b"));

    @TempDir
    Path directory;

    private QueueManager open() throws IOException {
        QueueManager manager = QueueManager.open(directory, WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        manager.defineQueue(QueueConfig.persistent(ORDERS));
        manager.defineQueue(QueueConfig.nonPersistent(IN_MEMORY));
        return manager;
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static long putting(QueueManager manager, String queue, String body) throws IOException {
        long txn = manager.beginTransaction();
        manager.put(queue, bytes(body), QueueManager.PutOptions.defaults().inTransaction(txn));
        return txn;
    }

    /** On a thread of its own, because it does not return until the disk has answered. */
    private static CompletableFuture<Void> preparing(QueueManager manager, long txn, Xid branch) {
        return CompletableFuture.runAsync(() -> {
            try {
                manager.prepare(txn, branch);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }, task -> new Thread(task, "prepares-" + txn).start());
    }

    private static void assertRefused(CompletableFuture<Void> prepare, long holder) {
        Throwable cause = assertThrows(ExecutionException.class,
                () -> prepare.get(10, TimeUnit.SECONDS)).getCause();
        assertEquals(holder, assertInstanceOf(BranchTakenException.class, cause).holder());
        assertTrue(cause.getMessage().contains(BRANCH.canonical()), cause.getMessage());
    }

    @Test
    @DisplayName("a branch being prepared is not promised to a second transaction as well")
    void onlyOneOfTheTwoIsPrepared() throws Exception {
        try (QueueManager manager = open()) {
            long first = putting(manager, ORDERS, "first");
            long logged = putting(manager, ORDERS, "second");
            long unlogged = putting(manager, IN_MEMORY, "third");

            FailingDisk disk = FailingDisk.holdingAForce(manager.log());
            CompletableFuture<Void> atTheDisk = preparing(manager, first, BRANCH);
            try {
                disk.awaitReached();
                assertRefused(preparing(manager, logged, BRANCH), first);
                assertRefused(preparing(manager, unlogged, BRANCH), first);

                // Being prepared is not having been: there is nothing to list yet, or to end.
                assertEquals(List.of(), manager.preparedTransactions());
                assertThrows(IllegalArgumentException.class, () -> manager.commitPrepared(BRANCH));
            } finally {
                disk.release();
            }
            atTheDisk.get(10, TimeUnit.SECONDS);
            assertEquals(List.of(BRANCH), manager.preparedTransactions());
            assertRefused(preparing(manager, logged, BRANCH), first);

            // The refusal took nothing from the others, and the name is free once it is resolved.
            manager.prepare(unlogged, ANOTHER);
            manager.rollbackPrepared(BRANCH);
            manager.prepare(logged, BRANCH);
            manager.commitPrepared(BRANCH);
            manager.commitPrepared(ANOTHER);
            assertEquals("second", new String(manager.get(ORDERS).orElseThrow().body(),
                    StandardCharsets.UTF_8));
            assertTrue(manager.get(ORDERS).isEmpty());
            assertTrue(manager.get(IN_MEMORY).isPresent());
        }
    }

    @Test
    @DisplayName("a branch whose prepare the disk refused is not kept for it")
    void aRefusedForceGivesTheNameBack() throws Exception {
        try (QueueManager manager = open()) {
            long first = putting(manager, ORDERS, "first");
            // Of a queue that is not in the log, because the log takes nothing more after this.
            long second = putting(manager, IN_MEMORY, "second");
            FailingDisk.refusingAForce(manager.log());
            assertThrows(IOException.class, () -> manager.prepare(first, BRANCH));

            manager.prepare(second, BRANCH);
            assertEquals(List.of(BRANCH), manager.preparedTransactions());
        }
    }

    @Test
    @DisplayName("nor is one whose prepare could not be written at all")
    void aRefusedWriteGivesTheNameBack() throws Exception {
        try (QueueManager manager = open()) {
            long first = putting(manager, ORDERS, "first");
            long second = putting(manager, IN_MEMORY, "second");
            FailingDisk.refusingAForce(manager.log());
            assertThrows(IOException.class, () -> manager.put(ORDERS, bytes("refused")));
            assertThrows(IOException.class, () -> manager.prepare(first, BRANCH));

            manager.prepare(second, BRANCH);
            assertEquals(List.of(BRANCH), manager.preparedTransactions());
        }
    }
}
