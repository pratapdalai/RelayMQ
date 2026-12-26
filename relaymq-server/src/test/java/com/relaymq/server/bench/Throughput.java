package com.relaymq.server.bench;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures the core's write path. Not a test: a measuring instrument, run by hand.
 *
 * <p>It exists because "make it faster" is not a claim anybody can check. Each run prints
 * throughput and the latency distribution at a given producer count, so a change can be shown to
 * have moved the number it was supposed to move and not moved the others.
 *
 * <pre>
 *   java -cp ... com.relaymq.server.bench.Throughput [messages] [bodyBytes]
 * </pre>
 */
public final class Throughput {

    private static final int WARMUP = 2_000;

    public static void main(String[] args) throws Exception {
        int messages = args.length > 0 ? Integer.parseInt(args[0]) : 20_000;
        int bodyBytes = args.length > 1 ? Integer.parseInt(args[1]) : 256;

        System.out.printf("%nRelayMQ core write path: %,d messages of %d bytes%n", messages, bodyBytes);
        System.out.println("=".repeat(78));
        System.out.printf("%-26s %12s %8s %9s %9s %9s%n",
                "CASE", "PUTS/SEC", "PER FSYNC", "MEAN ms", "p99 ms", "MAX ms");
        System.out.println("-".repeat(78));

        for (int producers : new int[] {1, 2, 4, 8, 16, 32}) {
            run("durable, " + producers + " producer" + (producers == 1 ? "" : "s"),
                    SyncPolicy.ALWAYS, producers, messages, bodyBytes);
        }
        // The ceiling: what the same code does when the disk is taken out of the picture. The gap
        // between this and the durable rows is what an fsync costs; the gap between this and
        // perfection is the lock.
        run("unsynced, 8 producers", SyncPolicy.NEVER, 8, messages, bodyBytes);
        System.out.println("-".repeat(78));

        poolComparison(messages, bodyBytes);
        consumeComparison(messages, bodyBytes);
    }

    /**
     * What an acknowledgement and a commit cost when the pool is the scarce thing.
     *
     * <p>The same comparison {@link #poolComparison} makes for the put, for the two other writes
     * that cost a force. A consumer pays one per message acknowledged and a transactional producer
     * pays one per batch, so before these were converted a broker could have only as many of either
     * at the disk as it had threads.
     */
    private static void consumeComparison(int messages, int bodyBytes) throws Exception {
        System.out.printf("%nAcknowledgements in flight against a pool of %d threads%n", POOL);
        System.out.println("=".repeat(78));
        System.out.printf("%-26s %12s %8s %9s %9s %9s%n",
                "CASE", "ACKS/SEC", "PER FSYNC", "MEAN ms", "p99 ms", "MAX ms");
        System.out.println("-".repeat(78));
        runAckBlocking(POOL, messages, bodyBytes);
        for (int inFlight : new int[] {POOL, 64, 1_024}) {
            runAckAsync(inFlight, messages, bodyBytes);
        }
        System.out.println("-".repeat(78));

        int batches = Math.max(1, messages / 10);
        System.out.printf("%nCommits in flight against a pool of %d threads (%,d transactions of 10)%n",
                POOL, batches);
        System.out.println("=".repeat(78));
        System.out.printf("%-26s %12s %8s %9s %9s %9s%n",
                "CASE", "COMMITS/SEC", "PER FSYNC", "MEAN ms", "p99 ms", "MAX ms");
        System.out.println("-".repeat(78));
        runCommitBlocking(POOL, batches, bodyBytes);
        for (int inFlight : new int[] {POOL, 64, 1_024}) {
            runCommitAsync(inFlight, batches, bodyBytes);
        }
        System.out.println("-".repeat(78));

        System.out.printf("%nRollbacks in flight against a pool of %d threads (%,d transactions of "
                + "%d acknowledgements)%n", POOL, batches, TXN_SIZE);
        System.out.println("=".repeat(78));
        System.out.printf("%-26s %12s %8s %9s %9s %9s%n",
                "CASE", "ROLLBACKS/SEC", "PER FSYNC", "MEAN ms", "p99 ms", "MAX ms");
        System.out.println("-".repeat(78));
        runRollbackBlocking(POOL, batches, bodyBytes);
        for (int inFlight : new int[] {POOL, 64, 1_024}) {
            runRollbackAsync(inFlight, batches, bodyBytes);
        }
        System.out.println("-".repeat(78));
    }

    /**
     * Rolls back on {@code threads} threads, each waiting for its own force.
     *
     * <p>Read the {@code PER FSYNC} column here against {@code TXN_SIZE}, not against one. A
     * rollback hands back every message its transaction had acknowledged and writes a record for
     * each, and those records used to be forced one at a time -- so a transaction of ten cost eleven
     * serial {@code fsync}s, and both of these rows would have sat near 0.09 records per force. They
     * are now appended together and forced once, which is the batching half of {@code rollbackAsync}
     * and is what both rows show before either of them shows anything about threads.
     */
    private static void runRollbackBlocking(int threads, int batches, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-rollback");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            long[] transactions = fillRollbacks(manager, batches, bodyBytes);

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[batches];
            AtomicLong cursor = new AtomicLong();
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Thread worker = new Thread(() -> {
                    ready.countDown();
                    try {
                        go.await();
                        for (long i = cursor.getAndIncrement(); i < batches;
                                i = cursor.getAndIncrement()) {
                            long started = System.nanoTime();
                            manager.rollback(transactions[(int) i]);
                            latencies[(int) i] = System.nanoTime() - started;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } finally {
                        done.countDown();
                    }
                }, "rollbacker-" + t);
                worker.start();
                workers.add(worker);
            }
            ready.await();
            long startedAt = System.nanoTime();
            go.countDown();
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            for (Thread worker : workers) {
                worker.join();
            }
            report("blocking, " + threads + " threads", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            deleteTree(dir);
        }
    }

    /** Rolls back through the continuation, keeping {@code inFlight} outstanding. */
    private static void runRollbackAsync(int inFlight, int batches, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-rollback-async");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        java.util.concurrent.ExecutorService applies =
                java.util.concurrent.Executors.newFixedThreadPool(POOL);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            long[] transactions = fillRollbacks(manager, batches, bodyBytes);

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[batches];
            java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(inFlight);
            CountDownLatch done = new CountDownLatch(batches);

            long startedAt = System.nanoTime();
            for (int i = 0; i < batches; i++) {
                permits.acquire();
                final int index = i;
                long issued = System.nanoTime();
                manager.rollbackAsync(transactions[index], applies).whenComplete((ignored, failure) -> {
                    latencies[index] = System.nanoTime() - issued;
                    permits.release();
                    done.countDown();
                    if (failure != null) {
                        throw new RuntimeException(failure);
                    }
                });
            }
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            report("continuation, " + inFlight + " in flight", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            applies.shutdownNow();
            deleteTree(dir);
        }
    }

    /**
     * Opens {@code count} transactions, each holding {@link #TXN_SIZE} acknowledgements, so the
     * timed section is only the rollbacks.
     *
     * <p>Acknowledgements rather than puts, because a rollback's cost is in what it hands <em>back</em>:
     * a transaction whose puts are merely discarded writes one record and returns, and a row built
     * that way would measure nothing this milestone changed.
     */
    private static long[] fillRollbacks(QueueManager manager, int count, int bodyBytes)
            throws IOException {
        manager.defineQueue(QueueConfig.persistent("BENCH"));
        byte[] body = new byte[bodyBytes];
        for (int i = 0; i < count * TXN_SIZE; i++) {
            manager.put("BENCH", body);
        }
        long[] transactions = new long[count];
        for (int i = 0; i < count; i++) {
            long txn = manager.beginTransaction();
            for (int m = 0; m < TXN_SIZE; m++) {
                manager.acknowledge("BENCH", manager.get("BENCH").orElseThrow().id(), txn);
            }
            transactions[i] = txn;
        }
        return transactions;
    }

    /** Acknowledges on {@code threads} threads, each waiting for its own force. */
    private static void runAckBlocking(int threads, int messages, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-ack");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            long[] ids = fill(manager, messages, bodyBytes);

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[messages];
            AtomicLong cursor = new AtomicLong();
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Thread worker = new Thread(() -> {
                    ready.countDown();
                    try {
                        go.await();
                        for (long i = cursor.getAndIncrement(); i < messages;
                                i = cursor.getAndIncrement()) {
                            long started = System.nanoTime();
                            manager.acknowledge("BENCH", ids[(int) i]);
                            latencies[(int) i] = System.nanoTime() - started;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } finally {
                        done.countDown();
                    }
                }, "acker-" + t);
                worker.start();
                workers.add(worker);
            }
            ready.await();
            long startedAt = System.nanoTime();
            go.countDown();
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            for (Thread worker : workers) {
                worker.join();
            }
            report("blocking, " + threads + " threads", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            deleteTree(dir);
        }
    }

    /** Acknowledges through the continuation, keeping {@code inFlight} outstanding. */
    private static void runAckAsync(int inFlight, int messages, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-ack-async");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        java.util.concurrent.ExecutorService applies =
                java.util.concurrent.Executors.newFixedThreadPool(POOL);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            long[] ids = fill(manager, messages, bodyBytes);

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[messages];
            java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(inFlight);
            CountDownLatch done = new CountDownLatch(messages);

            long startedAt = System.nanoTime();
            for (int i = 0; i < messages; i++) {
                permits.acquire();
                final int index = i;
                long issued = System.nanoTime();
                manager.acknowledgeAsync("BENCH", ids[index], 0L, applies).durable()
                        .whenComplete((ignored, failure) -> {
                            latencies[index] = System.nanoTime() - issued;
                            permits.release();
                            done.countDown();
                            if (failure != null) {
                                throw new RuntimeException(failure);
                            }
                        });
            }
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            report("continuation, " + inFlight + " in flight", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            applies.shutdownNow();
            deleteTree(dir);
        }
    }

    /** Commits on {@code threads} threads, each waiting for its own force. */
    private static void runCommitBlocking(int threads, int batches, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-commit");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            long[] transactions = fillTransactions(manager, batches, bodyBytes);

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[batches];
            AtomicLong cursor = new AtomicLong();
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                Thread worker = new Thread(() -> {
                    ready.countDown();
                    try {
                        go.await();
                        for (long i = cursor.getAndIncrement(); i < batches;
                                i = cursor.getAndIncrement()) {
                            long started = System.nanoTime();
                            manager.commit(transactions[(int) i]);
                            latencies[(int) i] = System.nanoTime() - started;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } finally {
                        done.countDown();
                    }
                }, "committer-" + t);
                worker.start();
                workers.add(worker);
            }
            ready.await();
            long startedAt = System.nanoTime();
            go.countDown();
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            for (Thread worker : workers) {
                worker.join();
            }
            report("blocking, " + threads + " threads", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            deleteTree(dir);
        }
    }

    /** Commits through the continuation, keeping {@code inFlight} outstanding. */
    private static void runCommitAsync(int inFlight, int batches, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-commit-async");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        java.util.concurrent.ExecutorService applies =
                java.util.concurrent.Executors.newFixedThreadPool(POOL);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            long[] transactions = fillTransactions(manager, batches, bodyBytes);

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[batches];
            java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(inFlight);
            CountDownLatch done = new CountDownLatch(batches);

            long startedAt = System.nanoTime();
            for (int i = 0; i < batches; i++) {
                permits.acquire();
                final int index = i;
                long issued = System.nanoTime();
                manager.commitAsync(transactions[index], applies).whenComplete((ignored, failure) -> {
                    latencies[index] = System.nanoTime() - issued;
                    permits.release();
                    done.countDown();
                    if (failure != null) {
                        throw new RuntimeException(failure);
                    }
                });
            }
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            report("continuation, " + inFlight + " in flight", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            applies.shutdownNow();
            deleteTree(dir);
        }
    }

    /** Messages per transaction in the commit rows. */
    private static final int TXN_SIZE = 10;

    /**
     * Opens {@code count} transactions and fills each, so the timed section is only the commits.
     *
     * <p>Built up front deliberately. A loop that put ten messages and then committed would be
     * measuring the puts: they are made on the issuing thread, and at ten per commit they dominate,
     * leaving the commit rows reporting the speed of the loop rather than the cost of a commit.
     */
    private static long[] fillTransactions(QueueManager manager, int count, int bodyBytes)
            throws IOException {
        manager.defineQueue(QueueConfig.persistent("BENCH"));
        byte[] body = new byte[bodyBytes];
        long[] transactions = new long[count];
        for (int i = 0; i < count; i++) {
            long txn = manager.beginTransaction();
            for (int m = 0; m < TXN_SIZE; m++) {
                manager.put("BENCH", body, QueueManager.PutOptions.defaults().inTransaction(txn));
            }
            transactions[i] = txn;
        }
        return transactions;
    }

    /** Puts {@code count} messages and takes them all, so every one is ready to acknowledge. */
    private static long[] fill(QueueManager manager, int count, int bodyBytes) throws IOException {
        manager.defineQueue(QueueConfig.persistent("BENCH"));
        byte[] body = new byte[bodyBytes];
        for (int i = 0; i < count; i++) {
            manager.put("BENCH", body);
        }
        long[] ids = new long[count];
        for (int i = 0; i < count; i++) {
            ids[i] = manager.get("BENCH").orElseThrow().id();
        }
        return ids;
    }

    /**
     * What a put costs when the pool is the scarce thing.
     *
     * <p>The blocking put holds a thread for the whole of its force, so the number of writes it can
     * have at the disk is the number of threads: four threads, four writes, however many producers
     * are connected. {@link QueueManager#putAsync} holds no thread across the force, so the same
     * four threads carry as many writes as the clients care to issue.
     *
     * <p>Both rows use a pool of {@value #POOL} threads, because that is the comparison: not "is
     * asynchronous faster" but "does the pool still bound the writes".
     */
    private static void poolComparison(int messages, int bodyBytes) throws Exception {
        System.out.printf("%nWrites in flight against a pool of %d threads%n", POOL);
        System.out.println("=".repeat(78));
        System.out.printf("%-26s %12s %8s %9s %9s %9s%n",
                "CASE", "PUTS/SEC", "PER FSYNC", "MEAN ms", "p99 ms", "MAX ms");
        System.out.println("-".repeat(78));
        run("blocking, " + POOL + " threads", SyncPolicy.ALWAYS, POOL, messages, bodyBytes);
        for (int inFlight : new int[] {POOL, 64, 1_024}) {
            runAsync(inFlight, messages, bodyBytes);
        }
        System.out.println("-".repeat(78));
        System.out.println("The blocking row cannot exceed " + POOL + " writes at the disk at once; the");
        System.out.println("continuation rows have as many as the 'in flight' figure, on the same pool.");
    }

    /** The pool both halves of {@link #poolComparison} are held to. */
    private static final int POOL = 4;

    /**
     * Issues puts through the continuation, keeping {@code inFlight} of them outstanding.
     *
     * <p>One thread issues and a pool of {@value #POOL} applies, which is how the broker is
     * arranged: the thread that takes the command is not the thread that finishes the write.
     */
    private static void runAsync(int inFlight, int messages, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench-async");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        java.util.concurrent.ExecutorService applies = java.util.concurrent.Executors.newFixedThreadPool(POOL);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            manager.defineQueue(QueueConfig.persistent("BENCH"));
            byte[] body = new byte[bodyBytes];
            for (int i = 0; i < WARMUP; i++) {
                manager.put("BENCH", body);
            }

            long forcesBefore = manager.forceCount();
            long[] latencies = new long[messages];
            java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(inFlight);
            CountDownLatch done = new CountDownLatch(messages);

            long startedAt = System.nanoTime();
            for (int i = 0; i < messages; i++) {
                permits.acquire();
                final int index = i;
                long issued = System.nanoTime();
                manager.putAsync("BENCH", body, QueueManager.PutOptions.defaults(), applies)
                        .whenComplete((id, failure) -> {
                            latencies[index] = System.nanoTime() - issued;
                            permits.release();
                            done.countDown();
                            if (failure != null) {
                                throw new RuntimeException(failure);
                            }
                        });
            }
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;

            report("continuation, " + inFlight + " in flight", latencies, elapsedNanos,
                    manager.forceCount() - forcesBefore);
        } finally {
            applies.shutdownNow();
            deleteTree(dir);
        }
    }

    /** One row of the table. */
    private static void report(String label, long[] latencies, long elapsedNanos, long forces) {
        int messages = latencies.length;
        long total = 0;
        long[] sorted = new long[messages];
        for (int i = 0; i < messages; i++) {
            sorted[i] = latencies[i];
            total += sorted[i];
        }
        java.util.Arrays.sort(sorted);
        double seconds = elapsedNanos / 1e9;
        System.out.printf("%-26s %12s %8s %9.3f %9.3f %9.3f%n",
                label,
                String.format("%,.0f", messages / seconds),
                forces == 0 ? "-" : String.format("%.1f", messages / (double) forces),
                total / (double) messages / 1e6,
                sorted[(int) (messages * 0.99)] / 1e6,
                sorted[messages - 1] / 1e6);
    }

    private static void run(String label, SyncPolicy policy, int producers, int messages, int bodyBytes)
            throws Exception {
        Path dir = Files.createTempDirectory("relaymq-bench");
        WriteAheadLog.Config config = new WriteAheadLog.Config(policy, 64L * 1024 * 1024, 1_000);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC())) {
            manager.defineQueue(QueueConfig.persistent("BENCH"));
            byte[] body = new byte[bodyBytes];

            for (int i = 0; i < WARMUP; i++) {
                manager.put("BENCH", body);
            }

            long forcesBefore = manager.forceCount();
            AtomicLong[] latencies = new AtomicLong[messages];
            for (int i = 0; i < messages; i++) {
                latencies[i] = new AtomicLong();
            }
            AtomicLong cursor = new AtomicLong();
            CountDownLatch ready = new CountDownLatch(producers);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(producers);
            List<Thread> threads = new ArrayList<>();

            for (int p = 0; p < producers; p++) {
                Thread thread = new Thread(() -> {
                    ready.countDown();
                    try {
                        go.await();
                        for (long i = cursor.getAndIncrement(); i < messages; i = cursor.getAndIncrement()) {
                            long started = System.nanoTime();
                            manager.put("BENCH", body);
                            latencies[(int) i].set(System.nanoTime() - started);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } finally {
                        done.countDown();
                    }
                }, "producer-" + p);
                thread.start();
                threads.add(thread);
            }

            ready.await();
            long startedAt = System.nanoTime();
            go.countDown();
            done.await();
            long elapsedNanos = System.nanoTime() - startedAt;
            for (Thread thread : threads) {
                thread.join();
            }

            long[] sorted = new long[messages];
            long total = 0;
            for (int i = 0; i < messages; i++) {
                sorted[i] = latencies[i].get();
                total += sorted[i];
            }
            java.util.Arrays.sort(sorted);

            double seconds = elapsedNanos / 1e9;
            long forces = manager.forceCount() - forcesBefore;
            System.out.printf("%-26s %12s %8s %9.3f %9.3f %9.3f%n",
                    label,
                    String.format("%,.0f", messages / seconds),
                    forces == 0 ? "-" : String.format("%.1f", messages / (double) forces),
                    total / (double) messages / 1e6,
                    sorted[(int) (messages * 0.99)] / 1e6,
                    sorted[messages - 1] / 1e6);
        } finally {
            deleteTree(dir);
        }
    }

    private static void deleteTree(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private Throughput() {
    }
}
