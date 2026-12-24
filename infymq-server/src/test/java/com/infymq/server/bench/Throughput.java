package com.infymq.server.bench;

import com.infymq.core.QueueManager;
import com.infymq.core.queue.QueueConfig;
import com.infymq.core.wal.SyncPolicy;
import com.infymq.core.wal.WriteAheadLog;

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
 *   java -cp ... com.infymq.server.bench.Throughput [messages] [bodyBytes]
 * </pre>
 */
public final class Throughput {

    private static final int WARMUP = 2_000;

    public static void main(String[] args) throws Exception {
        int messages = args.length > 0 ? Integer.parseInt(args[0]) : 20_000;
        int bodyBytes = args.length > 1 ? Integer.parseInt(args[1]) : 256;

        System.out.printf("%nINFYMQ core write path: %,d messages of %d bytes%n", messages, bodyBytes);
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
    }

    private static void run(String label, SyncPolicy policy, int producers, int messages, int bodyBytes)
            throws Exception {
        Path dir = Files.createTempDirectory("infymq-bench");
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
