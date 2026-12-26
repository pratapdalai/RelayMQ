package com.relaymq.client.bench;

import com.relaymq.client.ClientConfig;
import com.relaymq.client.RelayMqClient;
import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures what a client actually gets, over a socket, against a real broker.
 *
 * <p>The companion to the core benchmark. Once the core stopped being the bottleneck the question
 * became where the next one is, and a number taken inside the process cannot answer that: it leaves
 * out framing, the event loop, and the round trip a synchronous {@code put} waits for.
 *
 * <pre>
 *   java -cp ... com.relaymq.client.bench.WireThroughput [messagesPerClient] [bodyBytes]
 * </pre>
 */
public final class WireThroughput {

    public static void main(String[] args) throws Exception {
        int each = args.length > 0 ? Integer.parseInt(args[0]) : 2_000;
        int bodyBytes = args.length > 1 ? Integer.parseInt(args[1]) : 256;

        System.out.printf("%nRelayMQ over a socket: %,d messages per client, %d bytes each%n", each, bodyBytes);
        System.out.println("=".repeat(70));
        System.out.printf("%-24s %12s %10s %10s %10s%n", "CASE", "PUTS/SEC", "MEAN ms", "p99 ms", "MAX ms");
        System.out.println("-".repeat(70));
        for (int clients : new int[] {1, 4, 16, 32}) {
            run(clients + (clients == 1 ? " client" : " clients"), clients, each, bodyBytes, false);
        }
        // Pipelined: the same work without waiting for each answer before sending the next, which is
        // what a client that cares about throughput rather than per-message latency would do.
        // The same 32 clients with more broker threads. A put blocks its broker thread for the
        // duration of the force, and channels are pinned to a thread for life, so the number of
        // forces that can be in flight at once is the number of broker threads -- not the number of
        // clients. This row is what that costs.
        for (int brokerThreads : new int[] {16, 32, 64}) {
            run("32 clients, " + brokerThreads + " broker threads", 32, each, bodyBytes, false,
                    brokerThreads);
        }
        run("32 clients, pipelined", 32, each, bodyBytes, true);
        System.out.println("-".repeat(70));
    }

    private static void run(String label, int clients, int each, int bodyBytes, boolean pipelined)
            throws Exception {
        run(label, clients, each, bodyBytes, pipelined, 8);
    }

    private static void run(String label, int clients, int each, int bodyBytes, boolean pipelined,
            int brokerThreads) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-wire-bench");
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        QueueManager manager = QueueManager.open(dir, WriteAheadLog.Config.durable(), Clock.systemUTC());
        RelayMqServer server = RelayMqServer.start(manager,
                ServerConfig.ephemeral().withPort(port).withBrokerThreads(brokerThreads));
        try {
            manager.defineQueue(QueueConfig.persistent("BENCH"));
            byte[] body = new byte[bodyBytes];

            int total = clients * each;
            AtomicLong[] latencies = new AtomicLong[total];
            for (int i = 0; i < total; i++) {
                latencies[i] = new AtomicLong();
            }
            CountDownLatch ready = new CountDownLatch(clients);
            CountDownLatch go = new CountDownLatch(1);
            List<Thread> threads = new ArrayList<>();
            List<Throwable> failures = java.util.Collections.synchronizedList(new ArrayList<>());

            for (int c = 0; c < clients; c++) {
                int index = c;
                Thread thread = new Thread(() -> {
                    try (RelayMqClient client = RelayMqClient.connect(
                            ClientConfig.of("127.0.0.1", port, "bench-" + index))) {
                        ready.countDown();
                        go.await();
                        if (pipelined) {
                            List<java.util.concurrent.CompletableFuture<?>> inFlight = new ArrayList<>();
                            long started = System.nanoTime();
                            for (int i = 0; i < each; i++) {
                                inFlight.add(client.sendAsync(
                                        new com.relaymq.protocol.Command.Put("BENCH", (byte) 4, 0L, 0L,
                                                java.util.Map.of(), body)));
                                if (inFlight.size() >= 64) {
                                    for (var f : inFlight) {
                                        f.join();
                                    }
                                    inFlight.clear();
                                }
                            }
                            for (var f : inFlight) {
                                f.join();
                            }
                            long per = (System.nanoTime() - started) / each;
                            for (int i = 0; i < each; i++) {
                                latencies[index * each + i].set(per);
                            }
                        } else {
                            for (int i = 0; i < each; i++) {
                                long started = System.nanoTime();
                                client.put("BENCH", body);
                                latencies[index * each + i].set(System.nanoTime() - started);
                            }
                        }
                    } catch (Throwable t) {
                        failures.add(t);
                        ready.countDown();
                    }
                }, "client-" + c);
                thread.start();
                threads.add(thread);
            }

            ready.await();
            long startedAt = System.nanoTime();
            go.countDown();
            for (Thread thread : threads) {
                thread.join();
            }
            long elapsed = System.nanoTime() - startedAt;
            if (!failures.isEmpty()) {
                throw new AssertionError("a client failed", failures.get(0));
            }

            long[] sorted = new long[total];
            long sum = 0;
            for (int i = 0; i < total; i++) {
                sorted[i] = latencies[i].get();
                sum += sorted[i];
            }
            java.util.Arrays.sort(sorted);
            double seconds = elapsed / 1e9;
            System.out.printf("%-24s %12s %10.3f %10.3f %10.3f%n",
                    label, String.format("%,.0f", total / seconds),
                    sum / (double) total / 1e6,
                    sorted[(int) (total * 0.99)] / 1e6,
                    sorted[total - 1] / 1e6);
        } finally {
            server.close();
            manager.close();
            deleteTree(dir);
        }
    }

    private static void deleteTree(Path dir) throws java.io.IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private WireThroughput() {
    }
}
