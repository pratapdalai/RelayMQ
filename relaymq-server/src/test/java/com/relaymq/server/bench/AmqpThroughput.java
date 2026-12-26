package com.relaymq.server.bench;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import org.apache.qpid.jms.JmsConnectionFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;

/**
 * What the AMQP listener does per {@code fsync}, over a real client on a real socket.
 *
 * <p>{@link Throughput} measures the core's write path directly. This measures the thing milestone
 * 19 changed, which the core benchmark cannot see: how many transfers one AMQP broker thread can
 * have at the disk at the same time. While a transfer blocked its thread until its record was
 * forced, that number was one per thread, whatever the clients did -- a broker with one AMQP thread
 * could not exceed one message per {@code fsync}, and no amount of client pipelining would change
 * it. Now the thread is given back at the append, so the number is bounded by what clients send
 * rather than by how many threads this broker has.
 *
 * <p>Which is why the headline row runs <b>one</b> AMQP thread. A figure well above one per
 * {@code fsync} on a single thread is not an improvement that needs a baseline to believe: it is
 * arithmetically impossible for a broker that waits.
 *
 * <p>The rows differ only in what the client does -- Qpid's {@code forceAsyncSend} decides whether
 * a producer waits for each disposition before sending the next -- because that is now the thing
 * that decides it. Run with {@code -Dexec.args} or straight from an IDE; it is a main, not a test,
 * and it writes to a temporary directory it deletes afterwards.
 */
public final class AmqpThroughput {

    private static final int WARMUP = 500;

    public static void main(String[] args) throws Exception {
        int messages = args.length > 0 ? Integer.parseInt(args[0]) : 20_000;
        int bodyBytes = args.length > 1 ? Integer.parseInt(args[1]) : 256;

        System.out.printf("%nRelayMQ AMQP 1.0 transfers: %,d messages of %d bytes%n",
                messages, bodyBytes);
        System.out.println("=".repeat(78));
        System.out.printf("%-30s %12s %8s %9s %9s%n",
                "CASE", "SENDS/SEC", "PER FSYNC", "MEAN ms", "p99 ms");
        System.out.println("-".repeat(78));

        // One broker thread. A blocking transfer path cannot reach two per fsync here.
        run("1 amqp thread, 1 conn sync", 1, 1, false, messages, bodyBytes);
        run("1 amqp thread, 1 conn async", 1, 1, true, messages, bodyBytes);
        run("1 amqp thread, 8 conns sync", 1, 8, false, messages, bodyBytes);
        run("1 amqp thread, 8 conns async", 1, 8, true, messages, bodyBytes);
        System.out.println("-".repeat(78));
        run("4 amqp threads, 8 conns sync", 4, 8, false, messages, bodyBytes);
        run("4 amqp threads, 8 conns async", 4, 8, true, messages, bodyBytes);
        System.out.println("-".repeat(78));
    }

    /**
     * One row: {@code connections} producers sending {@code messages} between them.
     *
     * @param threads     how many threads the broker gives its AMQP listener
     * @param connections how many client connections share the work
     * @param async       whether a producer sends the next message without waiting for the last
     *                    disposition, which is what decides how many are at the disk at once
     */
    private static void run(String label, int threads, int connections, boolean async,
                            int messages, int bodyBytes) throws Exception {
        Path dir = Files.createTempDirectory("relaymq-amqp-bench");
        WriteAheadLog.Config config = new WriteAheadLog.Config(SyncPolicy.ALWAYS, 64L * 1024 * 1024, 1_000);
        String body = "x".repeat(bodyBytes);
        try (QueueManager manager = QueueManager.open(dir, config, Clock.systemUTC());
             RelayMqServer server = RelayMqServer.start(manager,
                     ServerConfig.ephemeral().withBrokerThreads(threads))) {
            manager.defineQueue(QueueConfig.persistent("BENCH"));
            ConnectionFactory factory = new JmsConnectionFactory("amqp://127.0.0.1:"
                    + server.amqpPort() + "?jms.forceAsyncSend=" + async);

            List<Connection> clients = new ArrayList<>(connections);
            List<Session> sessions = new ArrayList<>(connections);
            List<MessageProducer> producers = new ArrayList<>(connections);
            try {
                for (int i = 0; i < connections; i++) {
                    Connection client = factory.createConnection();
                    client.start();
                    Session session = client.createSession(false, Session.AUTO_ACKNOWLEDGE);
                    clients.add(client);
                    sessions.add(session);
                    producers.add(session.createProducer(session.createQueue("BENCH")));
                }

                // Warm up the JIT, the codec and the log's first segment, so the measured run is
                // measuring the broker rather than the first time each class is touched.
                for (int i = 0; i < WARMUP; i++) {
                    producers.get(i % connections).send(sessions.get(i % connections)
                            .createTextMessage(body));
                }
                int each = messages / connections;
                long[][] latencies = new long[connections][each];
                CountDownLatch start = new CountDownLatch(1);
                List<Thread> threadsRunning = new ArrayList<>(connections);
                for (int c = 0; c < connections; c++) {
                    int index = c;
                    Thread thread = new Thread(() -> {
                        try {
                            start.await();
                            Session session = sessions.get(index);
                            MessageProducer producer = producers.get(index);
                            for (int i = 0; i < each; i++) {
                                long began = System.nanoTime();
                                producer.send(session.createTextMessage(body));
                                latencies[index][i] = System.nanoTime() - began;
                            }
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }, "bench-" + c);
                    threadsRunning.add(thread);
                    thread.start();
                }

                long forcesBefore = manager.forceCount();
                long began = System.nanoTime();
                start.countDown();
                for (Thread thread : threadsRunning) {
                    thread.join();
                }
                // An asynchronous send is not finished when it returns; closing the session is what
                // waits for the dispositions, and counting fsyncs before that would flatter it.
                for (Session session : sessions) {
                    session.close();
                }
                long elapsed = System.nanoTime() - began;
                long forces = manager.forceCount() - forcesBefore;

                report(label, latencies, each * connections, elapsed, forces);
            } finally {
                for (Connection client : clients) {
                    try {
                        client.close();
                    } catch (Exception ignored) {
                        // Closing a benchmark's client is not what the benchmark is measuring.
                    }
                }
            }
        } finally {
            deleteTree(dir);
        }
    }

    private static void report(String label, long[][] latencies, int count, long elapsedNanos,
                               long forces) {
        long[] all = new long[count];
        int at = 0;
        long total = 0;
        for (long[] perConnection : latencies) {
            for (long latency : perConnection) {
                all[at++] = latency;
                total += latency;
            }
        }
        java.util.Arrays.sort(all);
        double seconds = elapsedNanos / 1e9;
        System.out.printf("%-30s %12s %8s %9.3f %9.3f%n",
                label,
                String.format("%,.0f", count / seconds),
                forces == 0 ? "-" : String.format("%.1f", count / (double) forces),
                total / (double) count / 1e6,
                all[(int) (count * 0.99)] / 1e6);
    }

    private static void deleteTree(Path dir) throws IOException {
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private AmqpThroughput() {
    }
}
