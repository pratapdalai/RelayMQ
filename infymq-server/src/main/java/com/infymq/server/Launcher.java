package com.infymq.server;

import com.infymq.core.QueueManager;
import com.infymq.core.wal.SyncPolicy;
import com.infymq.core.wal.WriteAheadLog;
import com.infymq.protocol.Protocol;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;

/**
 * Starts a broker from the command line.
 *
 * <pre>
 *   java -jar infymq-server.jar [--data DIR] [--port N] [--bind ADDRESS] [--sync POLICY]
 * </pre>
 *
 * <p>Defaults are the safe ones: {@code ./infymq-data}, port {@value ServerConfig#DEFAULT_PORT},
 * loopback only, and {@link SyncPolicy#ALWAYS}. An operator has to ask for anything weaker, because
 * every one of those defaults is the choice that cannot lose a message or expose a queue by
 * accident.
 */
public final class Launcher {

    private Launcher() {
    }

    public static void main(String[] args) throws Exception {
        Path dataDirectory = Path.of("infymq-data");
        int port = ServerConfig.DEFAULT_PORT;
        String bindAddress = ServerConfig.LOOPBACK;
        SyncPolicy syncPolicy = SyncPolicy.ALWAYS;

        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--data" -> dataDirectory = Path.of(requireValue(args, ++i, flag));
                case "--port" -> port = Integer.parseInt(requireValue(args, ++i, flag));
                case "--bind" -> bindAddress = requireValue(args, ++i, flag);
                case "--sync" -> syncPolicy = SyncPolicy.valueOf(
                        requireValue(args, ++i, flag).toUpperCase());
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> {
                    System.err.println("unknown option: " + flag);
                    printUsage();
                    System.exit(2);
                }
            }
        }

        WriteAheadLog.Config walConfig = new WriteAheadLog.Config(
                syncPolicy, 64L * 1024 * 1024, syncPolicy == SyncPolicy.INTERVAL ? 100 : 0);
        ServerConfig serverConfig = new ServerConfig(bindAddress, port, 1, 0, 4,
                Duration.ofSeconds(5), Protocol.MAX_FRAME_BYTES, Duration.ofSeconds(30));

        if (syncPolicy != SyncPolicy.ALWAYS) {
            System.err.println("WARNING: --sync " + syncPolicy
                    + " does not give assured delivery; a power failure can lose acknowledged messages");
        }

        QueueManager manager = QueueManager.open(dataDirectory, walConfig, Clock.systemUTC());
        QueueManager.RecoveryReport report = manager.recoveryReport();
        System.out.println("recovered " + report.messagesRecovered() + " message(s) across "
                + report.queuesRecovered() + " queue(s) from " + report.recordsReplayed() + " log record(s)");
        if (report.transactionsDiscarded() > 0) {
            System.out.println("discarded " + report.transactionsDiscarded()
                    + " transaction(s) that were open when the broker last stopped");
        }

        InfyMqServer server = InfyMqServer.start(manager, serverConfig);
        CountDownLatch stopped = new CountDownLatch(1);

        // Stop in the right order on Ctrl-C: the listener first, so no new work arrives, then the
        // queue manager, which forces the log on its way out.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("shutting down");
            server.close();
            try {
                manager.close();
            } catch (IOException e) {
                System.err.println("failed to close the queue manager cleanly: " + e.getMessage());
            }
            stopped.countDown();
        }, "infymq-shutdown"));

        System.out.println("INFYMQ listening on " + server.bindAddress() + ":" + server.port()
                + " (protocol v" + Protocol.VERSION + ", sync=" + syncPolicy + ")");
        stopped.await();
    }

    private static String requireValue(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException(flag + " needs a value");
        }
        return args[index];
    }

    private static void printUsage() {
        System.out.println("""
                INFYMQ broker

                  --data DIR      data directory (default: ./infymq-data)
                  --port N        TCP port, 0 for any free port (default: 7999)
                  --bind ADDRESS  interface to bind (default: 127.0.0.1)
                  --sync POLICY   ALWAYS | INTERVAL | NEVER (default: ALWAYS)
                  --help          this message

                Binding beyond 127.0.0.1 exposes an unauthenticated broker: this build
                has no TLS, authentication or authorization.""");
    }
}
