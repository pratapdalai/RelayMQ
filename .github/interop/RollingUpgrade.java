import com.relaymq.client.ClientConfig;
import com.relaymq.client.ClientTransaction;
import com.relaymq.client.QueueDefinition;
import com.relaymq.client.ReconnectPolicy;
import com.relaymq.client.RelayMqClient;
import com.relaymq.client.RelayMqMessage;
import com.relaymq.client.ReplicationStatus;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Three real broker processes of one release, replaced one at a time by another release, with a
 * client writing to whichever leads all the way through.
 *
 * <p>Followers first and the leader last, as the README says, with three things added that an
 * upgrade does not plan for. The leader is killed while the cluster is mixed, so that brokers of
 * both releases vote in one election. What won is made to serve a broker of the other release. And
 * while each follower is down more is written than one answer to it can hold.
 *
 * <p>Compiled against the older release and run with either's client on the class path, by
 * .github/scripts/interop-test.sh, which writes the user file and the policy it needs beside
 * WORK_DIR.
 *
 * <p>usage: RollingUpgrade OLD_HOME NEW_HOME WORK_DIR FIRST_PORT
 */
public class RollingUpgrade {

    private static final String QUEUE = "ORDERS";
    private static final String LARGE = "SCANS";
    private static final Duration PATIENCE = Duration.ofSeconds(25);

    private static final Map<String, Process> running = new LinkedHashMap<>();
    private static final Map<String, String> release = new HashMap<>();
    private static final Map<String, Long> startedAt = new HashMap<>();
    private static final List<String> ids = List.of("broker-1", "broker-2", "broker-3");
    private static final Set<Integer> acknowledged = new ConcurrentSkipListSet<>();
    private static final Set<Integer> uncertain = new ConcurrentSkipListSet<>();
    private static final long started = System.currentTimeMillis();

    private static Path oldHome;
    private static Path newHome;
    private static Path work;
    private static int firstPort;
    private static volatile boolean writing = true;

    public static void main(String[] args) throws Exception {
        oldHome = Path.of(args[0]);
        newHome = Path.of(args[1]);
        work = Path.of(args[2]);
        firstPort = Integer.parseInt(args[3]);
        Files.createDirectories(work);
        int exit = 1;
        try {
            upgrade();
            exit = 0;
        } catch (Throwable e) {
            say("FAILED: " + e.getMessage());
            for (String id : ids) {
                say("--- last lines of " + id + " (" + release.get(id) + ")");
                List<String> lines = Files.readAllLines(log(id), StandardCharsets.UTF_8);
                lines.subList(Math.max(0, lines.size() - 12), lines.size())
                        .forEach(line -> System.out.println("      " + line));
            }
        } finally {
            writing = false;
            running.values().forEach(Process::destroyForcibly);
            for (Process process : running.values()) {
                process.waitFor();
            }
        }
        System.exit(exit);
    }

    private static void upgrade() throws Exception {
        for (String id : ids) {
            start(id, "old");
        }
        String leader = awaitLeader("three old brokers elect a leader", null);
        awaitFollowing(leader, 2);
        try (RelayMqClient client = client(leader)) {
            client.defineQueue(QueueDefinition.persistent(QUEUE));
            client.defineQueue(QueueDefinition.persistent(LARGE));
        }
        Thread writer = new Thread(RollingUpgrade::write, "writer");
        writer.setDaemon(true);
        writer.start();
        awaitMoreWrites("the old cluster");

        List<String> followers = new ArrayList<>(ids);
        followers.remove(leader);
        String first = followers.get(0);
        String second = followers.get(1);

        replace(first, "new");
        awaitFollowing(leader, 2);
        awaitMoreWrites("a new follower behind an old leader");

        // Not planned for by anybody: the old leader dies with one broker replaced.
        kill(leader);
        String elected = awaitLeader("an old and a new broker elect between them", leader);
        start(leader, "old");
        awaitFollowing(elected, 2);
        awaitMoreWrites("a mixed cluster led by a broker of the " + release.get(elected)
                + " release, one new and two old");

        // And made to be led by each release in turn, whichever happened to win.
        String wanted = release.get(elected).equals("new") ? "old" : "new";
        for (int attempt = 1; attempt <= 6 && !release.get(elected).equals(wanted); attempt++) {
            String deposed = elected;
            String was = release.get(deposed);
            kill(deposed);
            elected = awaitLeader("the cluster elects again (attempt " + attempt + ")", deposed);
            start(deposed, was);
            awaitFollowing(elected, 2);
        }
        say(release.get(elected).equals(wanted)
                ? "both releases have led the mixed cluster"
                : "NOTE: no " + wanted + " broker won an election in six");
        awaitMoreWrites("a mixed cluster led by a broker of the " + release.get(elected) + " release");

        // On with the upgrade: what is left of the old release, followers before the leader.
        for (String id : ids) {
            if (release.get(id).equals("old") && !id.equals(elected)) {
                replace(id, "new");
                awaitFollowing(elected, 2);
            }
        }
        if (release.get(elected).equals("old")) {
            awaitMoreWrites("two new followers behind an old leader");
            String last = elected;
            kill(last);
            elected = awaitLeader("two new brokers elect between them", last);
            start(last, "new");
            awaitFollowing(elected, 2);
        }
        awaitMoreWrites("the new cluster");
        writing = false;
        writer.join(20_000);

        Set<Integer> found = new ConcurrentSkipListSet<>();
        int copies = drain(elected, found);
        Set<Integer> lost = new TreeSet<>(acknowledged);
        lost.removeAll(found);
        Set<Integer> unexplained = new TreeSet<>(found);
        unexplained.removeAll(acknowledged);
        unexplained.removeAll(uncertain);
        say(acknowledged.size() + " writes acknowledged, " + uncertain.size()
                + " unanswered; " + copies + " messages found, " + found.size() + " distinct");
        if (!lost.isEmpty()) {
            throw new AssertionError("ACKNOWLEDGED AND LOST: " + lost);
        }
        if (!unexplained.isEmpty()) {
            throw new AssertionError("found but never sent: " + unexplained);
        }
        say("nothing acknowledged was lost");
    }

    /** Everything on the queue, taken by four clients that each settle fifty at a time. */
    private static int drain(String leader, Set<Integer> found) throws Exception {
        AtomicInteger copies = new AtomicInteger();
        List<Future<?>> drains = new ArrayList<>();
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try {
            for (int i = 0; i < 4; i++) {
                drains.add(threads.submit(() -> {
                    try (RelayMqClient client = client(leader)) {
                        for (int taken = 50; taken == 50; ) {
                            taken = 0;
                            ClientTransaction batch = client.beginTransaction();
                            while (taken < 50) {
                                Optional<RelayMqMessage> next =
                                        client.receive(QUEUE, Duration.ofMillis(500));
                                if (next.isEmpty()) {
                                    break;
                                }
                                taken++;
                                copies.incrementAndGet();
                                found.add(Integer.parseInt(next.get().bodyAsString()));
                                batch.acknowledge(next.get());
                            }
                            batch.commit();
                        }
                    }
                }));
            }
            for (Future<?> drain : drains) {
                drain.get();
            }
        } finally {
            threads.shutdownNow();
        }
        return copies.get();
    }

    /** One write at a time to whoever leads, noting which were answered and which may be either. */
    private static void write() {
        int next = 1;
        RelayMqClient client = null;
        while (writing) {
            try {
                if (client == null) {
                    String leader = leaderNow(null);
                    if (leader == null) {
                        Thread.sleep(50);
                        continue;
                    }
                    client = client(leader);
                }
                int number = next++;
                try {
                    client.put(QUEUE, Integer.toString(number));
                    acknowledged.add(number);
                } catch (RuntimeException e) {
                    uncertain.add(number);
                    client.close();
                    client = null;
                }
                // Steadily and not fast: what matters is when the writes fall, not how many.
                Thread.sleep(20);
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                client = null;
            }
        }
        if (client != null) {
            client.close();
        }
    }

    private static void awaitMoreWrites(String when) throws InterruptedException {
        int before = acknowledged.size();
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (acknowledged.size() < before + 60) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("only " + (acknowledged.size() - before)
                        + " writes were acknowledged in " + PATIENCE + " by " + when);
            }
            Thread.sleep(20);
        }
        say("writes are acknowledged by " + when);
    }

    // ------------------------------------------------------------------------------------------

    private static Path log(String id) {
        return work.resolve(id + ".log");
    }

    private static int port(String id) {
        return firstPort + ids.indexOf(id);
    }

    private static void start(String id, String which) throws Exception {
        Path home = which.equals("old") ? oldHome : newHome;
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx224m",
                "-cp", home.resolve("lib") + File.separator + "*", "com.relaymq.server.Launcher",
                "--data", work.resolve(id).toString(), "--port", Integer.toString(port(id)),
                "--amqp-port", "off", "--broker-id", id, "--election-timeout", "1.5"));
        for (String peer : ids) {
            command.add("--peer");
            command.add(peer + "@127.0.0.1:" + port(peer));
        }
        // A broker will not replicate without authentication, so there is a user for each side.
        command.addAll(List.of("--users", work.resolveSibling("users.txt").toString(),
                "--policy", work.resolveSibling("policy.txt").toString(),
                "--insecure-allow-plaintext-passwords",
                "--replica-user", "replica", "--replica-password-stdin"));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log(id).toFile()));
        Process process = builder.start();
        try (var stdin = process.getOutputStream()) {
            stdin.write("replica-password\n".getBytes(StandardCharsets.UTF_8));
        }
        running.put(id, process);
        startedAt.put(id, System.currentTimeMillis());
        release.put(id, which);
        say("started " + id + " as the " + which + " release");
    }

    private static void kill(String id) throws InterruptedException {
        Process process = running.remove(id);
        process.destroyForcibly();
        process.waitFor();
        say("killed " + id + " (" + release.get(id) + ")");
    }

    /**
     * Replaces a follower, and has more written while it is down than one answer to it can hold.
     *
     * <p>A 0.1.x leader does not send an answer that is too long, and does not say so: what gets a
     * broker of the new release past it is that broker asking for less.
     */
    private static void replace(String id, String which) throws Exception {
        kill(id);
        String leader = awaitLeader("while " + id + " is down", id);
        try (RelayMqClient client = client(leader)) {
            for (int i = 0; i < 18; i++) {
                client.put(LARGE, new byte[1024 * 1024]);
            }
        }
        start(id, which);
    }

    private static RelayMqClient client(String id) {
        return RelayMqClient.connect(ClientConfig.of("127.0.0.1", port(id), "upgrade")
                .withCredentials("app", "app-password".toCharArray())
                .withConnectTimeout(Duration.ofSeconds(2))
                .withRequestTimeout(Duration.ofSeconds(8))
                .withReconnectPolicy(ReconnectPolicy.none()));
    }

    private static ReplicationStatus status(String id) {
        if (!running.containsKey(id)) {
            return null;
        }
        try (RelayMqClient client = client(id)) {
            return client.replicationStatus();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** The one broker that says it leads and is accepting writes, or null. */
    private static String leaderNow(String notThis) {
        String found = null;
        long epoch = -1;
        for (String id : ids) {
            if (id.equals(notThis)) {
                continue;
            }
            ReplicationStatus status = status(id);
            if (status != null && status.isLeader() && status.acceptingWrites()
                    && status.epoch() > epoch) {
                found = id;
                epoch = status.epoch();
            }
        }
        return found;
    }

    private static String awaitLeader(String what, String notThis) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (System.nanoTime() < deadline) {
            requireAllAlive();
            String leader = leaderNow(notThis);
            if (leader != null) {
                say(what + ": " + leader + " (" + release.get(leader) + ") leads epoch "
                        + status(leader).epoch());
                return leader;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("nobody could take writes within " + PATIENCE + ": " + what);
    }

    private static void requireAllAlive() {
        running.forEach((id, process) -> {
            if (!process.isAlive()) {
                throw new AssertionError(id + " (" + release.get(id) + ") exited with status "
                        + process.exitValue());
            }
        });
    }

    /** Until the leader has heard from this many replicas in the last second and each is level. */
    private static void awaitFollowing(String leader, int replicas) throws InterruptedException {
        // Longer than anything else is given: three answers that do not come are seven seconds each.
        long deadline = System.nanoTime() + PATIENCE.multipliedBy(3).toNanos();
        ReplicationStatus status = null;
        while (System.nanoTime() < deadline) {
            requireAllAlive();
            status = status(leader);
            if (status != null && status.isLeader()) {
                long end = status.nextSequence();
                long level = status.replicas().stream()
                        // Heard from since the process now running was started: the leader goes on
                        // reporting the last word it had from the one that was replaced.
                        .filter(r -> r.sinceContact() != null && r.sinceContact().toMillis()
                                < Math.min(4_000, System.currentTimeMillis()
                                        - startedAt.getOrDefault(r.id(), 0L))
                                && r.behind(end) < 200)
                        .count();
                if (level >= replicas) {
                    return;
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError(leader + " never had " + replicas + " replicas following it: " + status);
    }

    private static void say(String line) {
        System.out.printf("  %5.1fs  %s%n", (System.currentTimeMillis() - started) / 1000.0, line);
        System.out.flush();
    }
}
