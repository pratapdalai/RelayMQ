package com.relaymq.core;

import com.relaymq.api.PropertyValue;
import com.relaymq.core.queue.QueueConfig;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A queue manager in a process of its own, for what only another process can show.
 *
 * <p>Whether a lock is really held, and whether it goes when its holder is killed, are answers of the
 * operating system's to somebody else asking.
 */
final class SecondBroker implements AutoCloseable {

    static final String QUEUE = "ORDERS";
    static final String BODY = "accepted by the other process";

    private static final String OPENED = "opened";

    private static final long PATIENCE_SECONDS = 30;

    private final Process process;
    private final String said;

    /** Starts it and waits until it has the directory, or has been refused it. */
    SecondBroker(Path directory) throws IOException, InterruptedException {
        process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx128m", "-Dstdout.encoding=UTF-8",
                "-cp", String.join(File.pathSeparator, classPath()),
                SecondBroker.class.getName(), directory.toString())
                .redirectErrorStream(true).start();
        // To the end of the first line, or to the end of a process that had nothing to say. On a
        // thread of its own because nothing interrupts it, and a process that waits for the lock
        // would otherwise hang the test and not fail it.
        CompletableFuture<String> line = CompletableFuture.supplyAsync(() -> {
            try {
                return process.inputReader(StandardCharsets.UTF_8).readLine();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        try {
            said = line.get(PATIENCE_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            kill();
            throw new AssertionError("the other process neither opened the directory nor was refused", e);
        }
    }

    boolean hasOpened() {
        return OPENED.equals(said);
    }

    /** What it printed: that it opened, or why it could not. */
    String said() {
        return said;
    }

    /**
     * Ends it as a crash does, and waits until it is gone.
     *
     * <p>Not with a limit: on Windows that wait is over once the process has an exit code, which is
     * before the system has closed its files and let go of its locks.
     */
    void kill() throws InterruptedException {
        process.destroyForcibly();
        process.waitFor();
    }

    @Override
    public void close() throws InterruptedException {
        kill();
    }

    /**
     * What a second application in this process is told when it asks for the directory: the same
     * classes over again, in a class loader of their own, as two applications in one container have
     * them.
     *
     * <p>The file system it asks has no locks, so that a refusal can only have come from what the
     * process knows. On Linux, asking the system is what would lose the first one its lock.
     */
    static String saidByAnotherApplication(Path directory) throws Exception {
        List<String> places = classPath();
        URL[] urls = new URL[places.size()];
        for (int i = 0; i < urls.length; i++) {
            urls[i] = Path.of(places.get(i)).toUri().toURL();
        }
        try (URLClassLoader application =
                     new URLClassLoader(urls, ClassLoader.getPlatformClassLoader())) {
            Method take = application.loadClass(SecondBroker.class.getName())
                    .getDeclaredMethod("takeWithoutLocks", Path.class);
            take.setAccessible(true);
            return (String) take.invoke(null, directory);
        }
    }

    private static String takeWithoutLocks(Path directory) {
        try (DataDirectoryLock ignored = DataDirectoryLock.acquire(directory, channel -> {
            throw new IOException("No locks available");
        })) {
            return OPENED;
        } catch (IOException e) {
            return e.getMessage();
        }
    }

    /** Asked of the classes themselves, since a build tool may hide its class path in a jar. */
    private static List<String> classPath() {
        return List.of(locationOf(SecondBroker.class), locationOf(QueueManager.class),
                locationOf(PropertyValue.class));
    }

    private static String locationOf(Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (java.net.URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    public static void main(String[] args) throws Exception {
        try {
            QueueManager manager = QueueManager.open(Path.of(args[0]));
            manager.defineQueue(QueueConfig.persistent(QUEUE));
            manager.put(QUEUE, BODY.getBytes(StandardCharsets.UTF_8));
            System.out.println(OPENED);
            System.in.read(); // Until it is killed, or whoever started it is gone.
            manager.close();
        } catch (IOException e) {
            System.out.println(e.getMessage());
        }
    }
}
