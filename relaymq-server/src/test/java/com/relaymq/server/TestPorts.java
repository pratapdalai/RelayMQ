package com.relaymq.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Ports for a test that has to know a broker's port before the broker is started.
 *
 * <p>Most tests do not: they start a broker on port 0 and ask it where it landed. A cluster cannot,
 * because every member is configured with every member's address before any of them binds, and a
 * test that restarts a broker needs it back on the port its clients already hold.
 *
 * <p>What those tests used to do was bind port 0, read the number, release it and bind it again
 * later. The number came from the range the operating system hands out, and between the release
 * and the second bind the operating system went on handing it out: to the AMQP listener of each
 * broker the test had already started, which binds port 0, and to the local end of every connection
 * those brokers and the test's clients opened. A broker started seconds later than its neighbours,
 * as a joining member is, could find its port taken. On a Linux runner that was "Address already
 * in use" from a test that had done nothing wrong, once in the first twenty-four builds.
 *
 * <p>These come from below that range instead. Nothing is given one of them without asking for it
 * by number, so a port that was free when it was handed out here is taken later only by something
 * that listens on a fixed port, and the probe is there to step over those. No number is handed out
 * twice in one JVM, and the starting point is random so that two builds on one machine are unlikely
 * to walk the same ports at the same moment.
 */
public final class TestPorts {

    /**
     * Below every range an operating system picks from on its own: Linux starts at 32768 unless
     * told otherwise, Windows and macOS at 49152. {@code TestPortsTest} checks the first of those
     * against the machine it runs on, so a runner configured differently fails there and says why.
     */
    public static final int FIRST = 20_000;

    public static final int COUNT = 10_000;

    private static final AtomicInteger NEXT =
            new AtomicInteger(ThreadLocalRandom.current().nextInt(COUNT));

    private TestPorts() {
    }

    /** A port nothing is listening on, that the operating system will not give to anyone unasked. */
    public static int next() {
        return nextFrom(NEXT);
    }

    /** The same, walking from a cursor a test supplies, so that what it steps over can be chosen. */
    static int nextFrom(AtomicInteger cursor) {
        for (int tried = 0; tried < COUNT; tried++) {
            int port = FIRST + Math.floorMod(cursor.getAndIncrement(), COUNT);
            if (isFree(port)) {
                return port;
            }
        }
        throw new IllegalStateException("no port between " + FIRST + " and " + (FIRST + COUNT - 1)
                + " could be bound");
    }

    /**
     * Bound on every address, as the widest thing a broker might do. A port that cannot be bound
     * for any reason is skipped rather than explained: one in use, and on Windows one inside a
     * range the system has excluded, which is refused as a matter of permission.
     */
    private static boolean isFree(int port) {
        try (ServerSocket probe = new ServerSocket()) {
            probe.bind(new InetSocketAddress(port));
            return true;
        } catch (IOException | SecurityException taken) {
            return false;
        }
    }
}
