package com.relaymq.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The one thing {@link TestPorts} assumes about the machine, checked where it can be read.
 */
class TestPortsTest {

    /** Where Linux says which ports it hands out on its own: two numbers, low then high. */
    private static final Path LOCAL_PORT_RANGE = Path.of("/proc/sys/net/ipv4/ip_local_port_range");

    @Test
    @DisplayName("the ports handed to tests are ones this machine never hands out on its own")
    void thePortsAreOutsideTheRangeTheSystemPicksFrom() throws Exception {
        assumeTrue(Files.isReadable(LOCAL_PORT_RANGE),
                "only Linux publishes its range in a file; elsewhere the default is taken on trust");
        // Read in one call with room to spare. Files.readString returned a single number here, in
        // the first build this ran in. The explanation that fits: the file reports a length of
        // zero, so readString feels its way in a byte at a time, and the kernel answers any read
        // of this file that does not start at the beginning with end-of-file.
        String line;
        try (BufferedReader reader = Files.newBufferedReader(LOCAL_PORT_RANGE, StandardCharsets.US_ASCII)) {
            line = reader.readLine();
        }
        String[] range = line == null ? new String[0] : line.trim().split("\\s+");
        assertEquals(2, range.length, "expected two numbers in " + LOCAL_PORT_RANGE + " and read: " + line);
        int low = Integer.parseInt(range[0]);
        int high = Integer.parseInt(range[1]);
        int last = TestPorts.FIRST + TestPorts.COUNT - 1;

        assertTrue(last < low || TestPorts.FIRST > high,
                "this machine gives out ports " + low + " to " + high + " to anything that binds "
                        + "port 0 or opens a connection, and tests are being promised " + TestPorts.FIRST
                        + " to " + last + ". A broker started late will sometimes find its port "
                        + "taken; move TestPorts.FIRST out of that range");
    }

    @Test
    @DisplayName("a port is in the range, can be bound, and is not handed out a second time")
    void aPortCanBeBoundAndIsNotRepeated() throws Exception {
        Set<Integer> seen = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            int port = TestPorts.next();
            assertTrue(port >= TestPorts.FIRST && port < TestPorts.FIRST + TestPorts.COUNT,
                    "outside the range: " + port);
            assertTrue(seen.add(port), "handed out twice: " + port);
            try (ServerSocket socket = new ServerSocket()) {
                socket.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
            }
        }
    }

    @Test
    @DisplayName("a port something is listening on is stepped over")
    void aPortInUseIsSkipped() throws Exception {
        int held = TestPorts.next();
        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress(held));
            // A cursor of this test's own, pointed at the port being held: the shared one has
            // already moved past it and would not come back in the life of this JVM.
            AtomicInteger cursor = new AtomicInteger(held - TestPorts.FIRST);
            int given = TestPorts.nextFrom(cursor);
            assertNotEquals(held, given, "handed out a port that is being listened on");
            assertTrue(cursor.get() > held - TestPorts.FIRST + 1,
                    "and it was passed by trying it, not by never looking at it");
        }
    }
}
