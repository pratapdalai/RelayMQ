package com.relaymq.core;

import com.relaymq.core.queue.BodyCache;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.CorruptLogException;
import com.relaymq.core.wal.FailingDisk;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.LogWriteFailedException;
import com.relaymq.core.wal.UnsupportedLogFormatException;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/** One broker to a data directory, and never none because of one that is gone. */
@Timeout(60)
class DataDirectoryLockTest {

    private static final String ORDERS = SecondBroker.QUEUE;

    @TempDir
    Path directory;

    private QueueManager open() throws IOException {
        return QueueManager.open(directory);
    }

    private static byte[] body(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private Path lockFile() {
        return directory.resolve(DataDirectoryLock.FILE_NAME);
    }

    private String refusal() {
        return "another broker is using the data directory " + directory.toAbsolutePath().normalize();
    }

    /**
     * Every file under the directory and what is in it, the lock's aside: that one is empty, and
     * whether it is there is asked for by name.
     */
    private Map<String, byte[]> contents() throws IOException {
        Map<String, byte[]> files = new TreeMap<>();
        try (var walk = Files.walk(directory)) {
            for (Path file : walk.filter(Files::isRegularFile).toList()) {
                if (!file.equals(lockFile())) {
                    files.put(directory.relativize(file).toString(), Files.readAllBytes(file));
                }
            }
        }
        return files;
    }

    private static void assertSameContents(Map<String, byte[]> before, Map<String, byte[]> after) {
        assertEquals(before.keySet(), after.keySet());
        before.forEach((name, bytes) -> assertArrayEquals(bytes, after.get(name), name));
    }

    /**
     * Refused without the system being asked, which has nothing to say here. On Linux asking it is what
     * would lose the lock.
     */
    private static void assertThisProcessKnows(Path directory) {
        assertThrows(IOException.class, () -> DataDirectoryLock.acquire(directory, channel -> {
            throw new IOException("No locks available");
        }));
    }

    /** Free to be taken, which is what a start that failed has to leave behind it. */
    private void assertNobodyHasIt() throws IOException {
        DataDirectoryLock.acquire(directory).close();
    }

    @Test
    @DisplayName("a second broker is refused the directory, and changes nothing in it")
    void aSecondBrokerIsRefused() throws Exception {
        try (QueueManager first = open()) {
            first.defineQueue(QueueConfig.persistent(ORDERS));
            first.put(ORDERS, body("one"));
            Map<String, byte[]> before = contents();

            IOException refused = assertThrows(IOException.class, this::open);
            assertEquals(refusal(), refused.getMessage());
            // By another name for the same place, too.
            assertThrows(IOException.class, () -> QueueManager.open(directory.resolve("wal/..")));
            assertThisProcessKnows(directory.resolve("wal/.."));

            assertSameContents(before, contents());
            first.put(ORDERS, body("two"));
        }
        try (QueueManager next = open()) {
            assertEquals(2, next.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a broker in another process is refused, also after one in this process was")
    void anotherProcessIsRefused() throws Exception {
        try (QueueManager first = open()) {
            first.defineQueue(QueueConfig.persistent(ORDERS));
            // On Linux the lock is the process's, and closing any channel on the file ends it. So a
            // refusal in here must not have opened one.
            assertThrows(IOException.class, this::open);
            assertThrows(IOException.class, () -> QueueManager.open(directory.resolve("wal/..")));

            try (SecondBroker second = new SecondBroker(directory)) {
                assertEquals(refusal(), second.said());
            }
            assertEquals(0, first.queueStats(ORDERS).orElseThrow().depth());
        }
    }

    @Test
    @DisplayName("a second application in one container is refused before it has opened the file")
    void anotherApplicationIsRefused() throws Exception {
        try (QueueManager first = open()) {
            assertEquals(refusal(), SecondBroker.saidByAnotherApplication(directory));
            try (SecondBroker second = new SecondBroker(directory)) {
                assertEquals(refusal(), second.said());
            }
        }
        assertEquals("opened", SecondBroker.saidByAnotherApplication(directory));
        assertNobodyHasIt();
    }

    @Test
    @DisplayName("one directory by two paths, neither of which says so, is still one directory")
    @DisabledOnOs(value = OS.WINDOWS, disabledReason = "the system may be asked there, and it knows")
    void anotherPathIsTheSameDirectory() throws Exception {
        Path data = Files.createDirectory(directory.resolve("data"));
        Path link = Files.createSymbolicLink(directory.resolve("link"), data);
        try (DataDirectoryLock held = DataDirectoryLock.acquire(link)) {
            assertThisProcessKnows(data);
        }
        DataDirectoryLock.acquire(data).close();
    }

    @Test
    @DisplayName("a broker nobody closed does not keep whatever has its deleted directory's number next")
    void aDeletedDirectoryIsNotHeld() throws Exception {
        String held;
        try (DataDirectoryLock ignored = DataDirectoryLock.acquire(directory)) {
            held = System.getProperties().stringPropertyNames().stream()
                    .filter(name -> name.startsWith(DataDirectoryLock.class.getName()))
                    .filter(name -> directory.toAbsolutePath().normalize().toString()
                            .equals(System.getProperty(name)))
                    .findFirst().orElseThrow();
        }
        System.setProperty(held, directory.resolve("deleted").toString());
        try (DataDirectoryLock next = DataDirectoryLock.acquire(directory)) {
            assertThisProcessKnows(directory);
        }
        assertNull(System.getProperty(held));

        // And the other way round: closed at last, it lets go of nothing that is somebody else's by now.
        DataDirectoryLock late = DataDirectoryLock.acquire(directory);
        System.setProperty(held, directory.resolve("wal/..").toString());
        try {
            Files.createDirectory(directory.resolve("wal"));
            late.close();
            assertThrows(IOException.class, () -> DataDirectoryLock.acquire(directory));
        } finally {
            System.clearProperty(held);
        }
    }

    @Test
    @DisplayName("a broker with no right to list what is above its directory starts")
    @EnabledOnOs(value = OS.WINDOWS, disabledReason = "only there does finding a real path list them")
    void whatIsAboveNeedNotBeListed() throws Exception {
        Path data = Files.createDirectory(directory.resolve("data"));
        AclFileAttributeView above = Files.getFileAttributeView(directory, AclFileAttributeView.class);
        List<AclEntry> before = above.getAcl();
        List<AclEntry> unlisted = new ArrayList<>(before);
        unlisted.add(0, AclEntry.newBuilder().setType(AclEntryType.DENY).setPrincipal(above.getOwner())
                .setPermissions(AclEntryPermission.LIST_DIRECTORY).build());
        above.setAcl(unlisted);
        try {
            assumeFalse(lists(directory), "this account may back files up, and no entry keeps it out");
            try (QueueManager manager = QueueManager.open(data)) {
                manager.defineQueue(QueueConfig.persistent(ORDERS));
                assertThrows(IOException.class, () -> QueueManager.open(data));
            }
        } finally {
            above.setAcl(before);
        }
    }

    private static boolean lists(Path directory) {
        try (var entries = Files.newDirectoryStream(directory)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    @Test
    @DisplayName("a broker that was killed leaves its file behind, and the next one starts")
    void aKilledBrokerIsNoObstacle() throws Exception {
        try (SecondBroker other = new SecondBroker(directory)) {
            assertTrue(other.hasOpened(), other.said());
            Map<String, byte[]> before = contents();
            assertEquals(refusal(), assertThrows(IOException.class, this::open).getMessage());
            assertSameContents(before, contents());
            other.kill();
        }
        assertTrue(Files.exists(lockFile()));
        try (QueueManager next = open()) {
            assertEquals(SecondBroker.BODY, new String(next.get(ORDERS).orElseThrow().body(),
                    StandardCharsets.UTF_8));
        }
    }

    @Test
    @DisplayName("stopping lets the directory go and leaves the file, however the broker stops")
    void stoppingReleasesIt() throws Exception {
        open().close();
        assertTrue(Files.exists(lockFile()), "deleting it would let two brokers lock two files");
        open().stopAbruptly();
        assertTrue(Files.exists(lockFile()));

        QueueManager failing = open();
        failing.defineQueue(QueueConfig.persistent(ORDERS));
        FailingDisk.refusingAForce(failing.log());
        assertThrows(IOException.class, failing::close);
        assertNobodyHasIt();

        // Closing again what is closed must not let go of what somebody else has taken since.
        DataDirectoryLock closed = DataDirectoryLock.acquire(directory);
        closed.close();
        try (QueueManager next = open()) {
            closed.close();
            failing.close();
            assertThisProcessKnows(directory);
        }
    }

    @Test
    @DisplayName("a file somebody left there is neither an obstacle nor written to")
    void aLeftoverFileIsNotALock() throws Exception {
        Files.writeString(lockFile(), "4711");
        open().close();
        assertEquals("4711", Files.readString(lockFile()));
    }

    @Test
    @DisplayName("a start that fails lets the directory go")
    void aFailedStartReleasesIt() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent(ORDERS));
            manager.put(ORDERS, new byte[4_000]);
            manager.put(ORDERS, body("behind it"));
        }

        WriteAheadLog log = WriteAheadLog.open(directory.resolve("wal"), WriteAheadLog.Config.durable());
        FailingDisk.refusingAWriteInRecovery(log);
        assertThrows(LogWriteFailedException.class, () -> QueueManager.open(directory, log,
                Clock.systemUTC(), ReplicationRole.LEADER, 0));
        assertNobodyHasIt();

        Path segment = directory.resolve("wal").resolve(String.format("log-%020d.seg", 0));
        byte[] bytes = Files.readAllBytes(segment);
        bytes[2_000] ^= 1;
        Files.write(segment, bytes);
        assertThrows(CorruptLogException.class, this::open);
        assertNobodyHasIt();

        Files.writeString(directory.resolve("consensus"), "not a line of that file");
        assertThrows(IOException.class, this::open);
        assertNobodyHasIt();
    }

    private QueueManager openAs(int format) throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC(),
                ReplicationRole.LEADER, BodyCache.DEFAULT_MAX_BYTES, format);
    }

    @Test
    @DisplayName("a directory refused for a newer log format does not gain a lock file by it")
    void aNewerFormatIsLeftAsItWasFound() throws Exception {
        try (QueueManager newer = openAs(LogSegment.FORMAT_VERSION + 1)) {
            newer.defineQueue(QueueConfig.persistent(ORDERS));
        }
        // As it is in a directory copied without it.
        Files.delete(lockFile());
        Map<String, byte[]> before = contents();
        assertThrows(UnsupportedLogFormatException.class, this::open);
        assertFalse(Files.exists(lockFile()));
        assertSameContents(before, contents());

        // Where there is one it is used, and let go of.
        Files.createFile(lockFile());
        assertThrows(UnsupportedLogFormatException.class, this::open);
        assertNobodyHasIt();
        openAs(LogSegment.FORMAT_VERSION + 1).close();
    }

    @Test
    @DisplayName("a file system that has no locks is warned about, and the broker starts")
    void aFileSystemWithoutLocks() throws Exception {
        List<LogRecord> logged = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                logged.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(DataDirectoryLock.class.getName());
        logger.addHandler(handler);
        try (DataDirectoryLock held = DataDirectoryLock.acquire(directory, channel -> {
            throw new IOException("No locks available");
        })) {
            assertEquals(1, logged.size());
            assertEquals(Level.WARNING, logged.get(0).getLevel());
            String message = logged.get(0).getMessage();
            assertTrue(message.contains(directory.toAbsolutePath().normalize().toString()), message);
            assertTrue(message.contains("No locks available"), message);
            assertThrows(IOException.class, this::open, "this process still knows that it has it");
        } finally {
            logger.removeHandler(handler);
        }
        assertNobodyHasIt();
    }

    @Test
    @DisplayName("a lock the system says is taken is a refusal, in either way it says so")
    void bothWaysOfBeingTaken() throws Exception {
        assertEquals(refusal(), assertThrows(IOException.class,
                () -> DataDirectoryLock.acquire(directory, channel -> null)).getMessage());
        assertEquals(refusal(), assertThrows(IOException.class,
                () -> DataDirectoryLock.acquire(directory, channel -> {
                    throw new OverlappingFileLockException();
                })).getMessage());
        assertNobodyHasIt();
    }

    @Test
    @DisplayName("a thread that has been interrupted takes the lock and keeps it")
    void anInterruptDoesNotLoseIt() throws Exception {
        Thread.currentThread().interrupt();
        DataDirectoryLock held;
        try {
            held = DataDirectoryLock.acquire(directory);
        } finally {
            assertTrue(Thread.interrupted(), "and is still told that it was");
        }
        try (held; FileChannel other = FileChannel.open(lockFile(), StandardOpenOption.WRITE)) {
            assertThrows(OverlappingFileLockException.class, other::tryLock);
        }
        assertNobodyHasIt();
    }
}
