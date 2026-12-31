package com.relaymq.core;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Keeps a second broker out of a data directory that one is already using.
 *
 * <p>Opening a directory is not reading it. Recovery cuts off a torn final frame and writes the last
 * segment again, and both happen before a broker binds a port: a second one started by mistake on
 * the same directory would be refused its port only after it had taken what the first was part-way
 * through writing for a frame that a crash tore. So this is taken before the log or the consensus
 * file is read, and held until both are done with.
 *
 * <h2>The lock is the operating system's, not the file</h2>
 *
 * <p>The file named {@value #FILE_NAME} says nothing by being there. What counts is the lock a
 * running process has on it, which the system lets go of however that process ends, so a broker that
 * was killed leaves a file and no obstacle. For the same reason the file is never deleted. Between
 * one broker's delete and another's create, two could each hold a lock, on two files of the same name.
 *
 * <p>It is empty and not part of the log format: no release reads anything from it, one that has
 * never heard of it opens the directory as it always did, and
 * {@link com.relaymq.core.wal.LogSegment#FORMAT_VERSION} was not raised for it. That also means that
 * a release from before it takes no lock, and is neither kept out nor keeps anybody out.
 *
 * <h2>What must not be done to the channel</h2>
 *
 * <p>Nothing, once it is open. A {@link FileChannel} closes itself if a thread is interrupted while
 * reading, writing, forcing or waiting for a lock through it, and the lock would go with it and nobody
 * be told. {@code tryLock} does not wait, and is the only thing asked of it.
 */
final class DataDirectoryLock implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(DataDirectoryLock.class.getName());

    static final String FILE_NAME = "lock";

    /**
     * The byte that is locked, which is far past the end of an empty file.
     *
     * <p>On Windows a locked range cannot be read by anybody else, and with the whole file locked
     * copying the data directory of a running broker stops at this file. Locking a byte that is not
     * there excludes another broker as well, and nobody reading.
     */
    private static final long LOCKED_BYTE = 1L << 30;

    /**
     * Begins the name of the system property that says this process holds a directory, which is asked
     * for before the file is opened. The rest is {@link #nameOf}.
     *
     * <p>The system's lock belongs to the process, and on Linux closing <em>any</em> channel on the
     * file gives it up. A second attempt from here that opened the file, was refused and closed it
     * again would leave the first broker holding nothing.
     *
     * <p>Among the system properties because those are the process's too. A static field belongs to a
     * class loader, and two applications in one container that each bring this class have one each.
     */
    private static final String HELD = DataDirectoryLock.class.getName() + ".held.";

    /** How the lock is asked for. Replaced only by a test, to be a file system that has none. */
    @FunctionalInterface
    interface Locking {

        Locking REAL = channel -> channel.tryLock(LOCKED_BYTE, 1, false);

        /** @return the lock, or null if another process has it */
        FileLock tryLock(FileChannel channel) throws IOException;
    }

    private final Path directory;
    private final String held;
    private final String path;
    private final FileChannel channel;
    private boolean released;

    private DataDirectoryLock(Path directory, String held, String path, FileChannel channel) {
        this.directory = directory;
        this.held = held;
        this.path = path;
        this.channel = channel;
    }

    /**
     * Takes the lock on a directory, which must exist.
     *
     * <p>Where the file system has no locks to give, that is logged and the broker starts without
     * one. It is no worse off than before there was a lock, and refusing would stop a broker that
     * has always run there.
     *
     * @throws IOException if another broker has it, or the file cannot be opened
     */
    static DataDirectoryLock acquire(Path directory) throws IOException {
        return acquire(directory, Locking.REAL);
    }

    static DataDirectoryLock acquire(Path directory, Locking locking) throws IOException {
        String held = HELD + nameOf(directory);
        String path = directory.toAbsolutePath().toString();
        if (!hold(held, path)) {
            throw inUse(directory);
        }
        FileChannel channel = null;
        boolean acquired = false;
        try {
            channel = FileChannel.open(directory.resolve(FILE_NAME),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            if (!tryLock(channel, directory, locking)) {
                throw inUse(directory);
            }
            acquired = true;
            return new DataDirectoryLock(directory, held, path, channel);
        } finally {
            if (!acquired) {
                try {
                    if (channel != null) {
                        channel.close();
                    }
                } finally {
                    System.getProperties().remove(held, path);
                }
            }
        }
    }

    /**
     * Has this process hold a directory, unless it does already.
     *
     * <p>A file system gives the number of a directory that was deleted to one made later, and a broker
     * that nobody closed never says that it is done with the first. So a name whose path leads nowhere
     * any more is free, and what is let go of is only ever the name together with its own path.
     */
    private static boolean hold(String held, String path) {
        Properties process = System.getProperties();
        String holder = (String) process.putIfAbsent(held, path);
        return holder == null
                || Files.notExists(Path.of(holder)) && process.replace(held, holder, path);
    }

    /**
     * One name for a directory, by whichever path it was reached.
     *
     * <p>That is the file system's own number for it where there is one, which a symbolic link and a
     * second mount both lead to. Windows has none to give, and there it is the path. A second path to
     * the same directory is then a name nobody holds, and nothing is lost by it: what closing a
     * channel gives up on Windows is that channel's lock alone, so the system may be asked.
     *
     * <p>Not {@link Path#toRealPath}, which on Windows lists every directory on the way down. A broker
     * may have been given rights to its own directory and to none above it.
     */
    private static String nameOf(Path directory) throws IOException {
        Object number = Files.readAttributes(directory, BasicFileAttributes.class).fileKey();
        return number != null ? number.toString() : pathOf(directory);
    }

    private static String pathOf(Path directory) {
        return directory.toAbsolutePath().normalize().toString();
    }

    /** Whether this process may go on: it has the lock, or there is no such thing here. */
    private static boolean tryLock(FileChannel channel, Path directory, Locking locking) {
        try {
            return locking.tryLock(channel) != null;
        } catch (OverlappingFileLockException e) {
            return false; // This process has it, by another path on Windows; see nameOf.
        } catch (IOException | UnsupportedOperationException e) {
            LOG.log(Level.WARNING, e, () -> "the file system holding the data directory "
                    + pathOf(directory) + " cannot lock a file (" + e.getMessage()
                    + "), so nothing will stop a second broker from being started on it");
            return true;
        }
    }

    private static IOException inUse(Path directory) {
        return new IOException("another broker is using the data directory " + pathOf(directory));
    }

    /**
     * Lets another broker have the directory, and leaves the file where it is.
     *
     * <p>To be called when nothing more will be written there. Throws nothing, since whoever is
     * calling is closing or already failing, and has more to say than this does.
     */
    @Override
    public synchronized void close() {
        if (released) {
            return;
        }
        released = true;
        try {
            channel.close();
        } catch (IOException e) {
            LOG.log(Level.WARNING, e, () -> "could not close " + directory.resolve(FILE_NAME));
        } finally {
            System.getProperties().remove(held, path);
        }
    }
}
