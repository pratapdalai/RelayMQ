package com.infymq.core;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;

/**
 * The small amount of state a broker must remember that is <em>not</em> in its log.
 *
 * <h2>Why this file exists at all</h2>
 *
 * <p>Everything else about a broker is derivable from its log, which is the point of the log. Two
 * things are not.
 *
 * <p>The first is <b>who this broker has voted for</b>. A vote is a promise not to vote for anybody
 * else in that epoch, and the promise has to outlive a crash: a broker that voted for A in epoch 7,
 * restarted, forgot, and then voted for B in epoch 7 would have let two candidates each collect a
 * majority. Two leaders in one epoch is the failure every other guarantee here rests on not
 * happening. A vote is never replicated, so it cannot live in the log.
 *
 * <p>The second is the <b>epoch floor</b>: the epoch covering the oldest record the log still holds.
 * Pruning deletes whole segments, and with them the {@code EpochBegin} records that said which epoch
 * the surviving records were written in. Without the floor, a broker that restarts after a prune
 * cannot say what epoch its oldest records belong to, and the log-agreement check between a leader
 * and a replica is exactly a question about that epoch. This is the same quantity Raft carries in a
 * snapshot as {@code lastIncludedTerm}, and it is needed here for the same reason.
 *
 * <h2>Written whole, moved into place</h2>
 *
 * <p>A few lines of {@code key=value}, written to a temporary file, forced, and moved over the real
 * one. A torn write to this file would be worse than a torn write to the log: the log's framing can
 * tell a half-written record from a whole one, and this cannot. Moving a complete file into place
 * means a reader sees the old contents or the new ones.
 */
public final class ConsensusState {

    /** Returned for a broker that has never voted. */
    public static final String NOBODY = "";

    private static final String FILE_NAME = "consensus";
    private static final String TEMP_NAME = "consensus.tmp";

    private final Path directory;
    private final Path file;

    private long epoch;
    private String votedFor = NOBODY;
    private long epochFloorSequence;
    private long epochFloorEpoch;

    private ConsensusState(Path directory) {
        this.directory = directory;
        this.file = directory.resolve(FILE_NAME);
    }

    /**
     * Reads the state, or starts a fresh one if there is no file.
     *
     * <p>A missing file is a broker that has never voted and never pruned, which is every broker on
     * its first start. An unreadable one is not treated that way: starting fresh would discard a vote
     * this broker has already given, so it is refused.
     */
    public static ConsensusState open(Path directory) throws IOException {
        ConsensusState state = new ConsensusState(directory);
        if (!Files.exists(state.file)) {
            return state;
        }
        Map<String, String> values = new HashMap<>();
        for (String line : Files.readAllLines(state.file, StandardCharsets.UTF_8)) {
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            int equals = trimmed.indexOf('=');
            if (equals < 1) {
                throw new IOException(state.file + " is not readable: '" + line
                        + "' is not key=value. This file holds a vote that must not be forgotten, "
                        + "so it is refused rather than started afresh.");
            }
            values.put(trimmed.substring(0, equals), trimmed.substring(equals + 1));
        }
        state.epoch = parse(values, "epoch", state.file);
        state.votedFor = values.getOrDefault("votedFor", NOBODY);
        state.epochFloorSequence = parse(values, "epochFloorSequence", state.file);
        state.epochFloorEpoch = parse(values, "epochFloorEpoch", state.file);
        return state;
    }

    private static long parse(Map<String, String> values, String key, Path file) throws IOException {
        String value = values.get(key);
        if (value == null) {
            return 0;
        }
        try {
            return Long.parseLong(value.strip());
        } catch (NumberFormatException e) {
            throw new IOException(file + " is not readable: " + key + " is '" + value
                    + "', which is not a number");
        }
    }

    public long epoch() {
        return epoch;
    }

    public String votedFor() {
        return votedFor;
    }

    public long epochFloorSequence() {
        return epochFloorSequence;
    }

    public long epochFloorEpoch() {
        return epochFloorEpoch;
    }

    /**
     * Records this broker's vote, durably, before it is given.
     *
     * <p>Called before the answer goes out, never after. A vote that is sent and then lost in a crash
     * is a vote this broker will give again to somebody else.
     */
    public synchronized void recordVote(long epoch, String votedFor) throws IOException {
        if (epoch < this.epoch) {
            throw new IllegalArgumentException("cannot record a vote in epoch " + epoch
                    + " having already reached epoch " + this.epoch);
        }
        this.epoch = epoch;
        this.votedFor = votedFor == null ? NOBODY : votedFor;
        write();
    }

    /**
     * Moves to a later epoch, forgetting any vote given in an earlier one.
     *
     * <p>A vote binds its epoch and only its epoch, so the vote is cleared here rather than kept:
     * keeping it would stop this broker voting in the new epoch for no reason.
     */
    public synchronized void advanceEpoch(long epoch) throws IOException {
        if (epoch <= this.epoch) {
            return;
        }
        this.epoch = epoch;
        this.votedFor = NOBODY;
        write();
    }

    /**
     * Records the epoch covering the oldest record the log still holds.
     *
     * <p>Written <em>before</em> the segments are deleted. The other order would leave a window in
     * which the records are gone and nothing says what epoch they were written in, and a broker that
     * crashed in that window would come back unable to answer the one question a replica asks it.
     */
    public synchronized void recordEpochFloor(long sequence, long epoch) throws IOException {
        if (sequence < epochFloorSequence) {
            return;
        }
        this.epochFloorSequence = sequence;
        this.epochFloorEpoch = epoch;
        write();
    }

    private void write() throws IOException {
        Path temp = directory.resolve(TEMP_NAME);
        String contents = """
                # INFYMQ consensus state. Not replicated; see ConsensusState.
                epoch=%d
                votedFor=%s
                epochFloorSequence=%d
                epochFloorEpoch=%d
                """.formatted(epoch, votedFor, epochFloorSequence, epochFloorEpoch);
        Files.writeString(temp, contents, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
        Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING,
                StandardCopyOption.ATOMIC_MOVE);
        // The move itself has to reach the disk, not just the file's contents: a directory entry
        // still in the page cache is a file that is not there after a power cut.
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException e) {
            // Forcing a directory is not supported everywhere, Windows included. The contents are
            // already durable; on such a platform the rename's durability is the platform's problem
            // and there is nothing further this can do about it.
        }
    }

    @Override
    public String toString() {
        return "ConsensusState[epoch=" + epoch + ", votedFor='" + votedFor
                + "', epochFloor=" + epochFloorEpoch + "@" + epochFloorSequence + "]";
    }
}
