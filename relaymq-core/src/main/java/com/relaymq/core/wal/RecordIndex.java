package com.relaymq.core.wal;

import java.util.Arrays;

/**
 * Where some of a segment's records begin, so that finding one does not start at the first.
 *
 * <p>A sequence number says how many records come before a record and not how many bytes, so the only
 * way to find one in the file is to count frames from somewhere. This keeps a somewhere every
 * {@link #SPACING} bytes, which makes the count one read of that much at most, however long the
 * segment. It costs sixteen bytes of heap for each of them: 256 KiB for a gigabyte of log.
 *
 * <p>In memory only, and noted as records are appended and as recovery replays them, both of which
 * know the answer already. Nothing about it is written down, so there is no second file to disagree
 * with the log, and a log written by a build that had none of this needs nothing done to it.
 *
 * <p>It has to be right, not nearly right. A replica files what it is sent under the sequence it
 * asked for, and a frame read from the wrong place is a perfectly good frame. So an entry is made
 * only by whoever has just numbered that record, and a segment that is cut short gets a new index
 * from its own replay in place of an edited one.
 *
 * <p>Not thread safe: {@link WriteAheadLog} keeps it under its monitor.
 */
final class RecordIndex {

    /** At least this many bytes lie between two entries, and one record more at most. */
    static final int SPACING = 64 * 1024;

    private long[] sequences = new long[4];
    private long[] offsets = new long[4];
    private int size;

    /** Where a record is: its number, and the offset of its frame. */
    record Position(long sequence, long offset) {
    }

    /** Notes a record, or does not if the last entry is near enough. Called in log order. */
    void note(long sequence, long offset) {
        if (size > 0 && offset - offsets[size - 1] < SPACING) {
            return;
        }
        if (size == sequences.length) {
            sequences = Arrays.copyOf(sequences, size * 2);
            offsets = Arrays.copyOf(offsets, size * 2);
        }
        sequences[size] = sequence;
        offsets[size] = offset;
        size++;
    }

    /** The last entry at or before {@code sequence}, or null when there is none. */
    Position atOrBefore(long sequence) {
        int found = Arrays.binarySearch(sequences, 0, size, sequence);
        int entry = found >= 0 ? found : -found - 2;
        return entry < 0 ? null : new Position(sequences[entry], offsets[entry]);
    }

    int size() {
        return size;
    }
}
