package com.relaymq.server.amqp;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A set of delivery ids, kept as the runs they come in.
 *
 * <p>Deliveries are numbered one after another, so what happens to a consumer's prefetch happens to a
 * run of them, however long.
 */
final class IdRanges {

    /** The last id of each run by its first. No two overlap or meet. */
    private final TreeMap<Long, Long> runs = new TreeMap<>();

    void add(long first, long last) {
        Map.Entry<Long, Long> before = runs.floorEntry(first);
        if (before != null && before.getValue() >= first - 1) {
            first = before.getKey();
            last = Math.max(last, before.getValue());
        }
        for (var next = runs.ceilingEntry(first); next != null && next.getKey() <= last + 1;
             next = runs.ceilingEntry(first)) {
            last = Math.max(last, next.getValue());
            runs.remove(next.getKey());
        }
        runs.put(first, last);
    }

    /** Takes out the ones between these two, both included, and returns them. */
    IdRanges takeWithin(long first, long last) {
        IdRanges taken = new IdRanges();
        Long start = runs.floorKey(first);
        List<Map.Entry<Long, Long>> touched = last < first ? List.of()
                : new ArrayList<>(runs.subMap(start == null ? first : start, true, last, true)
                        .entrySet());
        for (Map.Entry<Long, Long> run : touched) {
            long from = run.getKey();
            long to = run.getValue();
            if (to < first) {
                continue;
            }
            runs.remove(from);
            if (from < first) {
                runs.put(from, first - 1);
            }
            if (to > last) {
                runs.put(last + 1, to);
            }
            taken.runs.put(Math.max(from, first), Math.min(to, last));
        }
        return taken;
    }

    boolean isEmpty() {
        return runs.isEmpty();
    }

    /** The runs in order, each as its first id and its last. */
    List<Map.Entry<Long, Long>> runs() {
        return List.copyOf(runs.entrySet());
    }

    @Override
    public String toString() {
        return runs.toString();
    }
}
