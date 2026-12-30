package com.relaymq.server.amqp;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs of delivery ids, next to a plain set of the same ones. */
class IdRangesTest {

    private static TreeSet<Long> idsIn(IdRanges ranges) {
        TreeSet<Long> ids = new TreeSet<>();
        long before = Long.MIN_VALUE;
        for (var run : ranges.runs()) {
            assertTrue(run.getKey() <= run.getValue(), "a run has something in it");
            assertTrue(run.getKey() > before, "and does not meet the one before it: " + ranges);
            before = run.getValue() + 1;
            for (long id = run.getKey(); id <= run.getValue(); id++) {
                ids.add(id);
            }
        }
        return ids;
    }

    @Test
    @DisplayName("holds what was added, however it came, and gives up what is taken")
    void besideASet() {
        Random random = new Random(20261230);
        for (int round = 0; round < 200; round++) {
            IdRanges ranges = new IdRanges();
            TreeSet<Long> plain = new TreeSet<>();
            for (int step = 0; step < 60; step++) {
                long first = random.nextInt(40);
                long last = first + random.nextInt(8) - 1;
                if (random.nextInt(3) > 0 && last >= first) {
                    ranges.add(first, last);
                    for (long id = first; id <= last; id++) {
                        plain.add(id);
                    }
                } else {
                    var within = last < first ? new TreeSet<Long>()
                            : new TreeSet<>(plain.subSet(first, true, last, true));
                    assertEquals(within, idsIn(ranges.takeWithin(first, last)));
                    plain.removeAll(within);
                }
                assertEquals(plain, idsIn(ranges));
                assertEquals(plain.isEmpty(), ranges.isEmpty());
            }
        }
    }

    @Test
    @DisplayName("a consumer's whole prefetch is one run, and so is all there is of four thousand million")
    void oneRun() {
        IdRanges ranges = new IdRanges();
        for (long id = 0; id < 100_000; id++) {
            ranges.add(id, id);
        }
        assertEquals("{0=99999}", ranges.toString());
        assertEquals("{0=99999}", ranges.takeWithin(0, 0xFFFFFFFFL).toString());
        assertTrue(ranges.isEmpty());
    }
}
