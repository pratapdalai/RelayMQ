package com.relaymq.protocol;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** What two ends settle on, worked out here by trying every version one at a time. */
class VersionRangeTest {

    @Test
    @DisplayName("two ends agree on the newest version both speak, whichever of them works it out")
    void agreesOnTheNewestInCommon() {
        for (int a = 11; a <= 15; a++) {
            for (int b = a; b <= 15; b++) {
                for (int c = 11; c <= 15; c++) {
                    for (int d = c; d <= 15; d++) {
                        OptionalInt newest = OptionalInt.empty();
                        for (int version = 11; version <= 15; version++) {
                            if (version >= a && version <= b && version >= c && version <= d) {
                                newest = OptionalInt.of(version);
                            }
                        }
                        VersionRange one = new VersionRange(a, b);
                        VersionRange other = new VersionRange(c, d);
                        assertEquals(newest, one.agreeWith(other), one + " with " + other);
                        assertEquals(newest, other.agreeWith(one), other + " with " + one);
                    }
                }
            }
        }
    }

    @Test
    @DisplayName("a range reads as a sentence would put it, and cannot run backwards")
    void readsPlainly() {
        assertEquals("version 12", VersionRange.only(12).toString());
        assertEquals("versions 12 to 13", new VersionRange(12, 13).toString());
        assertThrows(IllegalArgumentException.class, () -> new VersionRange(13, 12));
    }
}
