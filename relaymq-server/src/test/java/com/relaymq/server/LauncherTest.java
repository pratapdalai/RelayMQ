package com.relaymq.server;

import com.relaymq.core.queue.BodyCache;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The command line is configuration, and a flag that silently takes the wrong value misconfigures a
 * broker in production rather than failing in a build. These are the two flags that take a number
 * with a unit attached, which is where that goes wrong.
 */
class LauncherTest {

    @Test
    @DisplayName("--body-cache is read as megabytes")
    void bodyCacheIsMegabytes() {
        assertEquals(64L * 1024 * 1024, Launcher.parseBodyCacheBytes("64"));
        assertEquals(512L * 1024 * 1024, Launcher.parseBodyCacheBytes("512"),
                "a cache larger than the default must not overflow an int on the way in");
        assertEquals(BodyCache.DEFAULT_MAX_BYTES, Launcher.parseBodyCacheBytes("64"),
                "the documented default and the flag must mean the same thing");
    }

    @Test
    @DisplayName("--body-cache 0 is a legal choice, not an error")
    void aZeroBodyCacheIsAllowed() {
        // Zero is the one setting that proves the cache is not load-bearing. Refusing it would
        // imply the broker needs it.
        assertEquals(0L, Launcher.parseBodyCacheBytes("0"));
    }

    @Test
    @DisplayName("--body-cache refuses what it cannot honour")
    void aNegativeBodyCacheIsRefused() {
        IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseBodyCacheBytes("-1"));
        assertTrue(negative.getMessage().contains("--body-cache"),
                "the message must name the flag the operator typed: " + negative.getMessage());

        IllegalArgumentException words = assertThrows(IllegalArgumentException.class,
                () -> Launcher.parseBodyCacheBytes("64MB"));
        assertTrue(words.getMessage().contains("64MB"),
                "the message must quote back what was typed: " + words.getMessage());
    }

    @Test
    @DisplayName("--prune-period takes minutes, and 'off' rather than a zero")
    void prunePeriodIsMinutes() {
        assertEquals(Duration.ofMinutes(60), Launcher.parsePrunePeriod("60"));
        assertEquals(Duration.ZERO, Launcher.parsePrunePeriod("off"));
        assertEquals(Duration.ZERO, Launcher.parsePrunePeriod("OFF"),
                "an operator should not have to guess the case");
        // Zero is refused on purpose where it is accepted for --body-cache: switching pruning off
        // unbounds the data directory, so it has to be spelled.
        assertThrows(IllegalArgumentException.class, () -> Launcher.parsePrunePeriod("0"));
        assertThrows(IllegalArgumentException.class, () -> Launcher.parsePrunePeriod("-5"));
        assertThrows(IllegalArgumentException.class, () -> Launcher.parsePrunePeriod("hourly"));
    }
}
