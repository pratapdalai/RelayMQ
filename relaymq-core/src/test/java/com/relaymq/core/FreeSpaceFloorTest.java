package com.relaymq.core;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The arithmetic of the free space floor, on its own.
 *
 * <p>No disk and no queue manager: a number standing in for the store, and a clock the test moves.
 * What is being pinned is when the floor looks, what it concludes between looks, and what it does
 * when it cannot look at all -- three places where an off-by-one is a broker that either refuses
 * everything or guards nothing, and neither shows up until a disk is nearly full.
 */
class FreeSpaceFloorTest {

    private static final long ACCEPTED = FreeSpaceFloor.UNKNOWN;

    @Test
    @DisplayName("a message that would leave less than the floor is refused, one that leaves exactly the floor is not")
    void theFloorItselfIsStillRoom() {
        AtomicLong free = new AtomicLong(1_000);
        FreeSpaceFloor floor = new FreeSpaceFloor(600, free::get);

        // 1,000 free, 400 taken leaves 600, which is the floor and not below it.
        assertEquals(ACCEPTED, floor.refuses(400, 0));

        // One more byte would leave 599.
        FreeSpaceFloor again = new FreeSpaceFloor(600, free::get);
        assertEquals(1_000, again.refuses(401, 0),
                "a refusal reports the free space it was decided on");
    }

    @Test
    @DisplayName("the store is asked once and the answer kept until the interval is over")
    void oneReadingServesManyMessages() {
        AtomicInteger asked = new AtomicInteger();
        FreeSpaceFloor floor = new FreeSpaceFloor(10, () -> {
            asked.incrementAndGet();
            return 1_000_000;
        });

        for (int i = 0; i < 500; i++) {
            assertEquals(ACCEPTED, floor.refuses(1, i % FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS));
        }
        assertEquals(1, asked.get(), "asking the operating system on every put is the cost this "
                + "class exists to avoid");

        floor.refuses(1, FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS);
        assertEquals(2, asked.get(), "and once the interval is over it has to look again");
    }

    @Test
    @DisplayName("what this broker has accepted since it last looked is counted against what it saw")
    void itsOwnWritesCannotCarryItThroughTheFloor() {
        AtomicInteger asked = new AtomicInteger();
        FreeSpaceFloor floor = new FreeSpaceFloor(500, () -> {
            asked.incrementAndGet();
            // The store goes on saying 1,000: a stale reading, which is exactly what a real one
            // is for the rest of the interval however much has been written.
            return 1_000;
        });

        assertEquals(ACCEPTED, floor.refuses(300, 0));
        assertEquals(700, floor.refuses(300, 1),
                "300 already taken leaves 700, and another 300 would leave 400");
        assertEquals(ACCEPTED, floor.refuses(200, 2), "but 200 leaves exactly the floor");
        assertEquals(500, floor.refuses(1, 3));
        assertEquals(1, asked.get(), "none of that needed a second look at the disk");
    }

    @Test
    @DisplayName("a refused message is not counted as taken")
    void aRefusalSpendsNothing() {
        FreeSpaceFloor floor = new FreeSpaceFloor(500, () -> 1_000);

        assertEquals(1_000, floor.refuses(900, 0));
        assertEquals(1_000, floor.refuses(900, 1));
        assertEquals(ACCEPTED, floor.refuses(500, 2),
                "two refusals of 900 bytes must not have used up the room a 500 byte message needs");
    }

    @Test
    @DisplayName("space that comes back is noticed at the next look")
    void itRecoversWhenTheDiskDoes() {
        AtomicLong free = new AtomicLong(100);
        FreeSpaceFloor floor = new FreeSpaceFloor(500, free::get);

        assertEquals(100, floor.refuses(1, 0));

        free.set(10_000);
        assertEquals(100, floor.refuses(1, FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS - 1),
                "inside the interval it is still going by what it saw");
        assertEquals(ACCEPTED, floor.refuses(1, FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS));
        assertEquals(10_000, floor.lastSeenBytes());
    }

    @Test
    @DisplayName("a new reading forgets the bytes counted against the old one")
    void aFreshReadingStartsTheCountAgain() {
        FreeSpaceFloor floor = new FreeSpaceFloor(500, () -> 1_000);

        assertEquals(ACCEPTED, floor.refuses(500, 0));
        assertEquals(500, floor.refuses(1, 1));

        // The store still says 1,000, so those 500 bytes went somewhere that did not cost disk --
        // a segment already allocated, say. The reading is the truth; the count was an estimate.
        assertEquals(ACCEPTED, floor.refuses(500, FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS));
    }

    @Test
    @DisplayName("a store that cannot say how much is free lets the message through")
    void notKnowingIsNotRefusing() {
        AtomicLong free = new AtomicLong(-2);
        FreeSpaceFloor floor = new FreeSpaceFloor(500, () -> {
            if (free.get() == -2) {
                throw new UncheckedIOException(new IOException("no such volume"));
            }
            return free.get();
        });

        assertEquals(ACCEPTED, floor.refuses(1_000_000, 0));
        assertEquals(FreeSpaceFloor.UNKNOWN, floor.lastSeenBytes());

        // And it is enforced again as soon as the store answers.
        free.set(100);
        assertEquals(100, floor.refuses(1, FreeSpaceFloor.SAMPLE_INTERVAL_MILLIS));
    }

    @Test
    @DisplayName("a clock that goes backwards makes it look again rather than trust a reading from the future")
    void aClockSetBackIsNotAnExcuseNeverToLook() {
        AtomicLong free = new AtomicLong(10_000);
        FreeSpaceFloor floor = new FreeSpaceFloor(500, free::get);
        assertEquals(ACCEPTED, floor.refuses(1, 1_000_000));

        // Without this the next look would be a million milliseconds away, and the disk could
        // fill in the meantime with the floor still reading ten thousand free.
        free.set(100);
        assertEquals(100, floor.refuses(1, 5));
    }

    @Test
    @DisplayName("a negative reading means more than a long can hold, not less than nothing")
    void aNegativeReadingIsPlenty() {
        FreeSpaceFloor floor = new FreeSpaceFloor(500, () -> -1);

        assertEquals(ACCEPTED, floor.refuses(1_000_000, 0));
        assertEquals(Long.MAX_VALUE, floor.lastSeenBytes());
    }

    @Test
    @DisplayName("a floor of nothing is not a floor")
    void aFloorHasToBeSomething() {
        assertThrows(IllegalArgumentException.class, () -> new FreeSpaceFloor(0, () -> 1));
    }
}
