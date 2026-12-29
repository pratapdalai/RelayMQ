package com.relaymq.protocol;

import java.util.OptionalInt;

/**
 * The protocol versions one end of a connection speaks: every one from the oldest to the newest.
 *
 * <p>A range and not a list, because a build that speaks two versions and not the one between them
 * has a gap nobody would choose, and two numbers are all a peer has to be told.
 *
 * @param oldest the oldest version this end still speaks
 * @param newest the newest it knows, and the one it would rather use
 */
public record VersionRange(int oldest, int newest) {

    /** Every version this build speaks, which is what it offers when it connects. */
    public static final VersionRange SPOKEN =
            new VersionRange(Protocol.OLDEST_VERSION, Protocol.VERSION);

    public VersionRange {
        if (newest < oldest) {
            throw new IllegalArgumentException("a range of versions cannot end at " + newest
                    + ", before it begins at " + oldest);
        }
    }

    /** One version and no other, which is all that a 0.1.x broker or client speaks. */
    public static VersionRange only(int version) {
        return new VersionRange(version, version);
    }

    public boolean includes(int version) {
        return version >= oldest && version <= newest;
    }

    /**
     * The version two ends should use: the newest that both speak, or nothing if there is none.
     *
     * <p>Either end can work this out from the two ranges and gets the same answer, which is what
     * lets a broker's decoder know the version of the frame behind a handshake without waiting for
     * anybody to tell it.
     */
    public OptionalInt agreeWith(VersionRange peer) {
        int version = Math.min(newest, peer.newest);
        return includes(version) && peer.includes(version)
                ? OptionalInt.of(version)
                : OptionalInt.empty();
    }

    /** {@code version 12}, or {@code versions 12 to 13}: written to be read in a message. */
    @Override
    public String toString() {
        return oldest == newest ? "version " + newest : "versions " + oldest + " to " + newest;
    }
}
