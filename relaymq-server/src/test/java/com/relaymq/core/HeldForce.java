package com.relaymq.core;

import com.relaymq.core.wal.HeldDisk;

/** Holds up a broker's next force, for a test that has only the broker; see {@link HeldDisk}. */
public final class HeldForce {

    private HeldForce() {
    }

    public static HeldDisk of(QueueManager manager) {
        return HeldDisk.under(manager.log());
    }
}
