package com.relaymq.core;

import com.relaymq.core.queue.BodyCache;
import com.relaymq.core.wal.LogSegment;
import com.relaymq.core.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;

/**
 * Opens a data directory as a release that writes a later log format would.
 *
 * <p>There is no such release yet, and what brokers do about one is only testable by having one. The
 * records are the same; it is the number that differs, and the number is all a broker has to go by.
 */
public final class LaterLogFormat {

    public static final int FORMAT = LogSegment.FORMAT_VERSION + 1;

    private LaterLogFormat() {
    }

    public static QueueManager open(Path directory, ReplicationRole role) throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC(), role,
                BodyCache.DEFAULT_MAX_BYTES, FORMAT);
    }
}
