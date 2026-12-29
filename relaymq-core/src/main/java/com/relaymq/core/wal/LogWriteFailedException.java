package com.relaymq.core.wal;

import java.io.IOException;

/**
 * Thrown by a start that got as far as writing to the log, and was refused.
 *
 * <p>Apart from {@link CorruptLogException} and {@link UnsupportedLogFormatException}, which are
 * about what the log holds and go on being true however often the broker is started. This is about
 * the disk at one moment, and the next start may find it working.
 */
public class LogWriteFailedException extends IOException {

    public LogWriteFailedException(Throwable cause) {
        super("a write to the log failed: " + cause.getMessage(), cause);
    }
}
