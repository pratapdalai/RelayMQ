package com.relaymq.core.wal;

import java.io.IOException;

/**
 * Thrown when a log is intact but was written in a format this build does not read.
 *
 * <p>Not a {@link CorruptLogException}, and the difference is what an operator does next. A corrupt
 * log is damaged, and the answer is a backup or a replica. A log in a format this build does not
 * read is in perfect order: it was written by a newer release than the one now trying to open it,
 * and the answer is to start that release instead. Reporting the second as the first would send
 * somebody to restore a backup of a data directory with nothing wrong with it.
 *
 * <p>Raised in two places. A segment whose header carries a version outside the range this build
 * reads is refused when the log is opened, before anything in the directory has been touched. And a
 * replica refuses a batch from its leader that holds a record it cannot read, before writing any of
 * it, which is how a broker left behind in a rolling upgrade finds out.
 */
public class UnsupportedLogFormatException extends IOException {

    public UnsupportedLogFormatException(String message) {
        super(message);
    }

    public UnsupportedLogFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
