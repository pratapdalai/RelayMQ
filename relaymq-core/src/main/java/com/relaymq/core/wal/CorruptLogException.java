package com.relaymq.core.wal;

import java.io.IOException;

/**
 * Thrown when the log contains bytes that cannot be a valid record.
 *
 * <p>This is distinct from a torn tail. A process killed mid-append leaves a partial final record,
 * which is expected and is handled by truncating the log back to the last good record. This
 * exception means damage that recovery cannot reason about — a bad checksum in the middle of a
 * segment, or a field that decodes to an impossible value — and the broker refuses to start rather
 * than silently serve a queue whose contents it has guessed at.
 */
public class CorruptLogException extends IOException {

    public CorruptLogException(String message) {
        super(message);
    }

    public CorruptLogException(String message, Throwable cause) {
        super(message, cause);
    }
}
