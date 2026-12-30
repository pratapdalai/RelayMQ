package com.relaymq.server;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

/**
 * What one class writes to the log while a test is looking, as "LEVEL message".
 *
 * <p>For the few tests where the log is the behaviour: that a refusal is said, and that it is not
 * said every second.
 */
public final class LogLines extends Handler implements AutoCloseable {

    private final Logger logger;
    private final List<String> lines = new CopyOnWriteArrayList<>();
    private final SimpleFormatter format = new SimpleFormatter();

    /** @param className the class whose logger to listen to, by name, since it may not be visible */
    public LogLines(String className) {
        this.logger = Logger.getLogger(className);
        logger.addHandler(this);
    }

    /** The lines that contain every one of {@code parts}. */
    public List<String> with(String... parts) {
        return lines.stream().filter(line -> List.of(parts).stream().allMatch(line::contains)).toList();
    }

    @Override
    public void publish(LogRecord record) {
        // Filled in, since the audit log's messages are templates and a reader never sees one.
        lines.add(record.getLevel() + " " + format.formatMessage(record));
    }

    @Override
    public void flush() {
        // Nothing is held back.
    }

    @Override
    public void close() {
        logger.removeHandler(this);
    }

    @Override
    public String toString() {
        return lines.toString();
    }
}
