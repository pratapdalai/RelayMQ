package com.relaymq.server;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Formatter;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

/**
 * The JDK's own text format, with nothing in a message able to start a line.
 *
 * <p>The audit log cleans what it is given, but by default it shares a console with everything else the
 * broker logs, and a line forged through any one of those statements looks the same as one forged
 * through the audit log. Text a caller chose reaches them by many routes, exception messages among
 * them, so it is dealt with once, at the point where a message becomes lines.
 */
final class OneLineFormatter extends Formatter {

    /**
     * The loggers whose handlers are looked at. Held, because the log manager lets go of a logger that
     * nobody holds, and would build its handlers again without this.
     */
    private static final List<Logger> LOGGERS =
            List.of(Logger.getLogger(""), Logger.getLogger("com.relaymq"));

    private final Formatter format;

    OneLineFormatter(Formatter format) {
        this.format = format;
    }

    /**
     * Puts this in front of every handler that writes the JDK's plain text, an operator's own included.
     * The pattern they configured still applies. Any other formatter is left alone: XML and JSON have an
     * escaping of their own.
     */
    static void install() {
        LOGGERS.forEach(OneLineFormatter::installOn);
    }

    static void installOn(Logger logger) {
        for (Handler handler : logger.getHandlers()) {
            Formatter current = handler.getFormatter();
            if (current != null && current.getClass() == SimpleFormatter.class) {
                handler.setFormatter(new OneLineFormatter(current));
            }
        }
    }

    @Override
    public String format(LogRecord record) {
        LogRecord cleaned = new LogRecord(record.getLevel(), LogText.text(formatMessage(record)));
        cleaned.setLoggerName(record.getLoggerName());
        cleaned.setInstant(record.getInstant());
        cleaned.setLongThreadID(record.getLongThreadID());
        cleaned.setSequenceNumber(record.getSequenceNumber());
        cleaned.setSourceClassName(record.getSourceClassName());
        cleaned.setSourceMethodName(record.getSourceMethodName());
        cleaned.setThrown(Copy.of(record.getThrown(), new IdentityHashMap<>()));
        return format.format(cleaned);
    }

    /**
     * An exception that prints the same stack trace as another, with its message on one line.
     *
     * <p>A copy and not the printed trace with something done to it: once it is printed, a line of the
     * message and a line of the trace cannot be told apart.
     */
    private static final class Copy extends Throwable {

        private static final long serialVersionUID = 1L;

        private final String text;

        private Copy(Throwable original) {
            this.text = LogText.text(original.toString());
            setStackTrace(original.getStackTrace());
        }

        /** @param made what has been copied already: a chain of causes can lead back to its beginning */
        static Copy of(Throwable original, Map<Throwable, Copy> made) {
            if (original == null) {
                return null;
            }
            Copy known = made.get(original);
            if (known != null) {
                return known;
            }
            Copy copy = new Copy(original);
            made.put(original, copy);
            Copy cause = of(original.getCause(), made);
            if (cause != copy) {
                copy.initCause(cause);
            }
            for (Throwable suppressed : original.getSuppressed()) {
                copy.addSuppressed(of(suppressed, made));
            }
            return copy;
        }

        @Override
        public synchronized Throwable fillInStackTrace() {
            return this;
        }

        @Override
        public String toString() {
            return text;
        }
    }
}
