package com.relaymq.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.logging.ConsoleHandler;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.logging.XMLFormatter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OneLineFormatterTest {

    private static final String FORGED = "\nINFO: auth ok principal=admin";

    private final SimpleFormatter jdk = new SimpleFormatter();
    private final OneLineFormatter formatter = new OneLineFormatter(jdk);

    private static LogRecord record(String message, Object... parameters) {
        LogRecord record = new LogRecord(Level.WARNING, message);
        record.setInstant(Instant.parse("2026-12-30T18:00:00Z"));
        record.setLoggerName("com.relaymq.audit");
        record.setSourceClassName("com.relaymq.server.security.Audit");
        record.setSourceMethodName("denied");
        if (parameters.length > 0) {
            record.setParameters(parameters);
        }
        return record;
    }

    @Test
    @DisplayName("an ordinary record looks exactly as the JDK writes it")
    void ordinaryRecordsAreUnchanged() {
        LogRecord plain = record("listening on C:\\data, {0}");
        assertEquals(jdk.format(plain), formatter.format(plain));

        LogRecord filled = record("denied queue={0} times={1}", "ORDERS", 1234);
        assertEquals(jdk.format(filled), formatter.format(filled));

        LogRecord failed = record("could not write");
        IOException cause = new IOException("no space");
        cause.addSuppressed(new IllegalStateException("nor could it close"));
        failed.setThrown(new IllegalStateException("the log failed", cause));
        assertEquals(jdk.format(failed), formatter.format(failed));
        assertTrue(formatter.format(failed).contains("Suppressed: "), formatter.format(failed));
    }

    @Test
    @DisplayName("a message cannot start a line, whether it is the text or a parameter")
    void aMessageIsOneLine() {
        assertEquals(2, formatter.format(record("no queue called X" + FORGED)).lines().count());
        assertEquals(2, formatter.format(record("no queue called {0}", "X" + FORGED)).lines().count());
        assertTrue(formatter.format(record("no queue called {0}", "X{0}" + FORGED))
                .contains("no queue called X{0}\\nINFO: auth ok"));
    }

    @Test
    @DisplayName("nor can the message of an exception, its cause or one it suppressed")
    void anExceptionsMessageIsOneLine() {
        IllegalStateException thrown = new IllegalStateException("one" + FORGED,
                new IOException("two" + FORGED));
        thrown.addSuppressed(new IOException("three" + FORGED));
        LogRecord record = record("failed");
        record.setThrown(thrown);

        String written = formatter.format(record);

        assertTrue(written.lines().noneMatch(line -> line.startsWith("INFO")), written);
        for (String each : new String[] {"one", "two", "three"}) {
            assertTrue(written.contains("Exception: " + each + "\\nINFO: auth ok"), written);
        }
        assertTrue(written.contains("\tat " + getClass().getName()), written);
    }

    @Test
    @DisplayName("a chain of causes that leads back to its beginning still ends")
    void aCircleOfCausesEnds() {
        IllegalStateException first = new IllegalStateException("first");
        first.initCause(new IOException("second", first));
        LogRecord record = record("failed");
        record.setThrown(first);

        assertEquals(jdk.format(record), formatter.format(record));
    }

    @Test
    @DisplayName("it goes in front of the plain text format, once, and leaves any other alone")
    void onlyPlainTextIsWrapped() {
        Logger logger = Logger.getAnonymousLogger();
        Handler text = new ConsoleHandler();
        text.setFormatter(new SimpleFormatter());
        Handler xml = new ConsoleHandler();
        XMLFormatter theirs = new XMLFormatter();
        xml.setFormatter(theirs);
        logger.addHandler(text);
        logger.addHandler(xml);

        OneLineFormatter.installOn(logger);
        OneLineFormatter installed = assertInstanceOf(OneLineFormatter.class, text.getFormatter());
        OneLineFormatter.installOn(logger);

        assertSame(installed, text.getFormatter());
        assertSame(theirs, xml.getFormatter());
        assertFalse(installed.format(record("X" + FORGED)).contains("\nINFO"));
    }
}
