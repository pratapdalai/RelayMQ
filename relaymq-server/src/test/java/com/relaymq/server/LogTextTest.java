package com.relaymq.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** What a caller chose, on its way into a line the broker wrote. */
class LogTextTest {

    @ParameterizedTest
    @ValueSource(strings = {"warehouse", "ORDERS.EU", "RelayMQ.SUB.eu-orders", "o'brien", "CN=warehouse",
            "DOMAIN\\warehouse", "someone@example.com", "caf\u00e9", "\u6ce8\u6587", "\ud83d\udce6",
            "warehouse(2)"})
    @DisplayName("an ordinary name is written as it is")
    void ordinaryNamesAreLeftAlone(String name) {
        assertEquals(name, LogText.value(name));
        assertEquals(name, LogText.text(name));
    }

    @Test
    @DisplayName("nothing that ends a line, moves the cursor or turns the text round is printed")
    void nothingButMarksIsPrinted() {
        assertEquals("a\\nb\\r\\tc", LogText.text("a\nb\r\tc"));
        assertEquals("\\u0000\\u000b\\u000c\\u001b[2K\\u007f", LogText.text("\0\u000b\f\u001b[2K\u007f"));
        assertEquals("\\u0085\\u009b\\u2028\\u2029", LogText.text("\u0085\u009b\u2028\u2029"));
        assertEquals("\\u202e\\u200b\\ufeff", LogText.text("\u202e\u200b\ufeff"));
        assertEquals("\\ud83d.\\udce6", LogText.text("\ud83d.\udce6"), "halves of a character");
        assertEquals("\\udb40\\udc41", LogText.text("\udb40\udc41"), "an invisible letter A");
        assertEquals("\\u0378", LogText.text("\u0378"), "not a character yet");
        assertNull(LogText.text(null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"\u2800", "\u034f", "\u115f", "\u1160", "\u3164", "\uffa0", "\u17b4",
            "\u17b5", "\u180b", "\u180f", "\ufe00", "\ufe0f", "\udb40\udd00", "\udb40\uddef"})
    @DisplayName("nor is a letter or a symbol that shows as a gap or as nothing")
    void aGapIsNotALetter(String gap) {
        StringBuilder escaped = new StringBuilder();
        gap.chars().forEach(unit -> escaped.append(String.format("\\u%04x", unit)));
        assertEquals("\"ops" + escaped + "failures=1\"", LogText.value("ops" + gap + "failures=1"));
    }

    @Test
    @DisplayName("a value that could be taken for more than one field is quoted")
    void aValueIsOneField() {
        assertEquals("\"admin roles=[admin]\"", LogText.value("admin roles=[admin]"));
        assertEquals("\"admin\u00a0x\"", LogText.value("admin\u00a0x"), "a space of another kind");
        assertEquals("\"a\\\" b=\\\"c\"", LogText.value("a\" b=\"c"));
        assertEquals("\"\\\"a\\\"\"", LogText.value("\"a\""));
        assertEquals("\"\"", LogText.value(""));
    }

    @Test
    @DisplayName("a name with a line break is told from a name with a backslash and an n")
    void anEscapeMeansOneThing() {
        assertEquals("\"a\\nb\"", LogText.value("a\nb"));
        assertEquals("a\\nb", LogText.value("a\\nb"));
        assertEquals("\"a\\\\n b\"", LogText.value("a\\n b"));
    }

    @Test
    @DisplayName("nobody can be called what the broker writes for nobody")
    void theBrokersOwnWordsAreItsOwn() {
        assertEquals("(none)", LogText.value(null));
        assertEquals("\"(none)\"", LogText.value("(none)"));
        assertEquals("\"(any)\"", LogText.value("(any)"));
    }

    @Test
    @DisplayName("free text keeps its spaces, quotes and backslashes")
    void freeTextIsStillReadable() {
        assertEquals("no \"such\" file: C:\\data\\new",
                LogText.text("no \"such\" file: C:\\data\\new"));
    }
}
