package com.relaymq.server;

/**
 * Text somebody else chose, made fit to be part of a log line.
 *
 * <p>A user name, a queue name and a client id are whatever the caller sent, and the first of them is
 * logged before anybody has proved anything. Printed as it came, a name with a line break in it ends
 * the broker's line and begins one of the caller's own, which can say that an administrator signed in
 * from somewhere else. A log that can be written by the people it is about is not evidence of anything.
 */
public final class LogText {

    private LogText() {
    }

    /**
     * {@code text} on one line, with everything that would move the cursor, end the line or reorder it
     * written out as an escape.
     *
     * <p>For what stands at the end of a line, or is the line. A backslash is left as it is, because
     * most of them are in Windows paths, so an escape here says what cannot have happened rather than
     * exactly what was sent. {@link #value} says both.
     */
    public static String text(String text) {
        return escape(text, false);
    }

    /**
     * {@code value} as one field among several.
     *
     * <p>An ordinary name is returned as it is. One with a space in it could go on to supply the next
     * field, so it is quoted, and so is anything that had to be escaped; within quotes a quote and a
     * backslash are escaped as well. An opening parenthesis is what the broker's own {@code (none)}
     * and {@code (any)} begin with, so a name that begins with one is quoted too.
     */
    public static String value(String value) {
        if (value == null) {
            return "(none)";
        }
        boolean plain = !value.isEmpty() && value.charAt(0) != '('
                && value.codePoints().noneMatch(c -> c == '"' || isSpace(c) || isUnprintable(c));
        return plain ? value : '"' + escape(value, true) + '"';
    }

    private static String escape(String text, boolean quoted) {
        if (text == null || text.codePoints().noneMatch(
                c -> isUnprintable(c) || quoted && (c == '"' || c == '\\'))) {
            return text;
        }
        StringBuilder escaped = new StringBuilder(text.length() + 16);
        text.codePoints().forEach(c -> {
            if (quoted && (c == '"' || c == '\\')) {
                escaped.append('\\').append((char) c);
            } else if (!isUnprintable(c)) {
                escaped.appendCodePoint(c);
            } else if (c == '\n') {
                escaped.append("\\n");
            } else if (c == '\r') {
                escaped.append("\\r");
            } else if (c == '\t') {
                escaped.append("\\t");
            } else {
                for (char unit : Character.toChars(c)) {
                    escaped.append(String.format("\\u%04x", (int) unit));
                }
            }
        });
        return escaped.toString();
    }

    private static boolean isSpace(int c) {
        return Character.isWhitespace(c) || Character.isSpaceChar(c);
    }

    /**
     * Whether printing it does something other than add a mark to the line.
     *
     * <p>Wider than the ASCII controls: U+0085 and U+2028 end a line in some viewers, and the format
     * characters include the ones that make a line read in another order than it was written. A
     * character this JDK does not know is escaped as well, since nobody can say what it does.
     */
    private static boolean isUnprintable(int c) {
        return switch (Character.getType(c)) {
            case Character.CONTROL, Character.FORMAT, Character.LINE_SEPARATOR,
                 Character.PARAGRAPH_SEPARATOR, Character.SURROGATE, Character.UNASSIGNED -> true;
            default -> leavesNoMark(c);
        };
    }

    /**
     * The letters, marks and symbols that show as a gap or as nothing, which their category does not
     * say: a name with one in it reads as two words, or as somebody else's name. They are what Unicode
     * lists as Default_Ignorable_Code_Point outside the categories above, and the blank braille
     * pattern. The JDK has no property to ask. Not every blank there is: a few old scripts have one of
     * their own, which few fonts can show and which still cannot end a line.
     */
    private static boolean leavesNoMark(int c) {
        return c == 0x2800
                || c == 0x034F
                || c == 0x115F || c == 0x1160 || c == 0x3164 || c == 0xFFA0
                || c == 0x17B4 || c == 0x17B5
                || c >= 0x180B && c <= 0x180F
                || c >= 0xFE00 && c <= 0xFE0F
                || c >= 0xE0100 && c <= 0xE01EF;
    }
}
