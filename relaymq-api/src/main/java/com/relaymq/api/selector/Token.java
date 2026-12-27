package com.relaymq.api.selector;

/**
 * One piece of selector text.
 *
 * @param kind  what it is
 * @param text  the identifier's name, or the string literal's contents with its escapes resolved
 * @param start where it begins in the selector, for an error message that can point at it
 */
record Token(Token.Kind kind, String text, long exact, double approximate, int start) {

    enum Kind {
        IDENTIFIER,
        STRING,
        EXACT,
        APPROXIMATE,
        /** A keyword: AND, OR, NOT, BETWEEN, LIKE, IN, IS, NULL, ESCAPE, TRUE, FALSE. */
        KEYWORD,
        EQUAL,
        NOT_EQUAL,
        LESS,
        LESS_OR_EQUAL,
        GREATER,
        GREATER_OR_EQUAL,
        PLUS,
        MINUS,
        TIMES,
        DIVIDE,
        OPEN,
        CLOSE,
        COMMA,
        END
    }

    static Token of(Kind kind, String text, int start) {
        return new Token(kind, text, 0L, 0d, start);
    }

    static Token exact(long value, int start) {
        return new Token(Kind.EXACT, Long.toString(value), value, 0d, start);
    }

    static Token approximate(double value, String text, int start) {
        return new Token(Kind.APPROXIMATE, text, 0L, value, start);
    }

    /** Whether this is the given keyword; keywords are case-insensitive, identifiers are not. */
    boolean isKeyword(String keyword) {
        return kind == Kind.KEYWORD && text.equalsIgnoreCase(keyword);
    }

    @Override
    public String toString() {
        return switch (kind) {
            case END -> "the end of the selector";
            case STRING -> "'" + text + "'";
            default -> text;
        };
    }
}
