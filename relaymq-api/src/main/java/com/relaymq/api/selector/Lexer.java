package com.relaymq.api.selector;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Turns selector text into tokens.
 *
 * <p>Reads the whole selector up front rather than one token at a time. A selector is a short string
 * read once and matched against many messages, so there is nothing to gain from laziness and a list
 * is far easier for the parser to look ahead in.
 */
final class Lexer {

    /**
     * The words that are not identifiers.
     *
     * <p>Case-insensitive, as the specification has them, while identifiers are case-sensitive. So
     * {@code and} is the operator and {@code And} is the operator, but a property named {@code AND}
     * cannot be mentioned at all -- which is the specification's rule, not a limitation here.
     */
    private static final Set<String> KEYWORDS = Set.of(
            "AND", "OR", "NOT", "BETWEEN", "LIKE", "IN", "IS", "NULL", "ESCAPE", "TRUE", "FALSE");

    private final String source;
    private int at;

    Lexer(String source) {
        this.source = source;
    }

    static List<Token> tokenize(String selector) {
        return new Lexer(selector).run();
    }

    private List<Token> run() {
        List<Token> tokens = new ArrayList<>();
        while (true) {
            skipWhitespace();
            if (at >= source.length()) {
                tokens.add(Token.of(Token.Kind.END, "", at));
                return tokens;
            }
            tokens.add(next());
        }
    }

    private void skipWhitespace() {
        while (at < source.length() && Character.isWhitespace(source.charAt(at))) {
            at++;
        }
    }

    private Token next() {
        int start = at;
        char c = source.charAt(at);
        switch (c) {
            case '=' -> {
                at++;
                return Token.of(Token.Kind.EQUAL, "=", start);
            }
            case '(' -> {
                at++;
                return Token.of(Token.Kind.OPEN, "(", start);
            }
            case ')' -> {
                at++;
                return Token.of(Token.Kind.CLOSE, ")", start);
            }
            case ',' -> {
                at++;
                return Token.of(Token.Kind.COMMA, ",", start);
            }
            case '+' -> {
                at++;
                return Token.of(Token.Kind.PLUS, "+", start);
            }
            case '-' -> {
                at++;
                return Token.of(Token.Kind.MINUS, "-", start);
            }
            case '*' -> {
                at++;
                return Token.of(Token.Kind.TIMES, "*", start);
            }
            case '/' -> {
                at++;
                return Token.of(Token.Kind.DIVIDE, "/", start);
            }
            case '<' -> {
                at++;
                if (peekIs('>')) {
                    at++;
                    return Token.of(Token.Kind.NOT_EQUAL, "<>", start);
                }
                if (peekIs('=')) {
                    at++;
                    return Token.of(Token.Kind.LESS_OR_EQUAL, "<=", start);
                }
                return Token.of(Token.Kind.LESS, "<", start);
            }
            case '>' -> {
                at++;
                if (peekIs('=')) {
                    at++;
                    return Token.of(Token.Kind.GREATER_OR_EQUAL, ">=", start);
                }
                return Token.of(Token.Kind.GREATER, ">", start);
            }
            case '\'' -> {
                return stringLiteral();
            }
            default -> {
                if (Character.isDigit(c) || (c == '.' && digitFollows())) {
                    return numericLiteral();
                }
                if (isIdentifierStart(c)) {
                    return word();
                }
                throw new SelectorException("there is no operator or value starting with '" + c + "'",
                        start);
            }
        }
    }

    private boolean peekIs(char c) {
        return at < source.length() && source.charAt(at) == c;
    }

    private boolean digitFollows() {
        return at + 1 < source.length() && Character.isDigit(source.charAt(at + 1));
    }

    /**
     * A quoted string, in which two quotes mean one.
     *
     * <p>That is the only escape SQL-92 has, so {@code 'it''s'} is {@code it's}. A backslash is an
     * ordinary character here, which surprises people who expect C escapes and is what the
     * specification says.
     */
    private Token stringLiteral() {
        int start = at;
        at++;
        StringBuilder text = new StringBuilder();
        while (true) {
            if (at >= source.length()) {
                throw new SelectorException("this string is never closed", start);
            }
            char c = source.charAt(at);
            if (c == '\'') {
                at++;
                if (peekIs('\'')) {
                    text.append('\'');
                    at++;
                    continue;
                }
                return Token.of(Token.Kind.STRING, text.toString(), start);
            }
            text.append(c);
            at++;
        }
    }

    /**
     * A number.
     *
     * <p>Whole digits make an exact number and anything with a decimal point or an exponent makes an
     * approximate one, which is the distinction the whole of the comparison rules rest on: {@code 3}
     * and {@code 3.0} are not the same literal even though they are the same quantity.
     *
     * <p>A leading minus is not part of a literal; it is the unary operator, so that {@code -x} and
     * {@code -3} are read the same way.
     */
    private Token numericLiteral() {
        int start = at;
        boolean approximate = false;
        while (at < source.length()) {
            char c = source.charAt(at);
            if (Character.isDigit(c)) {
                at++;
            } else if (c == '.') {
                if (approximate) {
                    break;
                }
                approximate = true;
                at++;
            } else if (c == 'e' || c == 'E') {
                int exponent = at + 1;
                if (exponent < source.length()
                        && (source.charAt(exponent) == '+' || source.charAt(exponent) == '-')) {
                    exponent++;
                }
                if (exponent >= source.length() || !Character.isDigit(source.charAt(exponent))) {
                    break;
                }
                approximate = true;
                at = exponent + 1;
                while (at < source.length() && Character.isDigit(source.charAt(at))) {
                    at++;
                }
                break;
            } else {
                break;
            }
        }
        String text = source.substring(start, at);
        if (approximate) {
            return Token.approximate(Double.parseDouble(text), text, start);
        }
        try {
            return Token.exact(Long.parseLong(text), start);
        } catch (NumberFormatException e) {
            // A whole number too large for a long. Refused rather than silently widened to a double:
            // a selector comparing against it would start answering approximately, and the author
            // wrote an exact literal.
            throw new SelectorException(
                    "the whole number " + text + " is too large to compare exactly", start);
        }
    }

    private static boolean isIdentifierStart(char c) {
        return Character.isJavaIdentifierStart(c);
    }

    private Token word() {
        int start = at;
        while (at < source.length() && Character.isJavaIdentifierPart(source.charAt(at))) {
            at++;
        }
        String text = source.substring(start, at);
        if (KEYWORDS.contains(text.toUpperCase(Locale.ROOT))) {
            return Token.of(Token.Kind.KEYWORD, text, start);
        }
        return Token.of(Token.Kind.IDENTIFIER, text, start);
    }
}
