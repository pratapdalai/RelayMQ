package com.relaymq.api.selector;

import com.relaymq.api.PropertyValue;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Builds an {@link Expression} from tokens, by recursive descent.
 *
 * <p>One method per precedence level, lowest first, which is the whole of the grammar:
 *
 * <pre>
 *   expression  := or
 *   or          := and ( OR and )*
 *   and         := not ( AND not )*
 *   not         := NOT not | comparison
 *   comparison  := sum [ ( = &lt;&gt; &lt; &lt;= &gt; &gt;= ) sum
 *                       | [NOT] BETWEEN sum AND sum
 *                       | [NOT] LIKE 'pattern' [ESCAPE 'c']
 *                       | [NOT] IN ( 'a', 'b', ... )
 *                       | IS [NOT] NULL ]
 *   sum         := product ( ( + | - ) product )*
 *   product     := unary ( ( * | / ) unary )*
 *   unary       := ( + | - ) unary | primary
 *   primary     := ( expression ) | literal | identifier
 * </pre>
 *
 * <p>A comparison does not chain: {@code a &lt; b &lt; c} is refused rather than read as something.
 * SQL does not define it and a reader would have to guess, so the parser says so instead.
 */
final class Parser {

    private final List<Token> tokens;
    private int at;

    private Parser(List<Token> tokens) {
        this.tokens = tokens;
    }

    static Expression parse(String selector) {
        Parser parser = new Parser(Lexer.tokenize(selector));
        Expression expression = parser.expression();
        Token trailing = parser.peek();
        if (trailing.kind() != Token.Kind.END) {
            throw new SelectorException("there is nothing joining this to what came before it: "
                    + trailing, trailing.start());
        }
        return expression;
    }

    private Expression expression() {
        return or();
    }

    private Expression or() {
        Expression left = and();
        while (peek().isKeyword("OR")) {
            next();
            left = new Expression.Or(left, and());
        }
        return left;
    }

    private Expression and() {
        Expression left = not();
        while (peek().isKeyword("AND")) {
            next();
            left = new Expression.And(left, not());
        }
        return left;
    }

    private Expression not() {
        if (peek().isKeyword("NOT")) {
            next();
            return new Expression.Not(not());
        }
        return comparison();
    }

    private Expression comparison() {
        Expression left = sum();
        Token token = peek();

        Expression.Operator operator = operatorOf(token.kind());
        if (operator != null) {
            next();
            Expression right = sum();
            Token chained = peek();
            if (operatorOf(chained.kind()) != null) {
                throw new SelectorException("two comparisons in a row have no defined meaning;"
                        + " join them with AND", chained.start());
            }
            return new Expression.Comparison(operator, left, right);
        }

        boolean negated = false;
        if (token.isKeyword("NOT")) {
            // NOT here belongs to the test that follows it -- NOT BETWEEN, NOT LIKE, NOT IN -- rather
            // than to a whole condition, which is why it is read at this level and not in not().
            Token after = tokens.get(at + 1);
            if (after.isKeyword("BETWEEN") || after.isKeyword("LIKE") || after.isKeyword("IN")) {
                negated = true;
                next();
                token = peek();
            }
        }

        if (token.isKeyword("BETWEEN")) {
            next();
            Expression low = sum();
            expectKeyword("AND", "BETWEEN needs two bounds, joined by AND");
            Expression high = sum();
            return new Expression.Between(left, low, high, negated);
        }
        if (token.isKeyword("LIKE")) {
            next();
            return like(left, negated);
        }
        if (token.isKeyword("IN")) {
            next();
            return in(left, negated);
        }
        if (token.isKeyword("IS")) {
            next();
            boolean notNull = false;
            if (peek().isKeyword("NOT")) {
                next();
                notNull = true;
            }
            expectKeyword("NULL", "IS must be followed by NULL or NOT NULL");
            return new Expression.IsNull(left, notNull);
        }
        return left;
    }

    private Expression like(Expression value, boolean negated) {
        Token pattern = next();
        if (pattern.kind() != Token.Kind.STRING) {
            throw new SelectorException("LIKE needs a quoted pattern, not " + pattern,
                    pattern.start());
        }
        Character escape = null;
        if (peek().isKeyword("ESCAPE")) {
            next();
            Token escapeToken = next();
            if (escapeToken.kind() != Token.Kind.STRING) {
                throw new SelectorException("ESCAPE needs a quoted character, not " + escapeToken,
                        escapeToken.start());
            }
            if (escapeToken.text().length() != 1) {
                throw new SelectorException("ESCAPE needs exactly one character, not '"
                        + escapeToken.text() + "'", escapeToken.start());
            }
            escape = escapeToken.text().charAt(0);
        }
        try {
            Pattern compiled = Expression.compileLike(pattern.text(), escape, pattern.start());
            return new Expression.Like(value, compiled, negated);
        } catch (PatternSyntaxException e) {
            // Defence in depth. Every literal run is quoted, so a pattern should not be able to
            // produce invalid regular expression syntax; if one ever does, it is this selector's
            // author who hears about it rather than the consumer whose get failed.
            throw new SelectorException("this pattern cannot be matched: " + e.getDescription(),
                    pattern.start());
        }
    }

    private Expression in(Expression value, boolean negated) {
        expect(Token.Kind.OPEN, "IN needs a bracketed list of values");
        Set<String> candidates = new LinkedHashSet<>();
        while (true) {
            Token candidate = next();
            if (candidate.kind() != Token.Kind.STRING) {
                throw new SelectorException(
                        "IN takes quoted strings only, not " + candidate, candidate.start());
            }
            candidates.add(candidate.text());
            Token separator = next();
            if (separator.kind() == Token.Kind.CLOSE) {
                return new Expression.In(value, Set.copyOf(candidates), negated);
            }
            if (separator.kind() != Token.Kind.COMMA) {
                throw new SelectorException("expected a comma or a closing bracket, found "
                        + separator, separator.start());
            }
        }
    }

    private Expression sum() {
        Expression left = product();
        while (true) {
            Token.Kind kind = peek().kind();
            if (kind == Token.Kind.PLUS) {
                next();
                left = new Expression.Calculation(Expression.Arithmetic.ADD, left, product());
            } else if (kind == Token.Kind.MINUS) {
                next();
                left = new Expression.Calculation(Expression.Arithmetic.SUBTRACT, left, product());
            } else {
                return left;
            }
        }
    }

    private Expression product() {
        Expression left = unary();
        while (true) {
            Token.Kind kind = peek().kind();
            if (kind == Token.Kind.TIMES) {
                next();
                left = new Expression.Calculation(Expression.Arithmetic.MULTIPLY, left, unary());
            } else if (kind == Token.Kind.DIVIDE) {
                next();
                left = new Expression.Calculation(Expression.Arithmetic.DIVIDE, left, unary());
            } else {
                return left;
            }
        }
    }

    private Expression unary() {
        Token token = peek();
        if (token.kind() == Token.Kind.MINUS) {
            next();
            return new Expression.Negate(unary());
        }
        if (token.kind() == Token.Kind.PLUS) {
            next();
            return unary();
        }
        return primary();
    }

    private Expression primary() {
        Token token = next();
        switch (token.kind()) {
            case OPEN -> {
                Expression inner = expression();
                expect(Token.Kind.CLOSE, "this bracket is never closed");
                return inner;
            }
            case STRING -> {
                return new Expression.Literal(PropertyValue.of(token.text()));
            }
            case EXACT -> {
                return new Expression.Literal(PropertyValue.of(token.exact()));
            }
            case APPROXIMATE -> {
                return new Expression.Literal(PropertyValue.of(token.approximate()));
            }
            case IDENTIFIER -> {
                return new Expression.Identifier(token.text());
            }
            case KEYWORD -> {
                if (token.isKeyword("TRUE")) {
                    return new Expression.Literal(PropertyValue.of(true));
                }
                if (token.isKeyword("FALSE")) {
                    return new Expression.Literal(PropertyValue.of(false));
                }
                if (token.isKeyword("NULL")) {
                    // A bare NULL has no value to be, and the specification gives it no place
                    // outside IS NULL. Said plainly, because "x = NULL" is a common way to write
                    // what should be "x IS NULL" and would otherwise be quietly never true.
                    throw new SelectorException(
                            "NULL can only be used as IS NULL or IS NOT NULL", token.start());
                }
                throw new SelectorException(
                        token.text().toUpperCase(java.util.Locale.ROOT)
                                + " is a keyword and cannot be a value here", token.start());
            }
            case END -> throw new SelectorException("the selector ends where a value was expected",
                    token.start());
            default -> throw new SelectorException("expected a value, found " + token, token.start());
        }
    }

    private static Expression.Operator operatorOf(Token.Kind kind) {
        return switch (kind) {
            case EQUAL -> Expression.Operator.EQUAL;
            case NOT_EQUAL -> Expression.Operator.NOT_EQUAL;
            case LESS -> Expression.Operator.LESS;
            case LESS_OR_EQUAL -> Expression.Operator.LESS_OR_EQUAL;
            case GREATER -> Expression.Operator.GREATER;
            case GREATER_OR_EQUAL -> Expression.Operator.GREATER_OR_EQUAL;
            default -> null;
        };
    }

    private Token peek() {
        return tokens.get(at);
    }

    private Token next() {
        Token token = tokens.get(at);
        if (token.kind() != Token.Kind.END) {
            at++;
        }
        return token;
    }

    private void expect(Token.Kind kind, String complaint) {
        Token token = next();
        if (token.kind() != kind) {
            throw new SelectorException(complaint + "; found " + token, token.start());
        }
    }

    private void expectKeyword(String keyword, String complaint) {
        Token token = next();
        if (!token.isKeyword(keyword)) {
            throw new SelectorException(complaint + "; found " + token, token.start());
        }
    }
}
