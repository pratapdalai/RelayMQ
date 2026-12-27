package com.relaymq.api.selector;

import com.relaymq.api.PropertyValue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The selector language: what it accepts, what it refuses, and what it answers. */
class SelectorTest {

    /** A message, as a property map. */
    private static final class Properties implements PropertyResolver {

        private final Map<String, PropertyValue> values = new HashMap<>();

        Properties set(String name, PropertyValue value) {
            values.put(name, value);
            return this;
        }

        Properties set(String name, String value) {
            return set(name, PropertyValue.of(value));
        }

        Properties set(String name, long value) {
            return set(name, PropertyValue.of(value));
        }

        Properties set(String name, double value) {
            return set(name, PropertyValue.of(value));
        }

        Properties set(String name, boolean value) {
            return set(name, PropertyValue.of(value));
        }

        @Override
        public PropertyValue resolve(String identifier) {
            return values.get(identifier);
        }
    }

    private static Properties message() {
        return new Properties();
    }

    private static boolean matches(String selector, PropertyResolver message) {
        return Selector.parse(selector).matches(message);
    }

    private static SelectorException refused(String selector) {
        return assertThrows(SelectorException.class, () -> Selector.parse(selector));
    }

    // ----------------------------------------------------------------------------------------

    @Nested
    @DisplayName("the type rule the whole feature rests on")
    class Types {

        @Test
        @DisplayName("the specification's worked example, both ways round")
        void workedExample() {
            // From the selector section of the Jakarta Messaging specification. These two messages
            // were identical before properties carried their types.
            assertFalse(matches("NumberOfOrders > 1", message().set("NumberOfOrders", "2")),
                    "a string cannot be used in an arithmetic comparison");
            assertTrue(matches("NumberOfOrders > 1", message().set("NumberOfOrders", 2L)));
        }

        @Test
        @DisplayName("a comparison of unlike types is false, not unknown")
        void unlikeTypesAreFalse() {
            // False rather than unknown, so NOT turns it into true. The specification says so
            // outright, and the difference is visible only through NOT -- which is why it is tested
            // through NOT.
            Properties stringly = message().set("n", "2");
            assertFalse(matches("n > 1", stringly));
            assertTrue(matches("NOT (n > 1)", stringly));
        }

        @Test
        @DisplayName("exact and approximate numbers compare with each other")
        void exactMeetsApproximate() {
            assertTrue(matches("n < 3.5", message().set("n", 3L)));
            assertTrue(matches("n > 3", message().set("n", 3.5d)));
            assertTrue(matches("n = 3.0", message().set("n", 3L)),
                    "widening is what the standard asks for when the two meet");
        }

        @Test
        @DisplayName("strings may be tested for equality but not ordered")
        void stringsDoNotOrder() {
            assertTrue(matches("region = 'EU'", message().set("region", "EU")));
            assertTrue(matches("region <> 'US'", message().set("region", "EU")));
            assertFalse(matches("region < 'US'", message().set("region", "EU")),
                    "ordering strings is not a question this language asks");
        }

        @Test
        @DisplayName("booleans may be tested for equality but not ordered")
        void booleansDoNotOrder() {
            assertTrue(matches("urgent = TRUE", message().set("urgent", true)));
            assertTrue(matches("urgent <> FALSE", message().set("urgent", true)));
            assertFalse(matches("urgent > FALSE", message().set("urgent", true)));
        }

        @Test
        @DisplayName("a boolean and a string that reads like one are not equal")
        void booleanIsNotItsText() {
            assertFalse(matches("urgent = TRUE", message().set("urgent", "true")));
            assertFalse(matches("urgent = 'true'", message().set("urgent", true)));
        }
    }

    @Nested
    @DisplayName("the third truth value")
    class Unknown {

        @Test
        @DisplayName("a comparison mentioning an absent property is unknown, so it does not match")
        void absentPropertyDoesNotMatch() {
            assertFalse(matches("region = 'EU'", message()));
        }

        @Test
        @DisplayName("not unknown is unknown, so neither consumer takes the message")
        void notUnknownIsStillUnknown() {
            // The pair of selectors an operator would expect to partition a queue. They do not: a
            // message with no region at all answers neither, and stays put. Treating absent as false
            // would instead make both match it, and deliver it twice.
            Properties noRegion = message().set("other", 1L);
            assertFalse(matches("region = 'EU'", noRegion));
            assertFalse(matches("NOT (region = 'EU')", noRegion));
            assertFalse(matches("region <> 'EU'", noRegion));
        }

        @Test
        @DisplayName("false AND unknown is false, because nothing could rescue it")
        void falseBeatsUnknownInAnd() {
            Properties message = message().set("n", 1L);
            assertFalse(matches("n = 2 AND missing = 'x'", message));
            assertTrue(matches("NOT (n = 2 AND missing = 'x')", message),
                    "false and unknown is false, and not false is true");
        }

        @Test
        @DisplayName("true OR unknown is true, because one side settles it")
        void trueBeatsUnknownInOr() {
            assertTrue(matches("n = 1 OR missing = 'x'", message().set("n", 1L)));
        }

        @Test
        @DisplayName("true AND unknown is unknown")
        void trueAndUnknownIsUnknown() {
            Properties message = message().set("n", 1L);
            assertFalse(matches("n = 1 AND missing = 'x'", message));
            assertFalse(matches("NOT (n = 1 AND missing = 'x')", message),
                    "unknown both ways: not unknown is unknown");
        }

        @Test
        @DisplayName("false OR unknown is unknown")
        void falseOrUnknownIsUnknown() {
            Properties message = message().set("n", 1L);
            assertFalse(matches("n = 2 OR missing = 'x'", message));
            assertFalse(matches("NOT (n = 2 OR missing = 'x')", message));
        }

        @Test
        @DisplayName("a non-boolean used as a condition is unknown rather than an error")
        void nonBooleanConditionIsUnknown() {
            // Matching has no error channel: the message is being compared, not validated.
            Properties message = message().set("n", 5L);
            assertFalse(matches("n AND TRUE", message));
            assertFalse(matches("NOT n", message));
        }
    }

    @Nested
    @DisplayName("IS NULL, the one test that is never unknown")
    class Null {

        @Test
        @DisplayName("IS NULL is true exactly when the property is absent")
        void isNull() {
            assertTrue(matches("region IS NULL", message()));
            assertFalse(matches("region IS NULL", message().set("region", "EU")));
        }

        @Test
        @DisplayName("IS NOT NULL is its opposite, with no unknown in between")
        void isNotNull() {
            assertFalse(matches("region IS NOT NULL", message()));
            assertTrue(matches("region IS NOT NULL", message().set("region", "EU")));
        }

        @Test
        @DisplayName("IS NULL is how the region-less messages are reached at all")
        void isNullCompletesThePartition() {
            Properties noRegion = message();
            assertTrue(matches("region = 'EU' OR region IS NULL", noRegion));
        }

        @Test
        @DisplayName("a property set to the empty string is present, not null")
        void emptyIsNotAbsent() {
            assertFalse(matches("region IS NULL", message().set("region", "")));
            assertTrue(matches("region = ''", message().set("region", "")));
        }

        @Test
        @DisplayName("comparing with NULL is refused rather than quietly never true")
        void equalsNullIsRefused() {
            // "x = NULL" is how people write what they mean by "x IS NULL". In SQL it is never true,
            // which is the least helpful thing it could be, so it is refused at parse time.
            SelectorException refused = refused("region = NULL");
            assertTrue(refused.getMessage().contains("IS NULL"), refused.getMessage());
        }
    }

    @Nested
    @DisplayName("operators")
    class Operators {

        @Test
        @DisplayName("every comparison operator")
        void comparisons() {
            Properties message = message().set("n", 5L);
            assertTrue(matches("n = 5", message));
            assertTrue(matches("n <> 6", message));
            assertTrue(matches("n < 6", message));
            assertTrue(matches("n <= 5", message));
            assertTrue(matches("n > 4", message));
            assertTrue(matches("n >= 5", message));
            assertFalse(matches("n = 6", message));
            assertFalse(matches("n < 5", message));
        }

        @Test
        @DisplayName("BETWEEN includes both of its bounds")
        void between() {
            assertTrue(matches("n BETWEEN 1 AND 5", message().set("n", 1L)));
            assertTrue(matches("n BETWEEN 1 AND 5", message().set("n", 5L)));
            assertTrue(matches("n BETWEEN 1 AND 5", message().set("n", 3L)));
            assertFalse(matches("n BETWEEN 1 AND 5", message().set("n", 6L)));
            assertFalse(matches("n BETWEEN 1 AND 5", message().set("n", 0L)));
        }

        @Test
        @DisplayName("NOT BETWEEN is its negation, and unknown stays unknown")
        void notBetween() {
            assertTrue(matches("n NOT BETWEEN 1 AND 5", message().set("n", 6L)));
            assertFalse(matches("n NOT BETWEEN 1 AND 5", message().set("n", 3L)));
            assertFalse(matches("n NOT BETWEEN 1 AND 5", message()),
                    "an absent property is unknown, and NOT BETWEEN does not rescue it");
        }

        @Test
        @DisplayName("IN tests membership of a list of strings")
        void in() {
            assertTrue(matches("region IN ('EU', 'UK')", message().set("region", "EU")));
            assertTrue(matches("region IN ('EU', 'UK')", message().set("region", "UK")));
            assertFalse(matches("region IN ('EU', 'UK')", message().set("region", "US")));
            assertFalse(matches("region IN ('EU')", message()));
        }

        @Test
        @DisplayName("NOT IN is its negation")
        void notIn() {
            assertTrue(matches("region NOT IN ('EU', 'UK')", message().set("region", "US")));
            assertFalse(matches("region NOT IN ('EU', 'UK')", message().set("region", "EU")));
        }

        @Test
        @DisplayName("IN against a value that is not a string is false, not unknown")
        void inOnlyTakesStrings() {
            assertFalse(matches("n IN ('1')", message().set("n", 1L)));
            assertTrue(matches("n NOT IN ('1')", message().set("n", 1L)));
        }

        @Test
        @DisplayName("LIKE matches % against any run and _ against exactly one character")
        void like() {
            assertTrue(matches("name LIKE 'AC%'", message().set("name", "ACME")));
            assertTrue(matches("name LIKE '%ME'", message().set("name", "ACME")));
            assertTrue(matches("name LIKE 'A_ME'", message().set("name", "ACME")));
            assertTrue(matches("name LIKE '%C%'", message().set("name", "ACME")));
            assertFalse(matches("name LIKE 'A_E'", message().set("name", "ACME")));
            assertFalse(matches("name LIKE 'AC'", message().set("name", "ACME")),
                    "LIKE matches the whole value, not a prefix of it");
        }

        @Test
        @DisplayName("a pattern's ordinary characters are literal, brackets and stops included")
        void patternSpecialCharactersAreLiteral() {
            // The pattern is not a regular expression. If it were, this would match anything.
            assertTrue(matches("v LIKE 'a.c'", message().set("v", "a.c")));
            assertFalse(matches("v LIKE 'a.c'", message().set("v", "abc")));
            assertTrue(matches("v LIKE '%(x)%'", message().set("v", "say (x) here")));

            // A run of ordinary characters is quoted in two places -- when a wildcard ends it, and
            // when the pattern does -- and the rows above only reach the second. 'a.c' holds no
            // wildcard at all, so the whole pattern is one trailing run; and '%(x)%' is a positive
            // row that an unquoted '(x)' would still satisfy, because a capturing group around a
            // literal matches that literal. These two reach the first place: the run before the
            // wildcard carries the special character, and the negative row is what fails if it
            // reaches the regular expression unquoted.
            assertTrue(matches("v LIKE 'a.%'", message().set("v", "a.cde")));
            assertFalse(matches("v LIKE 'a.%'", message().set("v", "abcde")));
        }

        @Test
        @DisplayName("ESCAPE takes the meaning away from the character after it")
        void likeEscape() {
            assertTrue(matches("v LIKE '100!%' ESCAPE '!'", message().set("v", "100%")));
            assertFalse(matches("v LIKE '100!%' ESCAPE '!'", message().set("v", "100 per cent")));
            assertTrue(matches("v LIKE 'a!_c' ESCAPE '!'", message().set("v", "a_c")));
            assertFalse(matches("v LIKE 'a!_c' ESCAPE '!'", message().set("v", "abc")));
        }

        @Test
        @DisplayName("NOT LIKE is its negation, and an absent value stays unknown")
        void notLike() {
            assertTrue(matches("name NOT LIKE 'AC%'", message().set("name", "OTHER")));
            assertFalse(matches("name NOT LIKE 'AC%'", message().set("name", "ACME")));
            assertFalse(matches("name NOT LIKE 'AC%'", message()));
        }

        @Test
        @DisplayName("LIKE against a value that is not a string is false")
        void likeOnlyTakesStrings() {
            assertFalse(matches("n LIKE '1%'", message().set("n", 100L)));
        }

        @Test
        @DisplayName("_ matches a newline, because it matches any character")
        void underscoreMatchesNewline() {
            assertTrue(matches("v LIKE 'a_c'", message().set("v", "a\nc")));
        }
    }

    @Nested
    @DisplayName("arithmetic")
    class Arithmetic {

        @Test
        @DisplayName("the four operators")
        void operators() {
            Properties message = message().set("n", 10L);
            assertTrue(matches("n + 5 = 15", message));
            assertTrue(matches("n - 5 = 5", message));
            assertTrue(matches("n * 2 = 20", message));
            assertTrue(matches("n / 2 = 5", message));
        }

        @Test
        @DisplayName("exact division truncates and approximate division does not")
        void divisionFollowsTheTypes() {
            // 7 / 2 is 3 for integers and 3.5 once either side is approximate, which is the exact
            // and approximate distinction doing its job rather than an inconsistency.
            assertTrue(matches("n / 2 = 3", message().set("n", 7L)));
            assertTrue(matches("n / 2.0 = 3.5", message().set("n", 7L)));
        }

        @Test
        @DisplayName("dividing an exact value by zero matches nothing rather than failing")
        void exactDivisionByZeroIsUnknown() {
            Properties message = message().set("n", 10L);
            assertFalse(matches("n / 0 = 1", message));
            assertFalse(matches("NOT (n / 0 = 1)", message), "unknown, so NOT does not rescue it");
        }

        @Test
        @DisplayName("multiplication binds tighter than addition")
        void precedence() {
            assertTrue(matches("2 + 3 * 4 = 14", message()));
            assertTrue(matches("(2 + 3) * 4 = 20", message()));
        }

        @Test
        @DisplayName("a leading minus negates, and negates an identifier too")
        void unaryMinus() {
            assertTrue(matches("-n = -5", message().set("n", 5L)));
            assertTrue(matches("n = -5", message().set("n", -5L)));
            assertTrue(matches("-5 < 0", message()));
        }

        @Test
        @DisplayName("arithmetic on something that is not a number is unknown")
        void arithmeticNeedsNumbers() {
            assertFalse(matches("name + 1 = 2", message().set("name", "1")));
        }
    }

    @Nested
    @DisplayName("precedence and grouping")
    class Precedence {

        @Test
        @DisplayName("AND binds tighter than OR")
        void andBeforeOr() {
            // Read as (a AND b) OR c. With the other reading this would be false.
            Properties message = message().set("a", false).set("b", false).set("c", true);
            assertTrue(matches("a = TRUE AND b = TRUE OR c = TRUE", message));
            assertFalse(matches("a = TRUE AND (b = TRUE OR c = TRUE)", message));
        }

        @Test
        @DisplayName("NOT binds tighter than AND")
        void notBeforeAnd() {
            Properties message = message().set("a", false).set("b", true);
            assertTrue(matches("NOT a = TRUE AND b = TRUE", message));
        }

        @Test
        @DisplayName("brackets group as written, however deeply")
        void brackets() {
            assertTrue(matches("((((1 = 1))))", message()));
        }
    }

    @Nested
    @DisplayName("reading the text")
    class Lexing {

        @Test
        @DisplayName("keywords are case-insensitive and identifiers are not")
        void caseRules() {
            Properties message = message().set("Region", "EU");
            assertTrue(matches("Region = 'EU' and TRUE", message));
            assertTrue(matches("Region = 'EU' AnD true", message));
            assertFalse(matches("region = 'EU'", message),
                    "a property name is case-sensitive, so this names a property that is not there");
        }

        @Test
        @DisplayName("two quotes inside a string mean one quote")
        void quoteEscaping() {
            assertTrue(matches("name = 'it''s'", message().set("name", "it's")));
            assertTrue(matches("name = ''''", message().set("name", "'")));
        }

        @Test
        @DisplayName("a backslash is an ordinary character in a string")
        void backslashIsNotAnEscape() {
            assertTrue(matches("path = 'a\\b'", message().set("path", "a\\b")));
        }

        @Test
        @DisplayName("whitespace between tokens does not matter")
        void whitespace() {
            assertTrue(matches("  n\t=\n5  ", message().set("n", 5L)));
            assertTrue(matches("n=5", message().set("n", 5L)));
        }

        @Test
        @DisplayName("numbers read as exact unless they have a point or an exponent")
        void numericLiterals() {
            assertTrue(matches("n = 5", message().set("n", 5L)));
            assertTrue(matches("n = 5.0", message().set("n", 5.0d)));
            assertTrue(matches("n = 5e2", message().set("n", 500.0d)));
            assertTrue(matches("n = 5E-1", message().set("n", 0.5d)));
            assertTrue(matches("n = .5", message().set("n", 0.5d)));
        }

        @Test
        @DisplayName("a whole number too large to be exact is refused rather than widened")
        void hugeExactLiteralIsRefused() {
            // Widening it would make every comparison against it approximate, which is not what
            // somebody who wrote an exact literal asked for.
            SelectorException refused = refused("n = 99999999999999999999");
            assertTrue(refused.getMessage().contains("too large"), refused.getMessage());
        }
    }

    @Nested
    @DisplayName("selectors that are refused")
    class Refusals {

        @Test
        @DisplayName("an unclosed string says so")
        void unclosedString() {
            assertTrue(refused("name = 'ACME").getMessage().contains("never closed"));
        }

        @Test
        @DisplayName("an unclosed bracket says so")
        void unclosedBracket() {
            assertTrue(refused("(n = 1").getMessage().contains("never closed"));
        }

        @Test
        @DisplayName("a selector that ends mid-expression says so")
        void truncated() {
            assertTrue(refused("n =").getMessage().contains("ends"));
            refused("n AND");
            refused("NOT");
        }

        @Test
        @DisplayName("trailing text after a complete expression is refused")
        void trailingText() {
            refused("n = 1 m = 2");
            refused("n = 1)");
        }

        @Test
        @DisplayName("two comparisons in a row are refused rather than guessed at")
        void chainedComparison() {
            assertTrue(refused("1 < n < 5").getMessage().contains("AND"));
        }

        @Test
        @DisplayName("a character that begins nothing is refused")
        void strayCharacter() {
            assertTrue(refused("n = 1 & m = 2").getMessage().contains("&"));
            refused("n # 1");
        }

        @Test
        @DisplayName("IN needs a bracketed list of quoted strings")
        void malformedIn() {
            refused("region IN 'EU'");
            refused("region IN (1)");
            refused("region IN ('EU'");
            refused("region IN ('EU' 'UK')");
        }

        @Test
        @DisplayName("LIKE needs a quoted pattern and ESCAPE a single character")
        void malformedLike() {
            refused("name LIKE AC%");
            refused("name LIKE 'AC%' ESCAPE '!!'");
            refused("name LIKE 'AC%' ESCAPE 1");
            assertTrue(refused("name LIKE 'AC!' ESCAPE '!'").getMessage().contains("escapes nothing"));
        }

        @Test
        @DisplayName("BETWEEN needs both bounds joined by AND")
        void malformedBetween() {
            refused("n BETWEEN 1");
            refused("n BETWEEN 1 5");
            refused("n BETWEEN 1 OR 5");
        }

        @Test
        @DisplayName("IS must be followed by NULL or NOT NULL")
        void malformedIsNull() {
            refused("n IS 5");
            refused("n IS NOT 5");
            refused("n IS");
        }

        @Test
        @DisplayName("a keyword cannot stand in for a value")
        void keywordAsValue() {
            refused("AND = 1");
            refused("n = BETWEEN");
        }

        @Test
        @DisplayName("a refusal points at where the trouble is")
        void refusalCarriesAPosition() {
            SelectorException refused = refused("n = 1 AND m # 2");
            assertTrue(refused.position() > 0, "the position should name the stray character");
            assertTrue(refused.getMessage().contains("character " + (refused.position() + 1)),
                    "the message should say where, counting from one: " + refused.getMessage());
        }
    }

    @Nested
    @DisplayName("the selector that matches everything")
    class All {

        @Test
        @DisplayName("no selector at all is the one that matches everything")
        void blankIsAll() {
            assertSame(Selector.ALL, Selector.parse(null));
            assertSame(Selector.ALL, Selector.parse(""));
            assertSame(Selector.ALL, Selector.parse("   "));
            assertTrue(Selector.ALL.matchesEverything());
            assertTrue(Selector.ALL.matches(message()));
        }

        @Test
        @DisplayName("a selector written TRUE matches everything but is not treated as ALL")
        void trueIsNotAll() {
            Selector always = Selector.parse("TRUE");
            assertTrue(always.matches(message()));
            assertFalse(always.matchesEverything(),
                    "recognising it would mean an optimiser, and a wrong optimiser is worse than"
                            + " a scan that is right");
        }
    }

    @Nested
    @DisplayName("the compiled selector itself")
    class Compiled {

        @Test
        @DisplayName("a selector keeps the text it was written as")
        void keepsItsText() {
            assertEquals("n = 1", Selector.parse("n = 1").text());
            assertEquals("", Selector.ALL.text());
        }

        @Test
        @DisplayName("two selectors with the same text are the same selector")
        void equalityIsByText() {
            assertEquals(Selector.parse("n = 1"), Selector.parse("n = 1"));
            assertEquals(Selector.parse("n = 1").hashCode(), Selector.parse("n = 1").hashCode());
            assertFalse(Selector.parse("n = 1").equals(Selector.parse("n=1")),
                    "equivalent is not the same: the broker caches by text and does not prove"
                            + " two trees equal");
        }

        @Test
        @DisplayName("matching the same selector twice gives the same answer")
        void matchingDoesNotConsumeTheSelector() {
            Selector selector = Selector.parse("n > 1");
            Properties message = message().set("n", 5L);
            assertTrue(selector.matches(message));
            assertTrue(selector.matches(message));
        }

        @Test
        @DisplayName("a null resolver is refused rather than treated as an empty message")
        void nullResolverIsRefused() {
            assertThrows(NullPointerException.class, () -> Selector.parse("n = 1").matches(null));
        }
    }
}
