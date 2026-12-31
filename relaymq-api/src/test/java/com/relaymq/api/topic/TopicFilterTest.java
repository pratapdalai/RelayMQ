package com.relaymq.api.topic;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The topic tree: what a publication may name, what a subscription may ask for, and which of the
 * two selects the other.
 */
class TopicFilterTest {

    private static boolean matches(String filter, String address) {
        return TopicFilter.parse(filter).matches(TopicAddress.parse(address));
    }

    @Nested
    @DisplayName("an exact filter")
    class Exact {

        @Test
        @DisplayName("matches its own address and nothing else")
        void exactMatch() {
            assertTrue(matches("orders/eu/new", "orders/eu/new"));
            assertFalse(matches("orders/eu/new", "orders/us/new"));
            assertFalse(matches("orders/eu/new", "orders/eu"));
            assertFalse(matches("orders/eu/new", "orders/eu/new/small"));
        }

        @Test
        @DisplayName("is case-sensitive, like a property name")
        void caseSensitive() {
            assertFalse(matches("orders/EU", "orders/eu"));
            assertTrue(matches("orders/EU", "orders/EU"));
        }

        @Test
        @DisplayName("says it names one topic, and which")
        void namesOneTopic() {
            TopicFilter filter = TopicFilter.parse("orders/eu");
            assertTrue(filter.isExact());
            assertEquals("orders/eu", filter.asAddress().text());
        }

        @Test
        @DisplayName("a single level is a topic like any other")
        void oneLevel() {
            assertTrue(matches("orders", "orders"));
            assertFalse(matches("orders", "orders/eu"));
        }
    }

    @Nested
    @DisplayName("the one-level wildcard")
    class OneLevel {

        @Test
        @DisplayName("stands for exactly one level, never none and never two")
        void exactlyOne() {
            assertTrue(matches("orders/+/new", "orders/eu/new"));
            assertTrue(matches("orders/+/new", "orders/us/new"));
            assertFalse(matches("orders/+/new", "orders/new"),
                    "'+' is not optional; a missing level is not one level");
            assertFalse(matches("orders/+/new", "orders/eu/small/new"),
                    "'+' is one level, not a run of them");
        }

        @Test
        @DisplayName("works at the start and at the end")
        void atEitherEnd() {
            assertTrue(matches("+/eu/new", "orders/eu/new"));
            assertTrue(matches("orders/eu/+", "orders/eu/new"));
            assertFalse(matches("orders/eu/+", "orders/eu"),
                    "a trailing '+' still demands a level to match");
        }

        @Test
        @DisplayName("may be used more than once")
        void several() {
            assertTrue(matches("+/+/new", "orders/eu/new"));
            assertTrue(matches("+/+/+", "orders/eu/new"));
            assertFalse(matches("+/+/+", "orders/eu"));
        }

        @Test
        @DisplayName("does not name one topic")
        void notExact() {
            TopicFilter filter = TopicFilter.parse("orders/+");
            assertFalse(filter.isExact());
            assertThrows(TopicException.class, filter::asAddress,
                    "a set of topics has no single address to be asked for");
        }
    }

    @Nested
    @DisplayName("the many-level wildcard")
    class ManyLevels {

        @Test
        @DisplayName("matches the subtree below it")
        void subtree() {
            assertTrue(matches("orders/#", "orders/eu"));
            assertTrue(matches("orders/#", "orders/eu/new"));
            assertTrue(matches("orders/#", "orders/eu/new/small"));
            assertFalse(matches("orders/#", "shipments/eu"));
        }

        @Test
        @DisplayName("matches the node at the root of that subtree too")
        void includesTheRoot() {
            // The surprising row, and the reason it reads this way: a subscriber to 'orders/#' is
            // asking for the orders subtree, and the node at the root of a subtree is in it. The
            // other reading would leave 'orders' reachable by no filter that also covered its
            // children, so every such subscriber would need two subscriptions.
            assertTrue(matches("orders/#", "orders"));
        }

        @Test
        @DisplayName("alone, matches every topic there is")
        void everything() {
            assertTrue(matches("#", "orders"));
            assertTrue(matches("#", "orders/eu/new"));
            assertTrue(TopicFilter.ALL.matches(TopicAddress.parse("anything/at/all")));
        }

        @Test
        @DisplayName("neither wildcard stands for a first level that begins with $")
        void reserved() {
            assertFalse(matches("#", "$audit/login"));
            assertFalse(matches("#", "$audit"));
            assertFalse(matches("+/login", "$audit/login"));
            assertFalse(matches("+/#", "$audit/login"));
            assertTrue(matches("$audit/#", "$audit/login"));
            assertTrue(matches("$audit/#", "$audit"));
            assertTrue(matches("$audit/+", "$audit/login"));
            assertTrue(matches("$audit/login", "$audit/login"));
            assertTrue(matches("orders/#", "orders/$5"), "only the first level is special");
            assertTrue(matches("orders/+", "orders/$5"));
        }

        @Test
        @DisplayName("combines with the one-level wildcard")
        void withOneLevel() {
            assertTrue(matches("orders/+/#", "orders/eu/new/small"));
            assertTrue(matches("orders/+/#", "orders/eu"),
                    "'#' still stands for nothing, so one level after 'orders' is enough");
            assertFalse(matches("orders/+/#", "orders"),
                    "the '+' is not optional even when the '#' after it is");
        }
    }

    @Nested
    @DisplayName("what a publication may name")
    class Addresses {

        @Test
        @DisplayName("a wildcard is refused, because a publisher cannot see where it would go")
        void noWildcards() {
            TopicException plus = assertThrows(TopicException.class,
                    () -> TopicAddress.parse("orders/+/new"));
            assertTrue(plus.getMessage().contains("+"), plus.getMessage());
            assertThrows(TopicException.class, () -> TopicAddress.parse("orders/#"));
            assertThrows(TopicException.class, () -> TopicAddress.parse("#"));
        }

        @Test
        @DisplayName("a level that merely holds a wildcard character is a name")
        void wildcardCharacterInsideALevel() {
            // The wildcard is a whole level or it is nothing. An address is allowed such a level
            // because it cannot be read as a pattern; a filter is not, because it could.
            assertTrue(TopicAddress.isValid("orders/c++/new"));
            assertThrows(TopicException.class, () -> TopicFilter.parse("orders/c++/new"));
        }

        @Test
        @DisplayName("round-trips through its text")
        void text() {
            assertEquals("orders/eu/new", TopicAddress.parse("orders/eu/new").text());
            assertEquals(3, TopicAddress.parse("orders/eu/new").depth());
        }
    }

    @Nested
    @DisplayName("refusals")
    class Refusals {

        @Test
        @DisplayName("nothing at all is not a topic")
        void empty() {
            assertThrows(TopicException.class, () -> TopicAddress.parse(""));
            assertThrows(TopicException.class, () -> TopicAddress.parse(null));
            assertThrows(TopicException.class, () -> TopicFilter.parse(""));
            assertThrows(TopicException.class, () -> TopicFilter.parse(null));
        }

        @Test
        @DisplayName("an empty level is a typo and is named as one")
        void emptyLevel() {
            // String.split would drop the trailing one silently, which is why the split here is
            // written by hand.
            for (String bad : List.of("/orders", "orders/", "orders//eu", "/", "orders/eu/")) {
                TopicException e = assertThrows(TopicException.class,
                        () -> TopicAddress.parse(bad), bad + " should be refused");
                assertTrue(e.getMessage().contains("empty level"), e.getMessage());
                assertThrows(TopicException.class, () -> TopicFilter.parse(bad),
                        bad + " should be refused as a filter too");
            }
        }

        @Test
        @DisplayName("'#' anywhere but last is refused rather than narrowed")
        void hashMustBeLast() {
            TopicException e = assertThrows(TopicException.class,
                    () -> TopicFilter.parse("orders/#/new"));
            assertTrue(e.getMessage().contains("last level"), e.getMessage());
            assertThrows(TopicException.class, () -> TopicFilter.parse("#/new"));
        }

        @Test
        @DisplayName("too long and too deep are both refused, with the measurement in the message")
        void bounds() {
            String longAddress = "a".repeat(TopicAddress.MAX_LENGTH + 1);
            TopicException tooLong = assertThrows(TopicException.class,
                    () -> TopicAddress.parse(longAddress));
            assertTrue(tooLong.getMessage().contains(String.valueOf(TopicAddress.MAX_LENGTH)),
                    tooLong.getMessage());

            String deep = String.join("/", java.util.Collections.nCopies(
                    TopicAddress.MAX_LEVELS + 1, "a"));
            TopicException tooDeep = assertThrows(TopicException.class,
                    () -> TopicAddress.parse(deep));
            assertTrue(tooDeep.getMessage().contains("levels deep"), tooDeep.getMessage());
            assertThrows(TopicException.class, () -> TopicFilter.parse(deep));
            assertThrows(TopicException.class,
                    () -> TopicFilter.parse("b".repeat(TopicAddress.MAX_LENGTH + 1)));
        }

        @Test
        @DisplayName("the bounds admit what sits just inside them")
        void boundsAreInclusive() {
            assertTrue(TopicAddress.isValid("a".repeat(TopicAddress.MAX_LENGTH)));
            assertTrue(TopicAddress.isValid(String.join("/",
                    java.util.Collections.nCopies(TopicAddress.MAX_LEVELS, "a"))));
        }

        @Test
        @DisplayName("a filter with no levels at all cannot be built directly either")
        void noLevels() {
            assertThrows(TopicException.class, () -> new TopicFilter(List.of()));
            assertThrows(TopicException.class, () -> new TopicAddress(List.of()));
        }

        @Test
        @DisplayName("isValid answers the same question without the throw")
        void isValid() {
            assertTrue(TopicAddress.isValid("orders/eu"));
            assertFalse(TopicAddress.isValid("orders//eu"));
            assertTrue(TopicFilter.isValid("orders/#"));
            assertFalse(TopicFilter.isValid("orders/#/new"));
        }
    }

    @Nested
    @DisplayName("identity")
    class Identity {

        @Test
        @DisplayName("two filters written the same way are the same filter")
        void equality() {
            assertEquals(TopicFilter.parse("orders/+"), TopicFilter.parse("orders/+"));
            assertEquals(TopicFilter.parse("orders/+").hashCode(),
                    TopicFilter.parse("orders/+").hashCode());
            assertEquals(TopicAddress.parse("orders/eu"), TopicAddress.parse("orders/eu"));
        }

        @Test
        @DisplayName("an address sorts by its text, so a listing is stable")
        void ordering() {
            List<TopicAddress> sorted = new java.util.ArrayList<>(List.of(
                    TopicAddress.parse("orders/eu"),
                    TopicAddress.parse("alerts"),
                    TopicAddress.parse("orders/au")));
            java.util.Collections.sort(sorted);
            assertEquals(List.of("alerts", "orders/au", "orders/eu"),
                    sorted.stream().map(TopicAddress::text).toList());
        }

        @Test
        @DisplayName("toString is the text, because that is what goes in a log line")
        void string() {
            assertEquals("orders/#", TopicFilter.parse("orders/#").toString());
            assertEquals("orders/eu", TopicAddress.parse("orders/eu").toString());
        }
    }
}
