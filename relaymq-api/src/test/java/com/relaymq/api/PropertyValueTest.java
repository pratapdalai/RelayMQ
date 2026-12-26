package com.relaymq.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PropertyValueTest {

    /** One value of every type, for the tests that have to cover all eight. */
    private static List<PropertyValue> oneOfEach() {
        return List.of(
                PropertyValue.of(true),
                PropertyValue.of((byte) -7),
                PropertyValue.of((short) 300),
                PropertyValue.of(70_000),
                PropertyValue.of(5_000_000_000L),
                PropertyValue.of(1.5f),
                PropertyValue.of(2.25d),
                PropertyValue.of("text"));
    }

    @Test
    @DisplayName("every type is represented exactly once")
    void everyTypeHasAValue() {
        assertEquals(PropertyType.values().length, oneOfEach().size());
        assertEquals(PropertyType.values().length,
                oneOfEach().stream().map(PropertyValue::type).distinct().count());
    }

    @Test
    @DisplayName("a factory returns the type it was asked for")
    void factoriesPickTheType() {
        assertEquals(PropertyType.BOOLEAN, PropertyValue.of(true).type());
        assertEquals(PropertyType.BYTE, PropertyValue.of((byte) 1).type());
        assertEquals(PropertyType.SHORT, PropertyValue.of((short) 1).type());
        assertEquals(PropertyType.INT, PropertyValue.of(1).type());
        assertEquals(PropertyType.LONG, PropertyValue.of(1L).type());
        assertEquals(PropertyType.FLOAT, PropertyValue.of(1f).type());
        assertEquals(PropertyType.DOUBLE, PropertyValue.of(1d).type());
        assertEquals(PropertyType.STRING, PropertyValue.of("1").type());
    }

    @Test
    @DisplayName("an int and a long holding the same number are not the same property")
    void widthIsPartOfIdentity() {
        // The distinction a text store cannot make, and the one JMS requires: getIntProperty on a
        // property set with setLongProperty has to fail.
        assertNotEquals(PropertyValue.of(7), PropertyValue.of(7L));
        assertNotEquals(PropertyValue.of(7), PropertyValue.of("7"));
        assertNotEquals(PropertyValue.of(1f), PropertyValue.of(1d));
    }

    @Test
    @DisplayName("text is locale-independent")
    void textDoesNotFollowTheLocale() {
        Locale was = Locale.getDefault();
        try {
            // A locale whose decimal separator is a comma. A value rendered with a formatter would
            // come out "2,25" here and be unreadable to a broker running anywhere else.
            Locale.setDefault(Locale.GERMANY);
            assertEquals("2.25", PropertyValue.of(2.25d).text());
            assertEquals("1.5", PropertyValue.of(1.5f).text());
        } finally {
            Locale.setDefault(was);
        }
    }

    @Test
    @DisplayName("text renders each type as itself")
    void textRendersEachType() {
        assertEquals("true", PropertyValue.of(true).text());
        assertEquals("-7", PropertyValue.of((byte) -7).text());
        assertEquals("300", PropertyValue.of((short) 300).text());
        assertEquals("70000", PropertyValue.of(70_000).text());
        assertEquals("5000000000", PropertyValue.of(5_000_000_000L).text());
        assertEquals("text", PropertyValue.of("text").text());
    }

    @Test
    @DisplayName("boxed gives the Java object a JMS client expects")
    void boxedGivesTheJavaType() {
        assertEquals(Boolean.TRUE, PropertyValue.of(true).boxed());
        assertEquals(Byte.valueOf((byte) -7), PropertyValue.of((byte) -7).boxed());
        assertEquals(Short.valueOf((short) 300), PropertyValue.of((short) 300).boxed());
        assertEquals(Integer.valueOf(70_000), PropertyValue.of(70_000).boxed());
        assertEquals(Long.valueOf(5_000_000_000L), PropertyValue.of(5_000_000_000L).boxed());
        assertEquals(Float.valueOf(1.5f), PropertyValue.of(1.5f).boxed());
        assertEquals(Double.valueOf(2.25d), PropertyValue.of(2.25d).boxed());
        assertEquals("text", PropertyValue.of("text").boxed());
    }

    @Test
    @DisplayName("ofObject accepts the eight property types and refuses the rest")
    void ofObjectCoversTheEight() {
        for (PropertyValue value : oneOfEach()) {
            assertEquals(value, PropertyValue.ofObject(value.boxed()),
                    "a value boxed and unboxed should be the value it started as");
        }
        assertThrows(IllegalArgumentException.class, () -> PropertyValue.ofObject(List.of()));
        assertThrows(NullPointerException.class, () -> PropertyValue.ofObject(null));
    }

    @Test
    @DisplayName("the four exact types report an integer value")
    void exactTypesHaveAnIntegerValue() {
        assertEquals(-7L, PropertyValue.of((byte) -7).asExact());
        assertEquals(300L, PropertyValue.of((short) 300).asExact());
        assertEquals(70_000L, PropertyValue.of(70_000).asExact());
        assertEquals(5_000_000_000L, PropertyValue.of(5_000_000_000L).asExact());
    }

    @Test
    @DisplayName("asking a non-exact value for an integer is a programming error, not bad data")
    void asExactRefusesTheOthers() {
        for (PropertyValue value : oneOfEach()) {
            if (!value.type().isExact()) {
                assertThrows(IllegalStateException.class, value::asExact,
                        value.type() + " has no integer value");
            }
        }
    }

    @Test
    @DisplayName("all six numeric types widen to a double, and the other two refuse")
    void approximateCoversEveryNumericType() {
        for (PropertyValue value : oneOfEach()) {
            if (value.type().isNumeric()) {
                assertEquals(Double.parseDouble(value.text()), value.asApproximate(),
                        value.type() + " should widen to the number its text shows");
            } else {
                assertThrows(IllegalStateException.class, value::asApproximate);
            }
        }
    }

    @Test
    @DisplayName("a string property's value may not be null")
    void stringValueRejectsNull() {
        // An absent property and one whose value is null would otherwise be two ways to say the same
        // thing, and a selector has to tell "unset" from "set to nothing".
        assertThrows(NullPointerException.class, () -> new PropertyValue.StringValue(null));
    }

    @Test
    @DisplayName("toText renders a whole map and keeps its order")
    void toTextRendersTheMap() {
        Map<String, PropertyValue> values = new LinkedHashMap<>();
        values.put("urgent", PropertyValue.of(true));
        values.put("retries", PropertyValue.of(3));
        values.put("customer", PropertyValue.of("ACME"));

        Map<String, String> text = PropertyValue.toText(values);

        assertEquals(Map.of("urgent", "true", "retries", "3", "customer", "ACME"), text);
        assertEquals(List.of("urgent", "retries", "customer"), List.copyOf(text.keySet()),
                "order is kept, because a browse shows properties in the order they were set");
    }

    @Test
    @DisplayName("ofText reads every value as the string it is, not as the number it looks like")
    void ofTextDoesNotGuess() {
        Map<String, PropertyValue> values = PropertyValue.ofText(Map.of("retries", "3"));

        assertEquals(PropertyValue.of("3"), values.get("retries"));
        assertTrue(values.get("retries").type() == PropertyType.STRING,
                "guessing a type from text is how a selector comes to disagree with the sender");
    }

    @Test
    @DisplayName("an empty map survives both directions")
    void emptyMapsAreFine() {
        assertEquals(Map.of(), PropertyValue.toText(Map.of()));
        assertEquals(Map.of(), PropertyValue.ofText(Map.of()));
    }
}
