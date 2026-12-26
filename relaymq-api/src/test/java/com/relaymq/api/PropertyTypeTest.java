package com.relaymq.api;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PropertyTypeTest {

    @Test
    @DisplayName("the type codes are the format and must not move")
    void codesAreFixed() {
        // Written into every put record on disk. Renumbering one would make every log already
        // written read its properties as the wrong type -- silently, because the widths of several
        // of these are the same. This test exists so that a renumbering is a failing build rather
        // than a support call.
        assertEquals(1, PropertyType.BOOLEAN.code());
        assertEquals(2, PropertyType.BYTE.code());
        assertEquals(3, PropertyType.SHORT.code());
        assertEquals(4, PropertyType.INT.code());
        assertEquals(5, PropertyType.LONG.code());
        assertEquals(6, PropertyType.FLOAT.code());
        assertEquals(7, PropertyType.DOUBLE.code());
        assertEquals(8, PropertyType.STRING.code());
    }

    @Test
    @DisplayName("no two types share a code")
    void codesAreUnique() {
        Set<Byte> seen = new HashSet<>();
        for (PropertyType type : PropertyType.values()) {
            assertTrue(seen.add(type.code()), type + " reuses a code already taken");
        }
    }

    @Test
    @DisplayName("every code reads back as the type that wrote it")
    void codesRoundTrip() {
        for (PropertyType type : PropertyType.values()) {
            assertEquals(type, PropertyType.ofCode(type.code()));
        }
    }

    @Test
    @DisplayName("an unknown code is refused rather than guessed at")
    void unknownCodeIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> PropertyType.ofCode((byte) 0));
        assertThrows(IllegalArgumentException.class, () -> PropertyType.ofCode((byte) 9));
        assertThrows(IllegalArgumentException.class, () -> PropertyType.ofCode((byte) -1));
    }

    @Test
    @DisplayName("a string is not numeric however numeric it looks")
    void stringIsNotNumeric() {
        // The whole reason the type is carried. If this ever becomes true, "2" > 1 starts being
        // true and the broker stops agreeing with the specification.
        assertFalse(PropertyType.STRING.isNumeric());
        assertFalse(PropertyType.BOOLEAN.isNumeric());
    }

    @Test
    @DisplayName("the six numeric types split into four exact and two approximate")
    void numericTypesAreClassified() {
        assertTrue(PropertyType.BYTE.isExact());
        assertTrue(PropertyType.SHORT.isExact());
        assertTrue(PropertyType.INT.isExact());
        assertTrue(PropertyType.LONG.isExact());
        assertTrue(PropertyType.FLOAT.isNumeric());
        assertTrue(PropertyType.DOUBLE.isNumeric());
        assertFalse(PropertyType.FLOAT.isExact());
        assertFalse(PropertyType.DOUBLE.isExact());
    }

    @Test
    @DisplayName("nothing is exact without also being numeric")
    void exactImpliesNumeric() {
        for (PropertyType type : PropertyType.values()) {
            if (type.isExact()) {
                assertTrue(type.isNumeric(), type + " is exact but not numeric, which cannot be");
            }
        }
    }
}
