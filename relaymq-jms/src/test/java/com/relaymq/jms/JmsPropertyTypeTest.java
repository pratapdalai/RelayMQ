package com.relaymq.jms;

import com.relaymq.api.PropertyValue;
import jakarta.jms.MessageFormatException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The property conversion table from the Jakarta Messaging specification.
 *
 * <p>No broker here on purpose. Every one of these is a question about one message object, and a
 * suite that started a broker to ask them would be eight more brokers competing with the cluster
 * suites for the same wall clock -- which is how milestone 29 broke two suites it never touched.
 */
class JmsPropertyTypeTest {

    private static AbstractJmsMessage message() {
        return new RelayMqTextMessage();
    }

    @Test
    @DisplayName("a property keeps the type it was set with, all the way to the wire")
    void typesReachTheWire() throws Exception {
        AbstractJmsMessage message = message();
        message.setBooleanProperty("urgent", true);
        message.setByteProperty("tier", (byte) 2);
        message.setShortProperty("region", (short) 300);
        message.setIntProperty("retries", 3);
        message.setLongProperty("account", 5_000_000_000L);
        message.setFloatProperty("ratio", 1.5f);
        message.setDoubleProperty("total", 2.25d);
        message.setStringProperty("customer", "ACME");

        Map<String, PropertyValue> wire = message.wireProperties();

        assertEquals(PropertyValue.of(true), wire.get("urgent"));
        assertEquals(PropertyValue.of((byte) 2), wire.get("tier"));
        assertEquals(PropertyValue.of((short) 300), wire.get("region"));
        assertEquals(PropertyValue.of(3), wire.get("retries"));
        assertEquals(PropertyValue.of(5_000_000_000L), wire.get("account"));
        assertEquals(PropertyValue.of(1.5f), wire.get("ratio"));
        assertEquals(PropertyValue.of(2.25d), wire.get("total"));
        assertEquals(PropertyValue.of("ACME"), wire.get("customer"));
    }

    @Test
    @DisplayName("the specification's own worked example: a string is not a number")
    void aStringPropertyIsNotANumber() throws Exception {
        // From the message selector section of the specification. These two messages were
        // indistinguishable while properties were text, and a selector of "NumberOfOrders > 1" has
        // to be false for the first and true for the second.
        AbstractJmsMessage asText = message();
        asText.setStringProperty("NumberOfOrders", "2");
        AbstractJmsMessage asNumber = message();
        asNumber.setIntProperty("NumberOfOrders", 2);

        assertEquals(PropertyValue.of("2"), asText.wireProperties().get("NumberOfOrders"));
        assertEquals(PropertyValue.of(2), asNumber.wireProperties().get("NumberOfOrders"));
        assertFalse(asText.wireProperties().get("NumberOfOrders").type().isNumeric());
        assertTrue(asNumber.wireProperties().get("NumberOfOrders").type().isNumeric());
    }

    @Test
    @DisplayName("an integer widens on the way out but never narrows")
    void integersWiden() throws Exception {
        AbstractJmsMessage message = message();
        message.setShortProperty("n", (short) 300);

        assertEquals(300, message.getShortProperty("n"));
        assertEquals(300, message.getIntProperty("n"));
        assertEquals(300L, message.getLongProperty("n"));
        // A short does not narrow to a byte, even when the value would fit: the table allows byte
        // only from a byte or a string.
        assertThrows(MessageFormatException.class, () -> message.getByteProperty("n"));
    }

    @Test
    @DisplayName("an int set as an int cannot be read as a boolean or a float")
    void conversionsOutsideTheTableAreRefused() throws Exception {
        AbstractJmsMessage message = message();
        message.setIntProperty("retries", 3);

        assertThrows(MessageFormatException.class, () -> message.getFloatProperty("retries"));
        // getBooleanProperty does not throw for a mismatch; the specification has it behave as
        // Boolean.valueOf would on something that is not "true", which is false.
        assertFalse(message.getBooleanProperty("retries"));
    }

    @Test
    @DisplayName("a long cannot be read as an int, which is the distinction text could not keep")
    void aLongIsNotAnInt() throws Exception {
        AbstractJmsMessage message = message();
        message.setLongProperty("account", 7L);

        assertEquals(7L, message.getLongProperty("account"));
        assertThrows(MessageFormatException.class, () -> message.getIntProperty("account"));
        assertThrows(MessageFormatException.class, () -> message.getShortProperty("account"));
    }

    @Test
    @DisplayName("a float widens to a double and a double does not narrow")
    void floatsWiden() throws Exception {
        AbstractJmsMessage asFloat = message();
        asFloat.setFloatProperty("ratio", 1.5f);
        AbstractJmsMessage asDouble = message();
        asDouble.setDoubleProperty("ratio", 1.5d);

        assertEquals(1.5f, asFloat.getFloatProperty("ratio"));
        assertEquals(1.5d, asFloat.getDoubleProperty("ratio"));
        assertEquals(1.5d, asDouble.getDoubleProperty("ratio"));
        assertThrows(MessageFormatException.class, () -> asDouble.getFloatProperty("ratio"));
    }

    @Test
    @DisplayName("every type reads as a string, which is the one row with no exceptions")
    void everythingReadsAsAString() throws Exception {
        AbstractJmsMessage message = message();
        message.setBooleanProperty("a", true);
        message.setIntProperty("b", 3);
        message.setDoubleProperty("c", 2.25d);

        assertEquals("true", message.getStringProperty("a"));
        assertEquals("3", message.getStringProperty("b"));
        assertEquals("2.25", message.getStringProperty("c"));
    }

    @Test
    @DisplayName("a string parses into any numeric type it fits")
    void stringsStillParse() throws Exception {
        // The other direction of the table, and the behaviour that kept working through the change:
        // a property set as text may be read as a number. It is only the reverse that is refused.
        AbstractJmsMessage message = message();
        message.setStringProperty("n", "42");

        assertEquals((byte) 42, message.getByteProperty("n"));
        assertEquals((short) 42, message.getShortProperty("n"));
        assertEquals(42, message.getIntProperty("n"));
        assertEquals(42L, message.getLongProperty("n"));
        assertEquals(42f, message.getFloatProperty("n"));
        assertEquals(42d, message.getDoubleProperty("n"));
    }

    @Test
    @DisplayName("a string that will not fit the type asked for is refused")
    void stringsOutOfRangeAreRefused() throws Exception {
        AbstractJmsMessage message = message();
        message.setStringProperty("n", "300");

        assertEquals(300, message.getIntProperty("n"));
        assertThrows(MessageFormatException.class, () -> message.getByteProperty("n"));
    }

    @Test
    @DisplayName("getObjectProperty gives back the Java type that was set")
    void objectPropertyKeepsTheType() throws Exception {
        AbstractJmsMessage message = message();
        message.setIntProperty("retries", 3);
        message.setStringProperty("customer", "ACME");
        message.setBooleanProperty("urgent", true);

        assertEquals(Integer.valueOf(3), message.getObjectProperty("retries"));
        assertEquals("ACME", message.getObjectProperty("customer"));
        assertEquals(Boolean.TRUE, message.getObjectProperty("urgent"));
    }

    @Test
    @DisplayName("setObjectProperty stores the object's own type and refuses anything else")
    void setObjectPropertyIsTyped() throws Exception {
        AbstractJmsMessage message = message();
        message.setObjectProperty("retries", 3);
        message.setObjectProperty("total", 2.25d);

        assertEquals(PropertyValue.of(3), message.wireProperties().get("retries"));
        assertEquals(PropertyValue.of(2.25d), message.wireProperties().get("total"));
        assertThrows(MessageFormatException.class,
                () -> message.setObjectProperty("bad", Map.of()));
    }

    @Test
    @DisplayName("a null value removes the property, as the specification requires")
    void nullRemoves() throws Exception {
        AbstractJmsMessage message = message();
        message.setIntProperty("retries", 3);
        assertTrue(message.propertyExists("retries"));

        message.setObjectProperty("retries", null);

        assertFalse(message.propertyExists("retries"));
    }

    @Test
    @DisplayName("an absent property reads as false rather than failing")
    void absentBooleanIsFalse() {
        assertFalse(message().getBooleanProperty("never-set"));
    }

    @Test
    @DisplayName("typed properties survive the trip through the wire format and back")
    void propertiesSurviveTheWire() throws Exception {
        AbstractJmsMessage sent = message();
        sent.setIntProperty("retries", 3);
        sent.setDoubleProperty("total", 2.25d);
        sent.setBooleanProperty("urgent", true);
        sent.setStringProperty("customer", "ACME");

        AbstractJmsMessage received = message();
        received.readWireProperties(sent.wireProperties());

        assertEquals(3, received.getIntProperty("retries"));
        assertEquals(2.25d, received.getDoubleProperty("total"));
        assertTrue(received.getBooleanProperty("urgent"));
        assertEquals("ACME", received.getStringProperty("customer"));
        assertThrows(MessageFormatException.class, () -> received.getIntProperty("total"));
    }
}
