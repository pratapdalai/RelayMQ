package com.relaymq.amqp.message;

import com.relaymq.amqp.codec.Described;
import com.relaymq.amqp.codec.ULong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** How a client's outcome becomes an acknowledgement, a redelivery, or a dead letter. */
class DeliveryStateTest {

    @Test
    @DisplayName("accepted means handled")
    void acceptedIsAnAcknowledgement() {
        DeliveryState.Outcome outcome = DeliveryState.outcomeOf(DeliveryState.ACCEPTED);
        assertTrue(outcome.isAccepted());
        assertFalse(outcome.isRejected());
    }

    @Test
    @DisplayName("released returns the message without blaming the consumer")
    void releasedDoesNotAdvanceTheBackoutCount() {
        DeliveryState.Outcome outcome = DeliveryState.outcomeOf(DeliveryState.RELEASED);
        assertFalse(outcome.isAccepted());
        assertFalse(outcome.deliveryFailed(),
                "released is 'I did not take it', not 'I tried and failed'");
    }

    @Test
    @DisplayName("modified carries the two flags that decide what happens next")
    void modifiedCarriesItsFlags() {
        DeliveryState.Outcome tried = DeliveryState.outcomeOf(
                DeliveryState.modified(true, false, null));
        assertTrue(tried.deliveryFailed());
        assertFalse(tried.undeliverableHere());

        DeliveryState.Outcome elsewhere = DeliveryState.outcomeOf(
                DeliveryState.modified(true, true, null));
        assertTrue(elsewhere.undeliverableHere());
    }

    @Test
    @DisplayName("rejected is a failure, which is what sends a message towards the dead letter queue")
    void rejectedCountsAsAFailure() {
        DeliveryState.Outcome outcome = DeliveryState.outcomeOf(
                DeliveryState.rejected(com.relaymq.amqp.transport.AmqpError.of(
                        com.relaymq.amqp.transport.AmqpError.DECODE_ERROR, "cannot parse")));
        assertTrue(outcome.isRejected());
        assertTrue(outcome.deliveryFailed());
    }

    @Test
    @DisplayName("an unrecognised state is treated as released, which is the safe reading")
    void unknownStatesReleaseRatherThanAcknowledge() {
        // Guessing 'accepted' would throw a message away on the strength of a frame nobody here
        // understood; releasing it only costs a redelivery.
        DeliveryState.Outcome outcome =
                DeliveryState.outcomeOf(new Described(ULong.of(0x7FL), List.of()));
        assertFalse(outcome.isAccepted());
        assertEquals(DeliveryState.RELEASED_CODE, outcome.code());

        assertFalse(DeliveryState.outcomeOf(null).isAccepted());
        assertFalse(DeliveryState.outcomeOf("nonsense").isAccepted());
    }

    @Test
    @DisplayName("received is progress on a partial delivery, not an outcome")
    void receivedIsNotAnOutcome() {
        DeliveryState.Outcome outcome =
                DeliveryState.outcomeOf(new Described(ULong.of(DeliveryState.RECEIVED_CODE), List.of()));
        assertEquals(DeliveryState.RECEIVED_CODE, outcome.code());
        assertFalse(outcome.isAccepted());
    }
}
