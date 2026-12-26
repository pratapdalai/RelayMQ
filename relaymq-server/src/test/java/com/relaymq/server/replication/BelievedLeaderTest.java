package com.relaymq.server.replication;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * What a follower believes about the leadership after a broker has refused to serve it.
 *
 * <p>A fetch is the only thing a follower ever sends, so a refusal is the only news it ever gets.
 * {@code nextTarget} prefers the believed leader over every other peer, which means a
 * name written down here decides where the broker looks next and, if it is wrong and stays wrong,
 * where it looks for ever. The decision is pulled out as a function of the refusal because the loop
 * around it cannot be stopped mid-fetch to be asked what it concluded.
 */
class BelievedLeaderTest {

    private static final String NOT_LEADER =
            "this broker is not the leader of epoch 7; the leader is '";

    @Test
    @DisplayName("a refusal that names somebody else is believed")
    void aRefusalThatNamesSomebodyElseIsBelieved() {
        assertEquals("broker-2",
                ConsensusNode.leaderToBelieveAfter(NOT_LEADER + "broker-2'", "broker-3"),
                "a broker that knows who leads is the fastest way to find them");
    }

    @Test
    @DisplayName("a refusal that names nobody clears the belief")
    void aRefusalThatNamesNobodyClearsTheBelief() {
        assertEquals("", ConsensusNode.leaderToBelieveAfter(
                "this broker is not the leader of epoch 7", "broker-3"));
    }

    /**
     * The hole this class was written for.
     *
     * <p>A broker can refuse a fetch and name itself, and it is not lying when it does: replay takes
     * {@code leaderId} from the {@code EpochBegin} record, so a leader that is restarted comes back
     * up as a follower still naming itself until it has fetched from somebody. Believing that answer
     * sends the follower straight back to the broker that just turned it away, which answers the same
     * way, for ever -- neither of them able to break the loop, because each is reporting the truth as
     * it holds it. "Somewhere else" is the only useful conclusion, and it is the same conclusion as
     * for a refusal that names nobody.
     */
    @Test
    @DisplayName("a refusal that names the refuser clears the belief")
    void aRefusalThatNamesTheRefuserClearsTheBelief() {
        assertEquals("", ConsensusNode.leaderToBelieveAfter(NOT_LEADER + "broker-3'", "broker-3"),
                "a broker that names itself while refusing to serve is no use to go back to");
    }

    @Test
    @DisplayName("an unterminated name is no name")
    void anUnterminatedNameIsNoName() {
        assertEquals("", ConsensusNode.leaderToBelieveAfter(NOT_LEADER + "broker-2", "broker-3"),
                "a truncated message must not be read as a broker called 'broker-2 ...'");
    }

    @Test
    @DisplayName("an empty name is no name")
    void anEmptyNameIsNoName() {
        assertEquals("", ConsensusNode.leaderToBelieveAfter(NOT_LEADER + "'", "broker-3"),
                "a leader known to nobody is named by nobody");
    }
}
