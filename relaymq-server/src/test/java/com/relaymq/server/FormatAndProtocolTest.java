package com.relaymq.server;

import com.relaymq.core.wal.LogSegment;
import com.relaymq.protocol.Protocol;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The one thing the log format and the wire protocol owe each other.
 *
 * <p>They are versioned separately and almost never have to move together. This is the exception,
 * and it is a debt to two releases that are already out. Here, in the one module that can see both
 * numbers.
 */
class FormatAndProtocolTest {

    /** What 0.1.0 and 0.1.1 write and speak. They are published; these do not change. */
    private static final int LOG_FORMAT_OF_0_1 = 1;
    private static final int PROTOCOL_OF_0_1 = 12;

    @Test
    @DisplayName("a build writing a log format 0.1.x cannot read speaks a protocol 0.1.x cannot join")
    void aNewLogFormatKeepsA01ReplicaAway() {
        // A replica from this build on refuses a leader's record it cannot read. A 0.1.x replica
        // was released before that check: it stops at a record type it does not know, and reads a
        // record with a field appended straight through, short, into a segment whose header says
        // format 1. Nothing in 0.1.x can be changed now, so what keeps it from following a leader
        // that writes a later format is the handshake -- which requires equal protocol versions,
        // and which a replica treats as final.
        if (LogSegment.FORMAT_VERSION > LOG_FORMAT_OF_0_1) {
            assertTrue(Protocol.VERSION > PROTOCOL_OF_0_1, "This build writes log format "
                    + LogSegment.FORMAT_VERSION + " and still speaks protocol " + Protocol.VERSION
                    + ", so a 0.1.x broker can connect to it as a replica and will misread what it"
                    + " is sent. Raise Protocol.VERSION in the same release; the README explains"
                    + " under Upgrading.");
        }
    }
}
