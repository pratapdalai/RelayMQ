package com.relaymq.api.txn;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The branch name, which is a map key, a log field and something an operator types. */
class XidTest {

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static Xid xid(String global, String branch) {
        return new Xid(1, bytes(global), bytes(branch));
    }

    @Test
    @DisplayName("two identifiers with the same bytes are the same key")
    void equalByValue() {
        Map<Xid, String> prepared = new HashMap<>();
        prepared.put(xid("global-1", "branch-a"), "txn 7");

        // The whole reason this is not a record. A transaction manager that prepared a branch and
        // comes back to commit it builds the identifier again from its own records, so the lookup
        // has to succeed on bytes rather than on which array object it happens to hold.
        assertEquals("txn 7", prepared.get(xid("global-1", "branch-a")));
        assertEquals(xid("global-1", "branch-a").hashCode(), xid("global-1", "branch-a").hashCode());
    }

    @Test
    @DisplayName("the format id, the global id and the branch all tell identifiers apart")
    void everyFieldCounts() {
        assertNotEquals(xid("global-1", "branch-a"), xid("global-1", "branch-b"));
        assertNotEquals(xid("global-1", "branch-a"), xid("global-2", "branch-a"));
        assertNotEquals(new Xid(1, bytes("g"), bytes("b")), new Xid(2, bytes("g"), bytes("b")));
        assertNotEquals(xid("global-1", "branch-a"), "1:...");
    }

    @Test
    @DisplayName("a caller cannot rename a branch by keeping the array it passed")
    void copiesTheArraysIn() {
        byte[] global = bytes("global-1");
        Xid branch = new Xid(1, global, bytes("branch-a"));
        global[0] = 'X';

        assertEquals(xid("global-1", "branch-a"), branch,
                "the identifier changed under a map that is already keyed on it");
    }

    @Test
    @DisplayName("a caller cannot rename a branch by writing to what it was given")
    void copiesTheArraysOut() {
        Xid branch = xid("global-1", "branch-a");
        branch.globalTransactionId()[0] = 'X';
        branch.branchQualifier()[0] = 'X';

        assertEquals(xid("global-1", "branch-a"), branch);
        assertArrayEquals(bytes("global-1"), branch.globalTransactionId());
    }

    @Test
    @DisplayName("the canonical form round-trips through parse")
    void roundTripsThroughText() {
        Xid branch = new Xid(131077, bytes("global-1"), bytes("branch-a"));

        assertEquals(branch, Xid.parse(branch.canonical()));
        assertEquals("131077:676c6f62616c2d31:6272616e63682d61", branch.canonical());
    }

    @Test
    @DisplayName("an identifier with no branch qualifier round-trips too")
    void roundTripsWithAnEmptyBranch() {
        Xid branch = new Xid(0, bytes("global-1"), new byte[0]);

        // The trailing field is empty and must still be a field: a transaction manager running one
        // branch per global transaction has nothing to qualify, and that is ordinary.
        assertEquals("0:676c6f62616c2d31:", branch.canonical());
        assertEquals(branch, Xid.parse(branch.canonical()));
        assertEquals(0, Xid.parse(branch.canonical()).branchQualifier().length);
    }

    @Test
    @DisplayName("a negative format id survives the text form")
    void roundTripsANegativeFormatId() {
        // -1 is what the JTA specification calls a null Xid's format, and a transaction manager may
        // pass any int it likes. Parsing has to accept the minus sign the canonical form writes.
        Xid branch = new Xid(-1, bytes("g"), bytes("b"));
        assertEquals("-1:67:62", branch.canonical());
        assertEquals(branch, Xid.parse(branch.canonical()));
    }

    @Test
    @DisplayName("an empty global transaction id is refused")
    void refusesAnEmptyGlobalId() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> new Xid(1, new byte[0], bytes("branch-a")));
        assertTrue(thrown.getMessage().contains("global transaction id"), thrown.getMessage());
    }

    @Test
    @DisplayName("an identifier longer than XA allows is refused")
    void refusesAnOversizedIdentifier() {
        assertThrows(IllegalArgumentException.class,
                () -> new Xid(1, new byte[Xid.MAX_ID_LENGTH + 1], bytes("b")));
        assertThrows(IllegalArgumentException.class,
                () -> new Xid(1, bytes("g"), new byte[Xid.MAX_ID_LENGTH + 1]));

        // Exactly at the limit is allowed; the limit is XA's and not an off-by-one of this broker's.
        Xid atTheLimit = new Xid(1, new byte[Xid.MAX_ID_LENGTH], new byte[Xid.MAX_ID_LENGTH]);
        assertEquals(Xid.MAX_ID_LENGTH, atTheLimit.globalTransactionId().length);
        assertEquals(Xid.MAX_ID_LENGTH, atTheLimit.branchQualifier().length);
    }

    @Test
    @DisplayName("a missing identifier is refused rather than treated as empty")
    void refusesNullIdentifiers() {
        assertThrows(IllegalArgumentException.class, () -> new Xid(1, null, bytes("b")));
        assertThrows(IllegalArgumentException.class, () -> new Xid(1, bytes("g"), null));
        assertThrows(IllegalArgumentException.class, () -> Xid.parse(null));
    }

    @Test
    @DisplayName("text that is not a branch identifier is refused with the form it should take")
    void refusesMalformedText() {
        for (String bad : new String[] {"", "1", "1:ab", "1:ab:cd:ef", "x:ab:cd", "1:zz:cd",
                "1:abc:cd"}) {
            IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                    () -> Xid.parse(bad), "accepted '" + bad + "'");
            assertTrue(thrown.getMessage().contains(bad),
                    "the message should quote what was given: " + thrown.getMessage());
        }
    }

    @Test
    @DisplayName("surrounding space in a typed identifier is ignored")
    void ignoresSurroundingSpace() {
        assertEquals(xid("g", "b"), Xid.parse(" 1 : 67 : 62 "));
    }

    @Test
    @DisplayName("toString shows the canonical form, because that is what gets pasted into a tool")
    void readableInALogLine() {
        Xid branch = xid("global-1", "branch-a");
        assertEquals("Xid[" + branch.canonical() + "]", branch.toString());
    }

    @Test
    @DisplayName("an identifier equals itself")
    void equalsItself() {
        Xid branch = xid("g", "b");
        assertSame(branch, branch);
        assertEquals(branch, branch);
    }
}
