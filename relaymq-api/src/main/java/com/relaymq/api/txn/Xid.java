package com.relaymq.api.txn;

import java.util.Arrays;
import java.util.HexFormat;

/**
 * The name a transaction manager gives one branch of a distributed transaction.
 *
 * <p>Three fields, as X/Open XA defines them and as {@code javax.transaction.xa.Xid} exposes them: a
 * format identifier, a global transaction identifier shared by every branch of the same distributed
 * transaction, and a branch qualifier that distinguishes this broker's branch from the database's.
 * Both identifiers are at most 64 bytes, which is XA's limit and not this broker's choice.
 *
 * <h2>Why this is shared vocabulary and not the JMS provider's own type</h2>
 *
 * <p>Because everything touches it. A prepared transaction outlives the connection that prepared it
 * and usually the process that did, so the only thing that can reunite a recovering transaction
 * manager with the branch it left in doubt is a name written down: in the log, on the wire, in the
 * administration API, and on a console. Four layers, one name, and no two of them may disagree about
 * what it is -- which is what a type per layer and a conversion between each pair would guarantee.
 *
 * <p>It carries no behaviour of any of those layers. It is three fields, a text form and value
 * equality, which is the most a name can be and still be nobody's property in particular.
 *
 * <h2>A value, with the copying that implies</h2>
 *
 * <p>This is not a record, because a record holding {@code byte[]} compares by array identity: two
 * identifiers with the same bytes would be different keys in the map of prepared transactions, and a
 * transaction manager asking to commit the branch it prepared would be told there is no such branch.
 * The arrays are copied in and copied out for the same reason — a caller that kept a reference to
 * the array it passed could otherwise rename a prepared transaction after the fact, and the name in
 * memory would stop matching the one in the log.
 */
public final class Xid {

    /** XA's limit on each identifier, in bytes. */
    public static final int MAX_ID_LENGTH = 64;

    private static final HexFormat HEX = HexFormat.of();

    private final int formatId;
    private final byte[] globalTransactionId;
    private final byte[] branchQualifier;

    public Xid(int formatId, byte[] globalTransactionId, byte[] branchQualifier) {
        this.globalTransactionId = require(globalTransactionId, "global transaction id");
        this.branchQualifier = require(branchQualifier, "branch qualifier");
        if (this.globalTransactionId.length == 0) {
            // A branch qualifier may be empty -- a transaction manager that runs one branch per
            // global transaction has nothing to qualify. A global id may not: it is the only thing
            // tying this broker's branch to anybody else's, and an empty one would make every such
            // transaction the same transaction.
            throw new IllegalArgumentException("a global transaction id may not be empty");
        }
        this.formatId = formatId;
    }

    private static byte[] require(byte[] id, String what) {
        if (id == null) {
            throw new IllegalArgumentException("a " + what + " is required");
        }
        if (id.length > MAX_ID_LENGTH) {
            throw new IllegalArgumentException("a " + what + " may be at most " + MAX_ID_LENGTH
                    + " bytes, got " + id.length);
        }
        return id.clone();
    }

    public int formatId() {
        return formatId;
    }

    public byte[] globalTransactionId() {
        return globalTransactionId.clone();
    }

    public byte[] branchQualifier() {
        return branchQualifier.clone();
    }

    /**
     * The canonical text form: {@code formatId:globalTransactionId:branchQualifier}, the two
     * identifiers in lower-case hex.
     *
     * <p>Hex rather than base64 because an operator reads these. They appear in the audit log, in
     * the administration API, and on a console beside a button that commits or rolls back somebody's
     * half-finished distributed transaction, and the one thing that must never happen there is
     * resolving the wrong branch because two names looked alike. Hex of a 64-byte identifier is long
     * and dull and differs visibly wherever the bytes differ.
     *
     * <p>Parsed back by {@link #parse(String)}, so the form an operator is shown is the form they
     * can hand to the tool that resolves it.
     */
    public String canonical() {
        return formatId + ":" + HEX.formatHex(globalTransactionId)
                + ":" + HEX.formatHex(branchQualifier);
    }

    /**
     * Reads back what {@link #canonical()} wrote.
     *
     * @throws IllegalArgumentException if it is not that, which is a mistyped argument rather than a
     *                                 corrupt log -- so it says what the form should look like
     */
    public static Xid parse(String canonical) {
        if (canonical == null) {
            throw new IllegalArgumentException("a transaction identifier is required");
        }
        // Limit of -1 so a trailing empty branch qualifier is a field rather than dropped: an Xid
        // with no branch qualifier is ordinary, and "1:ab:" must not parse as two fields.
        String[] fields = canonical.split(":", -1);
        if (fields.length != 3) {
            throw new IllegalArgumentException("a transaction identifier is "
                    + "'formatId:globalTransactionIdHex:branchQualifierHex', not '" + canonical + "'");
        }
        try {
            return new Xid(Integer.parseInt(fields[0].strip()),
                    HEX.parseHex(fields[1].strip()), HEX.parseHex(fields[2].strip()));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("could not read the transaction identifier '"
                    + canonical + "': " + e.getMessage(), e);
        }
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Xid xid
                && formatId == xid.formatId
                && Arrays.equals(globalTransactionId, xid.globalTransactionId)
                && Arrays.equals(branchQualifier, xid.branchQualifier);
    }

    @Override
    public int hashCode() {
        int result = Integer.hashCode(formatId);
        result = 31 * result + Arrays.hashCode(globalTransactionId);
        return 31 * result + Arrays.hashCode(branchQualifier);
    }

    @Override
    public String toString() {
        return "Xid[" + canonical() + "]";
    }
}
