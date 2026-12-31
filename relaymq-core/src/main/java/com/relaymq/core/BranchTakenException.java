package com.relaymq.core;

/**
 * A transaction cannot be prepared, because another has the branch name it asked for: one that is
 * prepared under it, or one whose prepare is still on its way to the disk.
 *
 * <p>It carries which one, found under the same lock as the refusal. Asked for afterwards the answer may
 * be a different one, or none: a prepare that is under way is not listed, and may fail. The message
 * leaves it out, because that is what the client is told and the number is somebody else's.
 */
public final class BranchTakenException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final long holder;

    public BranchTakenException(String message, long holder) {
        super(message);
        this.holder = holder;
    }

    /** The transaction that has the name, for the operator and not for the client. */
    public long holder() {
        return holder;
    }
}
