package com.relaymq.core.wal;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * The identity a sender gives one delivery, so that a resend can be told from a second message.
 *
 * <h2>What problem this solves</h2>
 *
 * <p>A producer sends a message and the acknowledgement does not arrive. It cannot tell whether the
 * broker stored the message and the answer was lost, or whether the message was lost; and it has to
 * choose between resending — risking a duplicate — and not resending — risking a loss. No amount of
 * care on the producer's side resolves this, because the information it needs is on the broker.
 *
 * <p>A consumer has a way out of the matching problem: it can discard a message it has seen before,
 * because {@code Message.id()} is stable across redeliveries. A producer has no equivalent, because
 * only the broker knows what it already holds. So the broker has to remember, and this is what it
 * remembers by.
 *
 * <h2>What it is</h2>
 *
 * <p>Three opaque parts: the <em>sender</em>, the <em>link</em> it sent on, and the <em>tag</em> it
 * gave that delivery. The core attaches no meaning to any of them; it compares them. AMQP 1.0
 * supplies all three — a container id together with the user and the queue, a link name and a
 * delivery tag — which is why this exists in the shape it does, but nothing here is AMQP, and the
 * native protocol could use the same mechanism by filling the same three fields.
 *
 * <p>A tag only has to be unique among the deliveries a link has <em>not settled</em>. So a key is
 * not a permanent name for a message: it is a claim ticket, valid until the sender gives it up, and
 * reusable afterwards. That is why settlement is recorded rather than inferred — see
 * {@code QueueManager.settleDelivery}.
 */
public record DeliveryKey(String sender, String link, byte[] tag) {

    /** The longest tag that will be accepted. AMQP's own limit is 32 bytes. */
    public static final int MAX_TAG_BYTES = 32;

    public DeliveryKey {
        Objects.requireNonNull(sender, "sender");
        Objects.requireNonNull(link, "link");
        Objects.requireNonNull(tag, "tag");
        if (tag.length == 0 || tag.length > MAX_TAG_BYTES) {
            throw new IllegalArgumentException("a delivery tag must be 1 to " + MAX_TAG_BYTES
                    + " bytes, not " + tag.length);
        }
        tag = tag.clone();
    }

    public static DeliveryKey of(String sender, String link, byte[] tag) {
        return new DeliveryKey(sender, link, tag);
    }

    @Override
    public byte[] tag() {
        return tag.clone();
    }

    /** The tag without a defensive copy, for callers that only read it. */
    public byte[] tagNoCopy() {
        return tag;
    }

    // Value equality, by hand because an array's own equals is identity. This is the whole point of
    // the type: a key arriving on a second connection has to equal the one recorded on the first.
    @Override
    public boolean equals(Object other) {
        return other instanceof DeliveryKey key
                && sender.equals(key.sender)
                && link.equals(key.link)
                && Arrays.equals(tag, key.tag);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * sender.hashCode() + link.hashCode()) + Arrays.hashCode(tag);
    }

    @Override
    public String toString() {
        return sender + "/" + link + "/" + HexFormat.of().formatHex(tag);
    }
}
