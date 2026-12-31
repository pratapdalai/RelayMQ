package com.relaymq.protocol;

/**
 * Why a request failed.
 *
 * <p>Codes are part of the wire contract and are never renumbered; a new failure mode gets a new
 * code. Clients are expected to switch on the code and use the accompanying text only for logging,
 * which is why the text is free-form and the code is not.
 */
public enum ErrorCode {

    /** The frame could not be parsed, or broke a rule of the protocol. */
    PROTOCOL_ERROR(1),

    /** The client asked for a protocol version this server does not speak. */
    UNSUPPORTED_VERSION(2),

    /** A request arrived before the connection was established with a {@code Connect}. */
    NOT_CONNECTED(3),

    /** No queue of that name exists. */
    UNKNOWN_QUEUE(4),

    /** A queue of that name already exists. */
    QUEUE_EXISTS(5),

    /** No open transaction with that id belongs to this session. */
    UNKNOWN_TRANSACTION(6),

    /** The request was well formed but its values were not acceptable. */
    INVALID_ARGUMENT(7),

    /** The broker failed while handling a valid request. */
    INTERNAL_ERROR(8),

    /** The broker could not make the change durable; the request did not take effect. */
    STORAGE_FAILURE(9),

    /**
     * The lease had already lapsed, so the acknowledgement had no effect and the message has been
     * handed to another consumer.
     *
     * <p>Its own code because the client's correct response is specific: the work it just finished
     * will be done again by somebody else, which it may need to account for, and no amount of
     * retrying this acknowledgement will change that.
     */
    LEASE_LAPSED(10),

    /**
     * The credentials were not accepted.
     *
     * <p>One code for every way authentication can fail: an unknown user, a wrong password and a
     * mechanism the broker will not honour are answered identically, because telling them apart
     * would let an attacker enumerate user names without ever guessing a password.
     *
     * <p>Also sent, under correlation id 0 and just before the connection is closed, to a client that
     * was let in and whose user has since been removed from the user file or changed in it.
     */
    AUTHENTICATION_FAILED(11),

    /**
     * The caller is known, but is not permitted this operation on this queue.
     *
     * <p>Returned before the broker looks at whether the queue exists, so that a caller who is not
     * permitted a queue cannot use the difference between this and {@link #UNKNOWN_QUEUE} to
     * discover which queues are there.
     */
    NOT_AUTHORIZED(12),

    /**
     * The operation needs an encrypted connection and this one is not.
     *
     * <p>A password sent over a plaintext socket is readable by anything on the path, so the broker
     * refuses it rather than accept a credential it has just helped leak.
     */
    TLS_REQUIRED(13),

    /**
     * Sent to a broker that is a replica of another.
     *
     * <p>Carries the leader's identity in its message where the follower knows it, so a client can
     * be pointed somewhere useful rather than left to retry against a broker that will refuse it
     * again.
     */
    NOT_LEADER(14),

    /**
     * The write is durable here but has not reached as many replicas as this broker requires.
     *
     * <p>Deliberately not reported as success. A broker configured to need replicas has been told
     * that surviving the loss of this machine is part of what {@code put} means, and answering
     * {@code PutAccepted} when that has not happened would be the one lie the protocol must not
     * tell. The message may still be delivered — it is on this broker's disk — so a producer that
     * retries should expect a duplicate rather than assume nothing happened.
     */
    NOT_REPLICATED(15),

    /**
     * The message selector could not be parsed.
     *
     * <p>Its own code rather than {@link #INVALID_ARGUMENT} because the client's correct response is
     * specific and JMS names it: {@code InvalidSelectorException}, raised where the consumer was
     * created. Retrying is pointless and the text says where in the selector the trouble is, so the
     * one useful thing a client can do is show it to whoever wrote the selector.
     */
    INVALID_SELECTOR(16),

    /**
     * A topic address or filter could not be read.
     *
     * <p>Its own code, beside {@link #INVALID_SELECTOR}, for the same reason: JMS names the
     * exception a client should raise, the text says what is wrong with the topic, and retrying
     * will not help. A wildcard in a publication arrives here too, which is the one case where the
     * text is doing real work -- it is not obvious to everybody that publishing to a wildcard is
     * refused rather than fanned out.
     */
    INVALID_TOPIC(17),

    /**
     * A subscription was named that this broker has not got, or one was created twice.
     *
     * <p>Separate from {@link #QUEUE_NOT_FOUND} because the thing a client must do about it is
     * different: a missing queue is usually an administrative gap, while a missing subscription is
     * usually a subscriber that unsubscribed and then carried on, or two subscribers that chose the
     * same name.
     */
    SUBSCRIPTION_ERROR(18),

    /**
     * The queue is holding as many messages as this broker allows on one queue.
     *
     * <p>Not a failure and not permanent: nothing is wrong with the message, the queue or the
     * broker, and the same put will be accepted once a consumer has taken something. Its own code
     * because that is a different instruction from every other refusal of a put -- wait and send it
     * again, rather than fix it or give up -- and a client can only follow it if it can tell.
     *
     * <p>These three were added without a new protocol version, deliberately. No payload changed
     * shape, and a client that predates them reads the code as {@link #INTERNAL_ERROR} with the
     * broker's sentence attached: less exact than it could be, and wrong about nothing.
     */
    QUEUE_FULL(19),

    /**
     * The broker's disk is too close to full for it to take on a new message.
     *
     * <p>Distinct from {@link #STORAGE_FAILURE}, which means a write was tried and the disk did not
     * take it. Here nothing was tried: the broker is keeping the space it has for acknowledgements,
     * because those are what shrink it. Every producer on the broker is being told the same, so
     * this is one to raise with whoever runs it rather than to work around.
     */
    STORAGE_LOW(20),

    /**
     * The broker has as many clients connected as it is configured to accept.
     *
     * <p>Answered to the handshake and then the connection is closed, like the other refused
     * handshakes, so a client can tell being turned away from a network fault and does not retry
     * the second as though it were the first.
     */
    TOO_MANY_CONNECTIONS(21),

    /**
     * The replica asking for records cannot read the ones this leader writes.
     *
     * <p>In the middle of an upgrade that changes the log format, a newer broker may come to lead one
     * that is still older. It answers the older one's fetch with this and with nothing else: a record
     * with a field the replica does not know would be read short, stored and acknowledged.
     *
     * <p>Its own code, and deliberately not {@link #UNSUPPORTED_VERSION}. A 0.1.x replica that is told
     * that stops for good, while one that is told something it does not recognise reads
     * {@link #INTERNAL_ERROR}, asks again, and goes on standing for election -- and it may be needed:
     * if the newer leader cannot hold its place, an older broker is who takes it back.
     */
    LOG_FORMAT_UNSUPPORTED(22),

    /**
     * There have been too many failed attempts to log in, and this one was not looked at.
     *
     * <p>Says nothing about the credentials, which may be the right ones. Its own code because
     * {@link #AUTHENTICATION_FAILED} is for a person to put right, and this one only has to be waited
     * out. The text says for how long, so it is a different text every second.
     */
    TOO_MANY_ATTEMPTS(23);

    private final int wireValue;

    ErrorCode(int wireValue) {
        this.wireValue = wireValue;
    }

    public int wireValue() {
        return wireValue;
    }

    public static ErrorCode fromWireValue(int wireValue) {
        for (ErrorCode code : values()) {
            if (code.wireValue == wireValue) {
                return code;
            }
        }
        // An unknown code from a newer server is reported rather than guessed at, but must not stop
        // the client from reading the rest of the stream.
        return INTERNAL_ERROR;
    }
}
