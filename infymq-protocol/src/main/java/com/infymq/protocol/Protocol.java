package com.infymq.protocol;

/**
 * Constants defining the INFYMQ wire protocol.
 *
 * <h2>Frame layout</h2>
 *
 * <pre>
 *   frameLength    int32   bytes following this field, at most {@link #MAX_FRAME_BYTES}
 *   type           uint8   command or response discriminator
 *   flags          uint8   reserved; must be zero in version 1
 *   correlationId  int32   client-assigned, echoed in the response
 *   payload        bytes   type-specific
 * </pre>
 *
 * <p>The length prefix comes first so a reader can frame the stream without understanding any of
 * the rest, which is what lets the version be negotiated inside the protocol rather than outside
 * it. The high bit of {@code type} is set on responses, so a frame captured in isolation can be
 * told from a command at a glance.
 *
 * <p>{@code correlationId} is chosen by the client and echoed untouched. It exists so a client may
 * have several requests outstanding on one connection; the server imposes no meaning on it.
 */
public final class Protocol {

    /**
     * The only protocol version this build speaks.
     *
     * <p>Version 2 added a wait to {@code Get}, so a consumer can ask the broker to hold the
     * request open until a message arrives instead of asking again in a loop. That changed an
     * existing command's payload rather than adding a new code, which is why it is a version bump:
     * a version 1 client is refused at the handshake with a clear reason, rather than having its
     * {@code Get} misread.
     */
    public static final int VERSION = 3;

    /** Bytes of frame header after the length prefix: type, flags, correlation id. */
    public static final int HEADER_BYTES = 6;

    /** The length prefix itself. */
    public static final int LENGTH_FIELD_BYTES = 4;

    /**
     * Largest frame accepted, body included.
     *
     * <p>A cap is not optional. Without one, a client that claims a two gigabyte frame would have
     * the server allocate for it, so this is the first line of defence against a trivial denial of
     * service rather than a tuning parameter.
     */
    public static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;

    /** Largest message body accepted, leaving room for the header and other payload fields. */
    public static final int MAX_BODY_BYTES = MAX_FRAME_BYTES - 64 * 1024;

    private Protocol() {
    }
}
