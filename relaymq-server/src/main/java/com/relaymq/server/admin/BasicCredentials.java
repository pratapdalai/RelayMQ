package com.relaymq.server.admin;

import com.relaymq.protocol.Credentials;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;

/**
 * Reads an HTTP {@code Authorization: Basic} header into {@link Credentials}.
 *
 * <h2>Why bytes and not a string</h2>
 *
 * <p>The obvious implementation decodes the base64 into a {@link String} and splits it. This one
 * does not, and the reason is the same one that makes {@link Credentials.Password} hold a
 * {@code char[]}: a password that becomes a String is a password that stays in the heap, immutable
 * and unwipeable, until a garbage collector happens to move it -- and until then it is in every
 * heap dump of the process. So the colon is found in the decoded <em>bytes</em>, only the user name
 * becomes a String, and the password bytes go straight into
 * {@link Credentials.Password#fromBytes(String, byte[])}, which consumes and wipes them.
 *
 * <p>A password cannot be kept out of memory altogether here -- it arrived in a request buffer this
 * class did not allocate. What this avoids is making a second, permanent copy of it.
 *
 * <h2>Three answers, not two</h2>
 *
 * <p>Parsing distinguishes a header that is absent from one that is wrong, because HTTP answers them
 * differently: no header is an invitation to authenticate (401 and a challenge), while a header that
 * cannot be read is a broken client (400). Collapsing the two would have a client with a bug in its
 * base64 retry forever against a challenge it was already answering.
 */
final class BasicCredentials {

    /** The scheme this understands. Compared case-insensitively, as RFC 9110 requires. */
    static final String SCHEME = "Basic";

    private BasicCredentials() {
    }

    /** What a request's {@code Authorization} header turned out to be. */
    sealed interface Parsed {

        /** A user name and password, not yet checked against anything. */
        record Credential(Credentials.Password password) implements Parsed {
        }

        /** No {@code Authorization} header at all. */
        record None() implements Parsed {
        }

        /** A header that is present and unusable, with the reason a client author would need. */
        record Malformed(String reason) implements Parsed {
        }
    }

    /**
     * @param header the raw {@code Authorization} header, or null when the request carried none
     */
    static Parsed parse(String header) {
        if (header == null || header.isBlank()) {
            return new Parsed.None();
        }
        int space = header.indexOf(' ');
        if (space < 0) {
            return new Parsed.Malformed("an Authorization header must be a scheme and a token");
        }
        String scheme = header.substring(0, space);
        if (!SCHEME.equalsIgnoreCase(scheme)) {
            // Not Malformed: the client authenticated correctly for some other scheme, and the
            // answer is a challenge naming the one scheme this understands, not a complaint that its
            // syntax was wrong.
            return new Parsed.None();
        }
        String token = header.substring(space + 1).strip();

        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(token);
        } catch (IllegalArgumentException e) {
            // Strict decoding. A lenient decoder that skipped characters it did not recognise would
            // quietly change the password it handed on, and the user would be told their password
            // was wrong when what was wrong was the encoding.
            return new Parsed.Malformed("the Basic credential is not valid base64");
        }

        try {
            int colon = indexOf(decoded, (byte) ':');
            if (colon < 0) {
                return new Parsed.Malformed(
                        "a Basic credential must be 'user:password' before base64 encoding");
            }
            if (colon == 0) {
                return new Parsed.Malformed("the user name in the Basic credential is empty");
            }
            String username = new String(decoded, 0, colon, StandardCharsets.UTF_8);
            // Everything after the first colon, however many more there are. A password may contain
            // a colon; RFC 7617 is explicit that a user name may not, which is what makes the first
            // colon the right split and the last one wrong.
            byte[] passwordBytes = Arrays.copyOfRange(decoded, colon + 1, decoded.length);
            return new Parsed.Credential(Credentials.Password.fromBytes(username, passwordBytes));
        } finally {
            Arrays.fill(decoded, (byte) 0);
        }
    }

    private static int indexOf(byte[] bytes, byte wanted) {
        for (int i = 0; i < bytes.length; i++) {
            if (bytes[i] == wanted) {
                return i;
            }
        }
        return -1;
    }
}
