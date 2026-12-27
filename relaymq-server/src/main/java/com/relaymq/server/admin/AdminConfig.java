package com.relaymq.server.admin;

import java.util.Objects;

/**
 * Whether to serve the administration API, where, and how much of it.
 *
 * <h2>A port of its own, not the metrics port</h2>
 *
 * <p>Metrics are deliberately unauthenticated and are scraped by machines; this API is
 * authenticated and is used by people. Those want different firewall rules, and -- the deciding
 * point -- different transports: a deployment needs to be able to put TLS in front of the console
 * without putting it in front of {@code /metrics} and rewriting every scrape configuration it has.
 * One port could not offer both.
 *
 * <h2>Off unless asked for</h2>
 *
 * <p>Like the metrics port. A broker should not open a port nobody asked it to, and this one accepts
 * commands.
 */
public record AdminConfig(int port, Access access, Transport transport) {

    /** No administration endpoint at all, which is the default. */
    public static final int DISABLED = -1;

    /** A port in the range operators expect a management interface on, and unassigned by IANA. */
    public static final int DEFAULT_PORT = 9900;

    /**
     * How much of the API this deployment exposes.
     *
     * <p>Split so that an endpoint can be opened wide enough to watch a broker without being wide
     * enough to change it. The split is by HTTP method rather than by a list of routes, for which
     * see {@link AdminEndpoint}.
     */
    public enum Access {

        /** Reads only. Anything that would change the broker is refused by configuration. */
        READ_ONLY,

        /** The whole API, subject as always to what the principal's roles allow. */
        READ_WRITE
    }

    /**
     * What protects the traffic to this endpoint.
     *
     * <p>Three states and not a boolean, because "is this endpoint encrypted" and "does this
     * endpoint do the encrypting" are different questions and a deployment behind a TLS-terminating
     * proxy answers them differently. The distinction matters: HTTP Basic sends the password on
     * every request, and {@link AdminAuthentication} refuses to check one that crossed a network in
     * the clear.
     */
    public enum Transport {

        /**
         * HTTPS, using the broker's own {@link com.relaymq.server.security.TlsConfig}.
         *
         * <p>Refused at startup if there is none, rather than quietly falling back to plaintext.
         */
        TLS,

        /**
         * Plain HTTP.
         *
         * <p>Honest about what it is: a password sent to such an endpoint is refused unless the
         * broker is also set to {@code allowPasswordsOverPlaintext}. For a loopback development
         * broker that authenticates nobody, there is nothing to protect and this is the right
         * choice.
         */
        PLAINTEXT,

        /**
         * Plain HTTP, with something in front of it that terminates TLS.
         *
         * <p>A reverse proxy, an ingress, a service mesh. The broker cannot verify this and takes
         * the operator's word for it, which is why it has a name that has to be typed out rather
         * than being what {@link #PLAINTEXT} quietly means. Getting it wrong publishes a password on
         * every request.
         */
        TLS_TERMINATED_BY_A_PROXY
    }

    public AdminConfig {
        Objects.requireNonNull(access, "access");
        Objects.requireNonNull(transport, "transport");
        if (port != DISABLED && (port < 0 || port > 65535)) {
            throw new IllegalArgumentException(
                    "the admin port must be 0..65535 or DISABLED, got " + port);
        }
    }

    public static AdminConfig disabled() {
        return new AdminConfig(DISABLED, Access.READ_ONLY, Transport.PLAINTEXT);
    }

    /**
     * The whole API over HTTPS, which is what a production broker wants.
     *
     * <p>TLS by default so that the insecure choices are the ones somebody had to make on purpose.
     */
    public static AdminConfig on(int port) {
        return new AdminConfig(port, Access.READ_WRITE, Transport.TLS);
    }

    /** Reads only: a deployment that may be watched and not changed. */
    public AdminConfig readOnly() {
        return new AdminConfig(port, Access.READ_ONLY, transport);
    }

    public AdminConfig withTransport(Transport transport) {
        return new AdminConfig(port, access, transport);
    }

    public AdminConfig withPort(int port) {
        return new AdminConfig(port, access, transport);
    }

    public boolean isEnabled() {
        return port != DISABLED;
    }

    /** Whether traffic to this endpoint is protected, by this broker or by something in front. */
    public boolean isEncrypted() {
        return transport != Transport.PLAINTEXT;
    }

    public boolean writesAllowed() {
        return access == Access.READ_WRITE;
    }
}
