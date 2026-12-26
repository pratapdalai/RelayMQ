package com.relaymq.client;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * How a client encrypts its connection, and what it will accept at the other end.
 *
 * <h2>Hostname verification is on, and is not Netty's default</h2>
 *
 * <p>An {@code SslContext} built for a client verifies that the server's certificate chains to a
 * trusted authority, and by default checks nothing about <em>which</em> server it belongs to. Any
 * certificate signed by any trusted authority satisfies it, so anyone able to get one — or to
 * redirect traffic — can be the broker. This client sets the endpoint identification algorithm
 * explicitly for that reason. {@link #insecurelySkippingHostnameVerification()} exists for
 * certificates issued to an address rather than a name, and says what it is in its own name.
 */
public record ClientTlsConfig(
        Path trustCertificates,
        Path clientCertificateChain,
        Path clientPrivateKey,
        String clientPrivateKeyPassword,
        boolean verifyHostname) {

    /** Matches the broker's list, so a mismatch is a configuration error rather than a downgrade. */
    public static final List<String> PROTOCOLS = List.of("TLSv1.3", "TLSv1.2");

    /**
     * TLS against a certificate signed by an authority the JVM already trusts.
     *
     * <p>What a broker with a certificate from a public authority or the organisation's own trusted
     * CA needs.
     */
    public static ClientTlsConfig systemTrust() {
        return new ClientTlsConfig(null, null, null, null, true);
    }

    /**
     * TLS against this certificate or CA specifically, and nothing else.
     *
     * <p>For a self-signed broker certificate or a private CA. Narrower than the system trust store,
     * not weaker: it trusts one certificate rather than every authority the JVM ships with.
     */
    public static ClientTlsConfig trusting(Path certificatesPem) {
        if (!Files.isReadable(certificatesPem)) {
            throw new IllegalArgumentException(
                    "trust certificates are not readable: " + certificatesPem);
        }
        return new ClientTlsConfig(certificatesPem, null, null, null, true);
    }

    /** Also presents a client certificate, for a broker that asks for one. */
    public ClientTlsConfig withClientCertificate(Path chain, Path privateKey) {
        return new ClientTlsConfig(trustCertificates, chain, privateKey,
                clientPrivateKeyPassword, verifyHostname);
    }

    public ClientTlsConfig withClientPrivateKeyPassword(String password) {
        return new ClientTlsConfig(trustCertificates, clientCertificateChain, clientPrivateKey,
                password, verifyHostname);
    }

    /**
     * Stops checking that the certificate belongs to the host being connected to.
     *
     * <p>Needed where a certificate names an address the client does not connect by. It leaves the
     * connection encrypted but no longer authenticated as this broker: anything holding a trusted
     * certificate for any name can take its place. The client logs a warning whenever this is in
     * effect.
     */
    public ClientTlsConfig insecurelySkippingHostnameVerification() {
        return new ClientTlsConfig(trustCertificates, clientCertificateChain, clientPrivateKey,
                clientPrivateKeyPassword, false);
    }

    public boolean hasClientCertificate() {
        return clientCertificateChain != null && clientPrivateKey != null;
    }

    /** Never includes the private key's password. */
    @Override
    public String toString() {
        return "ClientTlsConfig[trust="
                + (trustCertificates == null ? "system" : trustCertificates.toString())
                + ", clientCertificate=" + (hasClientCertificate() ? clientCertificateChain : "none")
                + ", keyPassword=" + (clientPrivateKeyPassword == null ? "none" : "(redacted)")
                + ", verifyHostname=" + verifyHostname + "]";
    }
}
