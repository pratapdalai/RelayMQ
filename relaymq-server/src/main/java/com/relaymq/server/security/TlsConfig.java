package com.relaymq.server.security;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * The broker's TLS settings.
 *
 * <p>PEM, because that is what every certificate authority and every ACME client hands out, and
 * what Netty reads without a keystore in between.
 *
 * <p>The protocol list is fixed here rather than left to the JVM's defaults. A default that widens
 * on an older JVM is a downgrade nobody chose, and the broker should not be the component that
 * re-enables TLS 1.1 because it happened to be run somewhere old.
 */
public record TlsConfig(
        Path certificateChain,
        Path privateKey,
        String privateKeyPassword,
        ClientCertificates clientCertificates,
        Path clientCertificateAuthorities) {

    /** Nothing older is offered, whatever the JVM would otherwise allow. */
    public static final List<String> PROTOCOLS = List.of("TLSv1.3", "TLSv1.2");

    /** Whether the broker asks connecting clients for a certificate of their own. */
    public enum ClientCertificates {
        /** No client certificate is requested. Clients prove who they are with a password. */
        NONE,
        /** Requested, and used when offered, but a client without one is still let in. */
        OPTIONAL,
        /** Required: a client with no acceptable certificate does not complete the handshake. */
        REQUIRED
    }

    public TlsConfig {
        Objects.requireNonNull(certificateChain, "certificateChain");
        Objects.requireNonNull(privateKey, "privateKey");
        Objects.requireNonNull(clientCertificates, "clientCertificates");

        if (clientCertificates != ClientCertificates.NONE && clientCertificateAuthorities == null) {
            // Without this the JVM's default trust store decides, which means a certificate from
            // any public authority in the world would be accepted as a client of this broker. That
            // is not what anybody asking for client certificates has in mind, and it is worse than
            // not asking for them at all, because it looks like an additional check.
            throw new IllegalArgumentException(
                    "client certificates are " + clientCertificates + " but no authority was given "
                            + "to check them against; set clientCertificateAuthorities to the CA "
                            + "that issues your client certificates. Falling back to the public "
                            + "trust store would accept a certificate from any public authority.");
        }
    }

    public static TlsConfig of(Path certificateChain, Path privateKey) {
        return new TlsConfig(certificateChain, privateKey, null, ClientCertificates.NONE, null);
    }

    public TlsConfig withPrivateKeyPassword(String password) {
        return new TlsConfig(certificateChain, privateKey, password, clientCertificates,
                clientCertificateAuthorities);
    }

    /**
     * Asks connecting clients for a certificate, and names the authority that must have issued it.
     *
     * <p>The two go together, which is why they are one method: see the constructor.
     */
    public TlsConfig withClientCertificates(ClientCertificates clientCertificates,
                                            Path clientCertificateAuthorities) {
        return new TlsConfig(certificateChain, privateKey, privateKeyPassword, clientCertificates,
                clientCertificateAuthorities);
    }

    /**
     * Checks the files are there and readable before the listener is bound.
     *
     * <p>Failing at startup is the point: a broker that bound first and then failed every handshake
     * would look healthy to everything except its clients.
     */
    public void requireUsable() {
        requireReadable(certificateChain, "certificate chain");
        requireReadable(privateKey, "private key");
        if (clientCertificateAuthorities != null) {
            requireReadable(clientCertificateAuthorities, "client certificate authorities");
        }
    }

    private static void requireReadable(Path path, String what) {
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException("TLS " + what + " is not a file: " + path);
        }
        if (!Files.isReadable(path)) {
            throw new IllegalArgumentException("TLS " + what + " is not readable: " + path);
        }
    }

    /** Never includes the private key's password. */
    @Override
    public String toString() {
        return "TlsConfig[chain=" + certificateChain + ", key=" + privateKey
                + ", keyPassword=" + (privateKeyPassword == null ? "none" : "(redacted)")
                + ", clientCertificates=" + clientCertificates
                + ", clientAuthorities="
                + (clientCertificateAuthorities == null ? "none" : clientCertificateAuthorities)
                + "]";
    }
}
