package com.relaymq.server.security;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import javax.crypto.EncryptedPrivateKeyInfo;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.interfaces.DSAKey;
import java.security.interfaces.ECKey;
import java.security.interfaces.EdECKey;
import java.security.interfaces.RSAKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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

    /**
     * Refuses a private key that belongs to some other certificate.
     *
     * <p>Nothing else does. Each file is sound, TLS is set up from the two of them without complaint,
     * and then every handshake fails, because what the broker signs does not verify against what it
     * presents: a broker that looks healthy to everything except its clients.
     *
     * <p>Asked once TLS has been set up, so both files are known to be readable. A pair that cannot
     * be compared is let through, since this is here to catch a mistake and not to approve a key.
     *
     * @throws IllegalArgumentException if the key is certainly not the certificate's
     */
    public void requireKeyOfCertificate() {
        X509Certificate own;
        PrivateKey key;
        try {
            own = AsNettyReads.certificates(certificateChain)[0];
            key = AsNettyReads.key(privateKey, privateKeyPassword);
        } catch (IOException | GeneralSecurityException e) {
            return;
        }
        if (!mayBelong(key, own.getPublicKey())) {
            throw new IllegalArgumentException("TLS private key does not belong to the certificate: "
                    + privateKey + " is not the key of the first certificate in " + certificateChain
                    + ", which is for " + own.getSubjectX500Principal());
        }
    }

    /** The broker's own certificate, which is the first in its file. */
    X509Certificate certificate() throws GeneralSecurityException {
        return AsNettyReads.certificates(certificateChain)[0];
    }

    private static boolean mayBelong(PrivateKey key, PublicKey certified) {
        if (key instanceof RSAKey mine && certified instanceof RSAKey theirs) {
            return mine.getModulus().equals(theirs.getModulus());
        }
        if (key instanceof ECKey && certified instanceof ECKey) {
            return verifies("EC", "SHA256withECDSA", key, certified);
        }
        if (key instanceof DSAKey && certified instanceof DSAKey) {
            return verifies("DSA", "SHA256withDSA", key, certified);
        }
        // Of two kinds, then, or of one not known here. An Ed25519 certificate is known not to be an
        // RSA, EC or DSA key's, and nothing is said of a key that might be its own.
        return !(isOfAKnownKind(key) && (isOfAKnownKind(certified) || certified instanceof EdECKey));
    }

    private static boolean isOfAKnownKind(Object key) {
        return key instanceof RSAKey || key instanceof ECKey || key instanceof DSAKey;
    }

    /** Whether {@code certified} accepts what {@code key} signs, or this JVM cannot tell. */
    private static boolean verifies(String kind, String algorithm, PrivateKey key,
                                    PublicKey certified) {
        byte[] signed = {1, 2, 3, 4};
        try {
            Signature signer = Signature.getInstance(algorithm);
            // Netty reads keys with Bouncy Castle where a program has it, and those go by a name of
            // their own that the JDK will not sign with.
            signer.initSign(KeyFactory.getInstance(kind)
                    .generatePrivate(new PKCS8EncodedKeySpec(key.getEncoded())));
            signer.update(signed);
            byte[] signature = signer.sign();
            Signature verifier = Signature.getInstance(algorithm);
            verifier.initVerify(certified);
            verifier.update(signed);
            return verifier.verify(signature);
        } catch (GeneralSecurityException e) {
            return true;
        }
    }

    /** The two files as {@link SslContextBuilder} reads them, which it lets only a subclass ask for. */
    private abstract static class AsNettyReads extends SslContext {

        static X509Certificate[] certificates(Path path) throws GeneralSecurityException {
            return toX509Certificates(path.toFile());
        }

        static PrivateKey key(Path path, String password)
                throws IOException, GeneralSecurityException {
            return toPrivateKey(path.toFile(), password);
        }
    }

    private static final Pattern OLDER_KEY = Pattern.compile("BEGIN (RSA|EC|DSA) PRIVATE KEY");
    private static final Pattern ENCRYPTED_KEY =
            Pattern.compile("BEGIN ENCRYPTED PRIVATE KEY-+([^-]*)");

    /**
     * Says which of these files cannot be used and what is wrong with it, once TLS could not be set
     * up from them.
     *
     * <p>Asked of the files and not of the failure. What the libraries throw for a missing password
     * is that neither RSA, DSA nor EC worked, for a wrong one that a block was not padded, and for a
     * key in the older form that a sequence was not one: each is true and none says what to do.
     *
     * <p>Never includes the private key's password.
     */
    public String explain(Exception failure) {
        if (!holdsCertificates(certificateChain)) {
            return "TLS certificate chain is not a file of PEM certificates, or one in it is damaged: "
                    + certificateChain;
        }
        if (clientCertificateAuthorities != null && !holdsCertificates(clientCertificateAuthorities)) {
            return "TLS client certificate authorities are not a file of PEM certificates, or one in"
                    + " it is damaged: " + clientCertificateAuthorities;
        }
        try {
            SslContextBuilder.forServer(certificateChain.toFile(), privateKey.toFile(),
                    privateKeyPassword);
        } catch (RuntimeException e) {
            return explainKey();
        }
        if (isOutOfOrder(certificateChain)) {
            return "TLS certificate chain is out of order: " + certificateChain + ". The broker's own"
                    + " certificate comes first, then the one that issued it, and so on, each once";
        }
        Throwable reason = failure;
        while (reason.getCause() != null) {
            reason = reason.getCause();
        }
        return "could not set up TLS from " + this + ": " + reason.getMessage();
    }

    /** Whether some certificate in the file was not issued by the one after it. */
    private static boolean isOutOfOrder(Path chain) {
        try (InputStream file = Files.newInputStream(chain)) {
            X509Certificate before = null;
            for (Certificate each : CertificateFactory.getInstance("X.509").generateCertificates(file)) {
                X509Certificate certificate = (X509Certificate) each;
                if (before != null && (before.equals(certificate) || !before.getIssuerX500Principal()
                        .equals(certificate.getSubjectX500Principal()))) {
                    return true;
                }
                before = certificate;
            }
            return false;
        } catch (IOException | GeneralSecurityException e) {
            return false;
        }
    }

    private static boolean holdsCertificates(Path path) {
        try {
            SslContextBuilder.forClient().trustManager(path.toFile());
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private String explainKey() {
        String pem;
        try {
            // One character a byte, so that a file which is no kind of text is still looked at.
            pem = Files.readString(privateKey, StandardCharsets.ISO_8859_1);
        } catch (IOException e) {
            return "TLS private key could not be read: " + privateKey + " (" + e + ")";
        }
        Matcher older = OLDER_KEY.matcher(pem);
        if (older.find()) {
            return "TLS private key is in the older \"" + older.group() + "\" form, which this broker"
                    + " does not read: " + privateKey + ". Convert it with: openssl pkcs8 -topk8 -in "
                    + privateKey + " -out NEW.pem (and -nocrypt, to leave it without a password)";
        }
        Matcher encrypted = ENCRYPTED_KEY.matcher(pem);
        if (encrypted.find()) {
            if (privateKeyPassword == null) {
                return "TLS private key is encrypted, and no password was given for it with"
                        + " --tls-key-password-file or --tls-key-password: " + privateKey;
            }
            try {
                // Fails for a cipher the JDK does not have, before any password comes into it.
                new EncryptedPrivateKeyInfo(Base64.getMimeDecoder().decode(encrypted.group(1)));
            } catch (IOException | IllegalArgumentException e) {
                return "TLS private key is encrypted in a way this broker cannot undo, or is damaged: "
                        + privateKey + ". The password is not the trouble. Encrypt it again with:"
                        + " openssl pkcs8 -topk8 -v2 aes-256-cbc -in " + privateKey + " -out NEW.pem";
            }
            return "TLS private key cannot be read with the password given: " + privateKey
                    + ". Either the password is wrong, or it is not an RSA, DSA or EC key";
        }
        if (!pem.contains("BEGIN PRIVATE KEY")) {
            return "TLS private key file holds no PEM private key: " + privateKey;
        }
        return privateKeyPassword != null
                ? "TLS private key is not encrypted, and a password was given for it: " + privateKey
                        + ". Leave out --tls-key-password-file or --tls-key-password"
                : "TLS private key cannot be read: " + privateKey
                        + ". Either it is damaged, or it is not an RSA, DSA or EC key";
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
