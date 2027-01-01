package com.relaymq.server.security;

import com.relaymq.core.QueueManager;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import io.netty.pkitesting.CertificateBuilder;
import io.netty.pkitesting.X509Bundle;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.crypto.Cipher;
import javax.crypto.EncryptedPrivateKeyInfo;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.PBEParameterSpec;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.AlgorithmParameters;
import java.util.Base64;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A broker given TLS files that are there and cannot be used.
 *
 * <p>It never started with any of these but the last. What it said was a stack trace, whose first line named
 * three files and whose last, for a password that had been forgotten, was that a DER value was not
 * expected to be 48. Each test here is one mistake, made with a real file, and the sentence whoever
 * made it is told.
 *
 * <p>The last is a key that belongs to some other certificate. That one did start, and then failed
 * every handshake.
 */
class TlsRefusalTest {

    private static final String PASSWORD = "the right password";

    @TempDir
    Path tempDir;

    private Path authority;
    private Path chain;
    private Path key;

    @BeforeEach
    void issue() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        authority = issued.caCertificate();
        chain = issued.serverCertificate();
        key = issued.serverKey();
    }

    /** What a broker started with {@code tls} says as it refuses. */
    private String refusal(TlsConfig tls) throws Exception {
        SecurityConfig security = SecurityConfig.insecureDevelopment().withTls(tls);
        try (QueueManager manager = QueueManager.open(tempDir.resolve("data"))) {
            return assertThrows(IllegalArgumentException.class, () -> RelayMqServer.start(manager,
                    ServerConfig.ephemeral().withSecurity(security)).close(), tls::toString).getMessage();
        }
    }

    private Path pem(String name, String label, byte[] der) throws Exception {
        return Files.writeString(tempDir.resolve(name), "-----BEGIN " + label + "-----\n"
                + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der)
                + "\n-----END " + label + "-----\n");
    }

    private Path encryptedKey() throws Exception {
        byte[] plain = Base64.getMimeDecoder().decode(
                Files.readString(key).replaceAll("-----[A-Z ]+-----", ""));
        // Not what anybody should use, and the one the JDK can also write the name of.
        String algorithm = "PBEWithSHA1AndDESede";
        Cipher cipher = Cipher.getInstance(algorithm);
        cipher.init(Cipher.ENCRYPT_MODE, SecretKeyFactory.getInstance(algorithm)
                        .generateSecret(new PBEKeySpec(PASSWORD.toCharArray())),
                new PBEParameterSpec(new byte[] {1, 2, 3, 4, 5, 6, 7, 8}, 1_000));
        AlgorithmParameters parameters = cipher.getParameters();
        return pem("encrypted.key", "ENCRYPTED PRIVATE KEY",
                new EncryptedPrivateKeyInfo(parameters, cipher.doFinal(plain)).getEncoded());
    }

    @Test
    @DisplayName("an encrypted key with its password is no mistake")
    void theRightPassword() throws Exception {
        SecurityConfig security = SecurityConfig.insecureDevelopment().withTls(
                TlsConfig.of(chain, encryptedKey()).withPrivateKeyPassword(PASSWORD));
        try (QueueManager manager = QueueManager.open(tempDir.resolve("data"));
             RelayMqServer server = RelayMqServer.start(manager,
                     ServerConfig.ephemeral().withSecurity(security))) {
            assertTrue(server.port() > 0);
        }
    }

    @Test
    @DisplayName("the wrong password, which is not repeated")
    void theWrongPassword() throws Exception {
        Path encrypted = encryptedKey();
        String said = refusal(TlsConfig.of(chain, encrypted).withPrivateKeyPassword("hunter2"));
        assertEquals("TLS private key cannot be read with the password given: " + encrypted
                + ". Either the password is wrong, or it is not an RSA, DSA or EC key", said);
        assertFalse(said.contains("hunter2"));
    }

    @Test
    @DisplayName("a key encrypted with a cipher the JDK does not have, which is no fault of the password")
    void aCipherItDoesNotHave() throws Exception {
        // PBES2 with triple DES, as openssl wrote it by default for years. What it wraps is nothing.
        Path encrypted = pem("des3.key", "ENCRYPTED PRIVATE KEY", HexFormat.of().parseHex(
                "304c" + "3040" + "06092a864886f70d01050d" + "3033"
                        + "301b" + "06092a864886f70d01050c" + "300e" + "04080102030405060708" + "02020800"
                        + "3014" + "06082a864886f70d0307" + "04080102030405060708"
                        + "0408" + "0102030405060708"));
        String said = refusal(TlsConfig.of(chain, encrypted).withPrivateKeyPassword(PASSWORD));
        assertTrue(said.startsWith("TLS private key is encrypted in a way this broker cannot undo"), said);
        assertTrue(said.contains("openssl pkcs8 -topk8 -v2 aes-256-cbc -in " + encrypted), said);
    }

    @Test
    @DisplayName("a chain that begins with the authority, or repeats a certificate")
    void aChainOutOfOrder() throws Exception {
        String own = Files.readString(chain);
        String issuer = Files.readString(authority);
        Path file = tempDir.resolve("chain.pem");
        for (String wrong : new String[] {issuer + own, own + own + issuer}) {
            Files.writeString(file, wrong);
            String said = refusal(TlsConfig.of(file, key));
            assertTrue(said.startsWith("TLS certificate chain is out of order: " + file), said);
        }
    }

    @Test
    @DisplayName("an encrypted key and no password")
    void noPassword() throws Exception {
        Path encrypted = encryptedKey();
        assertEquals("TLS private key is encrypted, and no password was given for it with"
                + " --tls-key-password-file or --tls-key-password: " + encrypted, refusal(TlsConfig.of(chain, encrypted)));
    }

    @Test
    @DisplayName("a password for a key that has none")
    void aPasswordTooMany() throws Exception {
        assertEquals("TLS private key is not encrypted, and a password was given for it: " + key
                        + ". Leave out --tls-key-password-file or --tls-key-password",
                refusal(TlsConfig.of(chain, key).withPrivateKeyPassword(PASSWORD)));
    }

    @Test
    @DisplayName("a key in the form openssl wrote for years, with how to convert it")
    void anOlderKey() throws Exception {
        // With nothing in it, because these tests could read a whole one. What makes their
        // certificates brings Bouncy Castle with it, Netty uses that where it is found, and the
        // broker that is shipped does not have it.
        Path older = pem("older.key", "RSA PRIVATE KEY", new byte[] {48, 3, 2, 1, 0});
        String said = refusal(TlsConfig.of(chain, older));
        assertTrue(said.startsWith("TLS private key is in the older \"BEGIN RSA PRIVATE KEY\" form"),
                said);
        assertTrue(said.contains("openssl pkcs8 -topk8 -in " + older + " -out "), said);
    }

    private TlsConfig selfSigned(String name, CertificateBuilder.Algorithm algorithm) throws Exception {
        X509Bundle issued = new CertificateBuilder().subject("CN=" + name).algorithm(algorithm)
                .setIsCertificateAuthority(true).buildSelfSigned();
        return TlsConfig.of(
                Files.writeString(tempDir.resolve(name + ".crt"), issued.getCertificatePEM()),
                Files.writeString(tempDir.resolve(name + ".key"), issued.getPrivateKeyPEM()));
    }

    @Test
    @DisplayName("a key that belongs to another certificate, whichever kind either is")
    void anotherCertificatesKey() throws Exception {
        TlsConfig ec = selfSigned("ec", CertificateBuilder.Algorithm.ecp256);
        TlsConfig otherEc = selfSigned("other-ec", CertificateBuilder.Algorithm.ecp256);
        TlsConfig longerEc = selfSigned("longer-ec", CertificateBuilder.Algorithm.ecp384);
        TlsConfig edwards = selfSigned("edwards", CertificateBuilder.Algorithm.ed25519);
        TlsConfig rsa = selfSigned("rsa", CertificateBuilder.Algorithm.rsa2048);
        TlsConfig otherRsa = selfSigned("other-rsa", CertificateBuilder.Algorithm.rsa2048);

        assertEquals("TLS private key does not belong to the certificate: " + otherEc.privateKey()
                + " is not the key of the first certificate in " + ec.certificateChain()
                + ", which is for CN=ec", refusal(TlsConfig.of(ec.certificateChain(), otherEc.privateKey())));
        for (TlsConfig[] pair : new TlsConfig[][] {
                {ec, longerEc}, {longerEc, ec}, {rsa, otherRsa}, {rsa, ec}, {ec, rsa},
                {edwards, rsa}, {edwards, ec}}) {
            String said = refusal(TlsConfig.of(pair[0].certificateChain(), pair[1].privateKey()));
            assertTrue(said.startsWith("TLS private key does not belong to the certificate"), said);
        }
    }

    @Test
    @DisplayName("a key and its own certificate are let through, whichever kind they are")
    void itsOwnKey() throws Exception {
        for (CertificateBuilder.Algorithm algorithm : new CertificateBuilder.Algorithm[] {
                CertificateBuilder.Algorithm.ecp256, CertificateBuilder.Algorithm.ecp384,
                CertificateBuilder.Algorithm.rsa2048, CertificateBuilder.Algorithm.rsa3072}) {
            selfSigned("own", algorithm).requireKeyOfCertificate();
        }
        // Read by nothing here, and so not something to have an opinion on.
        selfSigned("unread", CertificateBuilder.Algorithm.ed25519).requireKeyOfCertificate();
    }

    @Test
    @DisplayName("a file with no key in it, and a key that is damaged")
    void noKeyAtAll() throws Exception {
        assertEquals("TLS private key file holds no PEM private key: " + chain,
                refusal(TlsConfig.of(chain, chain)));
        Path damaged = pem("damaged.key", "PRIVATE KEY", new byte[] {48, 3, 2, 1, 0});
        assertEquals("TLS private key cannot be read: " + damaged
                        + ". Either it is damaged, or it is not an RSA, DSA or EC key",
                refusal(TlsConfig.of(chain, damaged)));
    }

    @Test
    @DisplayName("a chain or an authority with no certificate in it, and it is not the key that is blamed")
    void noCertificate() throws Exception {
        assertEquals("TLS certificate chain is not a file of PEM certificates, or one in it is damaged: "
                + key, refusal(TlsConfig.of(key, key)));
        assertEquals("TLS client certificate authorities are not a file of PEM certificates, or one"
                        + " in it is damaged: " + key,
                refusal(TlsConfig.of(chain, key).withClientCertificates(
                        TlsConfig.ClientCertificates.REQUIRED, key)));
    }
}
