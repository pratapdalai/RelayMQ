package com.relaymq.server.security;

import io.netty.pkitesting.CertificateBuilder;
import io.netty.pkitesting.X509Bundle;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Real certificates, generated for each test run.
 *
 * <p>Generated rather than committed. A checked-in certificate means a checked-in private key, and a
 * private key in a repository is a private key in every clone, every CI cache and every backup of
 * all of those — even a throwaway one teaches the habit. It also expires, and a test suite that
 * starts failing on a date is a bad way to find that out.
 *
 * <p>The server certificate carries both {@code localhost} and {@code 127.0.0.1} as subject
 * alternative names, so the hostname verification the client performs is exercised rather than
 * worked around.
 */
public final class TestCertificates {

    /** A certificate authority and a server certificate it signed, written out as PEM files. */
    public record Issued(Path caCertificate, Path serverCertificate, Path serverKey,
                         Path clientCertificate, Path clientKey) {
    }

    private TestCertificates() {
    }

    /**
     * Builds a CA, a server certificate for localhost, and a client certificate, in {@code
     * directory}.
     *
     * @throws Exception the builder throws a long list of certificate and key exceptions; a test has
     *                   nothing useful to do with any of them individually
     */
    public static Issued issue(Path directory) throws Exception {
        Files.createDirectories(directory);
        Instant now = Instant.now();

        X509Bundle authority = new CertificateBuilder()
                .subject("CN=RelayMQ Test CA")
                .setIsCertificateAuthority(true)
                .notBefore(now.minus(1, ChronoUnit.DAYS))
                .notAfter(now.plus(1, ChronoUnit.DAYS))
                .buildSelfSigned();

        X509Bundle server = new CertificateBuilder()
                .subject("CN=localhost")
                .addSanDnsName("localhost")
                .addSanIpAddress("127.0.0.1")
                .addExtendedKeyUsageServerAuth()
                .notBefore(now.minus(1, ChronoUnit.DAYS))
                .notAfter(now.plus(1, ChronoUnit.DAYS))
                .buildIssuedBy(authority);

        X509Bundle client = new CertificateBuilder()
                .subject("CN=test-client")
                .addExtendedKeyUsageClientAuth()
                .notBefore(now.minus(1, ChronoUnit.DAYS))
                .notAfter(now.plus(1, ChronoUnit.DAYS))
                .buildIssuedBy(authority);

        Path caCertificate = write(directory.resolve("ca.crt"), authority.getCertificatePEM());
        Path serverCertificate = write(directory.resolve("server.crt"), server.getCertificatePEM());
        Path serverKey = write(directory.resolve("server.key"), server.getPrivateKeyPEM());
        Path clientCertificate = write(directory.resolve("client.crt"), client.getCertificatePEM());
        Path clientKey = write(directory.resolve("client.key"), client.getPrivateKeyPEM());

        return new Issued(caCertificate, serverCertificate, serverKey, clientCertificate, clientKey);
    }

    /** A second, unrelated authority: what a client that trusts the wrong CA should be given. */
    public static Path issueUnrelatedAuthority(Path directory) throws Exception {
        Files.createDirectories(directory);
        Instant now = Instant.now();
        X509Bundle other = new CertificateBuilder()
                .subject("CN=Somebody Else's CA")
                .setIsCertificateAuthority(true)
                .notBefore(now.minus(1, ChronoUnit.DAYS))
                .notAfter(now.plus(1, ChronoUnit.DAYS))
                .buildSelfSigned();
        return write(directory.resolve("other-ca.crt"), other.getCertificatePEM());
    }

    /**
     * A certificate for localhost with a name to tell it by, and its key, written over whatever is at
     * those two paths.
     */
    public static void selfSigned(String name, Instant from, Instant until, Path certificate, Path key)
            throws Exception {
        X509Bundle made = new CertificateBuilder()
                .subject("CN=" + name)
                .addSanDnsName("localhost")
                .setIsCertificateAuthority(true)
                .notBefore(from)
                .notAfter(until)
                .buildSelfSigned();
        write(certificate, made.getCertificatePEM());
        write(key, made.getPrivateKeyPEM());
    }

    private static Path write(Path path, String pem) throws Exception {
        Files.writeString(path, pem);
        return path;
    }
}
