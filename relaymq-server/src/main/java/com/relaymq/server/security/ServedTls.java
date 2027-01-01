package com.relaymq.server.security;

import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The certificate this broker is presenting, and the way to a newer one.
 *
 * <p>A certificate lasts weeks and a broker runs for months, so the files are read again while it
 * runs: when they are seen to have changed ({@link #look}), and when somebody asks ({@link #reload}).
 * What was loaded last is given to every connection made from then on, on all the ports. A connection
 * that is open already keeps the keys it agreed on and is not disturbed.
 *
 * <p><b>Files that cannot be used change nothing.</b> Whatever a start would refuse is refused here,
 * and the certificate in use stays in use. A certificate and its key are two files, and nobody can
 * replace two files at once, so a pair that does not match is a thing to expect for a moment.
 */
public final class ServedTls {

    private static final Logger LOG = Logger.getLogger(ServedTls.class.getName());

    /** How often it is said again that the files on disk cannot be used. */
    private static final Duration BETWEEN_COMPLAINTS = Duration.ofHours(1);

    /** How often it is said again that the certificate in use is coming to its end. */
    private static final Duration BETWEEN_REMINDERS = Duration.ofDays(1);

    /** How near its end that is, for one that lasts long enough; see {@link #remind}. */
    private static final Duration NEAR_ITS_END = Duration.ofDays(14);

    /** How long somebody who asked waits for a look that is going on. */
    private static final long PATIENCE_SECONDS = 2;

    /** What each of the files held, or that it could not be read, as something to compare. */
    private record Contents(String chain, String key, String authorities) {
    }

    /** Everything made from one reading of the files, replaced together or not at all. */
    private record Loaded(Contents files, X509Certificate certificate, SslContext clients,
                          SSLContext admin) {
    }

    private final TlsConfig config;
    private final Clock clock;
    private final SSLContext adminContext = new SSLContext(
            new Current(() -> this.loaded.admin()), null, "TLS") {
    };

    private volatile Loaded loaded;

    /**
     * Held while the files are read. Not a monitor, because they may be on a disk that has stopped
     * answering, and whoever asks for a reload is on a thread that others are waiting for.
     */
    private final ReentrantLock reading = new ReentrantLock();

    /** What the files held at the last look. */
    private Contents seen;

    private String complaint;
    private Instant complainedAt;
    private Instant remindedAt;

    /**
     * Reads the files for the first time.
     *
     * @throws IllegalArgumentException if TLS cannot be served from them, saying which and why
     */
    public ServedTls(TlsConfig config) {
        this(config, Clock.systemUTC());
    }

    ServedTls(TlsConfig config, Clock clock) {
        this.config = config;
        this.clock = clock;
        // Before they are read for use: a change made in between is then one the next look finds.
        Contents files = contents();
        this.loaded = load(files);
        this.seen = files;
        LOG.info(() -> "TLS enabled: " + TlsConfig.PROTOCOLS + ", client certificates "
                + config.clientCertificates() + ", certificate " + describe(loaded.certificate()));
    }

    /** What the next connection to a messaging port is to be encrypted with. */
    public SslContext forClients() {
        return loaded.clients();
    }

    /**
     * What the admin port is to be encrypted with, now and after a renewal.
     *
     * <p>One object that lasts as long as the broker, because the JDK's HTTPS server takes its context
     * before it starts and refuses another afterwards. Each connection is given an engine of the
     * certificate in use at the time.
     */
    public SSLContext forAdmin() {
        return adminContext;
    }

    /**
     * Reads the files again now, because somebody asked.
     *
     * @return the certificate now in use, in words, and whether it is a new one
     * @throws IllegalArgumentException if the files cannot be used, or cannot be read just now. What
     *                                  was in use still is
     */
    public String reload() {
        boolean mine;
        try {
            mine = reading.tryLock(PATIENCE_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            mine = false;
        }
        if (!mine) {
            throw new IllegalArgumentException("the TLS files are being read already, and the disk"
                    + " they are on is not answering");
        }
        try {
            Contents files = contents();
            return files.equals(loaded.files())
                    ? "certificate unchanged, " + describe(loaded.certificate())
                    : replaceWith(files);
        } finally {
            reading.unlock();
        }
    }

    /**
     * Reads the files again if they have changed and are no longer changing.
     *
     * <p>Called every few seconds. The contents are compared and not the times, because what renews a
     * certificate often does it by pointing a link at another file, and copying one can keep its time.
     * A change has to be there for two looks running before it is acted on, so that a file somebody is
     * half way through writing is left alone: a list of authorities cut short is still a valid list,
     * and would turn away the clients of those that are missing.
     */
    public void look() {
        reading.lock();
        try {
            takeUpWhatHasSettled();
            remind();
        } finally {
            reading.unlock();
        }
    }

    private void takeUpWhatHasSettled() {
        Contents files = contents();
        boolean settled = files.equals(seen);
        seen = files;
        if (files.equals(loaded.files())) {
            complaint = null;
            return;
        }
        if (!settled) {
            return;
        }
        try {
            replaceWith(files);
        } catch (IllegalArgumentException e) {
            complain(e.getMessage());
        }
    }

    /** Said once for each thing that is wrong, and again every so often while it still is. */
    private void complain(String wrong) {
        Instant now = clock.instant();
        if (wrong.equals(complaint) && !isDue(complainedAt, BETWEEN_COMPLAINTS, now)) {
            return;
        }
        complaint = wrong;
        complainedAt = now;
        LOG.log(Level.WARNING, "the TLS files have changed and cannot be used, so the broker goes on"
                + " with the certificate it has, " + describe(loaded.certificate()) + ": " + wrong);
    }

    /** Whether something said at {@code last} is to be said again. A clock that was put back is no reason not to. */
    private static boolean isDue(Instant last, Duration every, Instant now) {
        return now.isBefore(last) || !now.isBefore(last.plus(every));
    }

    /**
     * Says so when the certificate in use is coming to its end or has.
     *
     * <p>Files that nobody replaced look the same as files that need no replacing, and whatever should
     * have renewed them may have failed somewhere this broker cannot see. The first sign would otherwise
     * be that no client can connect. Two weeks before, or in the last fifth of the time it is valid for
     * if that is shorter, since what renews certificates by itself does it earlier than that.
     */
    private void remind() {
        X509Certificate certificate = loaded.certificate();
        Instant end = certificate.getNotAfter().toInstant();
        Duration fifth = Duration.between(certificate.getNotBefore().toInstant(), end).dividedBy(5);
        Instant now = clock.instant();
        if (now.isBefore(end.minus(fifth.compareTo(NEAR_ITS_END) < 0 ? fifth : NEAR_ITS_END))
                || remindedAt != null && !isDue(remindedAt, BETWEEN_REMINDERS, now)) {
            return;
        }
        remindedAt = now;
        LOG.log(Level.WARNING, (now.isBefore(end)
                ? "the TLS certificate has to be renewed soon, or clients will refuse it: "
                : "the TLS certificate has expired, and clients refuse it: ")
                + describe(certificate) + ", read from " + config.certificateChain());
    }

    /** @return what is new, in words */
    private String replaceWith(Contents files) {
        Loaded next = load(files);
        Instant now = clock.instant();
        X509Certificate certificate = next.certificate();
        boolean renewed = !certificate.equals(loaded.certificate());
        // A start does not mind, and has nothing better to offer. Here there may be a good one in use.
        // The one that is in use is no worse for being read again, and what has changed may be who is
        // let in.
        if (renewed && (now.isAfter(certificate.getNotAfter().toInstant())
                || now.isBefore(certificate.getNotBefore().toInstant()))) {
            throw new IllegalArgumentException("TLS certificate is not valid at this time: "
                    + config.certificateChain() + ", which is valid from "
                    + certificate.getNotBefore().toInstant() + " until "
                    + certificate.getNotAfter().toInstant());
        }
        if (!files.equals(contents())) {
            // The two contexts and the checks each read the files for themselves, so they may not have
            // read the same ones.
            throw new IllegalArgumentException("the TLS files were being changed while they were"
                    + " read; try again");
        }
        String what = (renewed ? "certificate renewed, " : "certificate unchanged, ")
                + describe(certificate)
                + (files.authorities().equals(loaded.files().authorities())
                        ? "" : ", client authorities replaced");
        loaded = next;
        seen = files;
        complaint = null;
        LOG.info(() -> "TLS files read again, for connections made from now on: " + what);
        return what;
    }

    private static String describe(X509Certificate certificate) {
        return certificate.getSubjectX500Principal() + " valid until "
                + certificate.getNotAfter().toInstant();
    }

    private Loaded load(Contents files) {
        config.requireUsable();
        SslContext clients;
        SSLContext admin;
        X509Certificate certificate;
        try {
            SslContextBuilder builder = SslContextBuilder
                    .forServer(config.certificateChain().toFile(), config.privateKey().toFile(),
                            config.privateKeyPassword())
                    .protocols(TlsConfig.PROTOCOLS.toArray(String[]::new))
                    .clientAuth(switch (config.clientCertificates()) {
                        case NONE -> ClientAuth.NONE;
                        case OPTIONAL -> ClientAuth.OPTIONAL;
                        case REQUIRED -> ClientAuth.REQUIRE;
                    });
            if (config.clientCertificateAuthorities() != null) {
                // Only this authority's client certificates are accepted. Left unset, Netty would
                // use the JVM's default trust store and let any publicly issued certificate in.
                builder.trustManager(config.clientCertificateAuthorities().toFile());
            }
            clients = builder.build();
            admin = adminContext();
            certificate = config.certificate();
        } catch (Exception e) {
            // Fatal to a start, on purpose. A broker that bound without the TLS it was configured for
            // would be serving plaintext on the port its clients believe is encrypted. And an argument
            // that is refused, like a file that is not there: it is for whoever wrote the command line.
            throw new IllegalArgumentException(config.explain(e), e);
        }
        config.requireKeyOfCertificate();
        return new Loaded(files, certificate, clients, admin);
    }

    /**
     * The same certificate for the admin port, which is not Netty's.
     *
     * <p>The key and certificate are PEM files, which the JDK cannot load into an {@link SSLContext}
     * without being handed a {@code KeyStore} first. Rather than write a PEM parser, this goes
     * through the one already on the classpath: Netty's builder, pinned to the JDK provider so that
     * what comes back really is a {@link JdkSslContext} and its {@link SSLContext} can be taken out.
     *
     * <p>Client certificates are not requested here even when the messaging ports require them. A
     * browser cannot be asked for one usefully, and an endpoint that demanded one would be an
     * endpoint no console could reach; the credential for that API is the password.
     */
    private SSLContext adminContext() throws IOException {
        SslContext netty = SslContextBuilder
                .forServer(config.certificateChain().toFile(), config.privateKey().toFile(),
                        config.privateKeyPassword())
                .sslProvider(SslProvider.JDK)
                .protocols(TlsConfig.PROTOCOLS.toArray(String[]::new))
                .build();
        return ((JdkSslContext) netty).context();
    }

    /** A file that cannot be read is a thing to find there: what is wrong with it {@link #load} says. */
    private Contents contents() {
        return new Contents(contentsOf(config.certificateChain()), contentsOf(config.privateKey()),
                config.clientCertificateAuthorities() == null ? "none"
                        : contentsOf(config.clientCertificateAuthorities()));
    }

    private static String contentsOf(Path file) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
        } catch (IOException e) {
            return "unreadable";
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JVM has SHA-256", e);
        }
    }

    /** What makes an {@link SSLContext} that is, at each call, the one loaded last. */
    private static final class Current extends SSLContextSpi {

        private final Supplier<SSLContext> latest;

        Current(Supplier<SSLContext> latest) {
            this.latest = latest;
        }

        private SSLContext now() {
            return latest.get();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine() {
            return now().createSSLEngine();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine(String host, int port) {
            return now().createSSLEngine(host, port);
        }

        @Override
        protected SSLParameters engineGetDefaultSSLParameters() {
            return now().getDefaultSSLParameters();
        }

        @Override
        protected SSLParameters engineGetSupportedSSLParameters() {
            return now().getSupportedSSLParameters();
        }

        @Override
        protected SSLSocketFactory engineGetSocketFactory() {
            return now().getSocketFactory();
        }

        @Override
        protected SSLServerSocketFactory engineGetServerSocketFactory() {
            return now().getServerSocketFactory();
        }

        @Override
        protected SSLSessionContext engineGetServerSessionContext() {
            return now().getServerSessionContext();
        }

        @Override
        protected SSLSessionContext engineGetClientSessionContext() {
            return now().getClientSessionContext();
        }

        @Override
        protected void engineInit(KeyManager[] keys, TrustManager[] trust, SecureRandom random) {
            throw new UnsupportedOperationException("made from the broker's TLS files");
        }
    }
}
