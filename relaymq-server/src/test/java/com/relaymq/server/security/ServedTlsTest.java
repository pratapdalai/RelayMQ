package com.relaymq.server.security;

import com.relaymq.server.LogLines;
import com.relaymq.server.TestClock;
import io.netty.handler.ssl.SslContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** When a certificate that has been replaced on disk is taken up, and when it is left alone. */
class ServedTlsTest {

    private static final Duration DAY = Duration.ofDays(1);

    @TempDir
    Path tempDir;

    private final TestClock clock = TestClock.startingAt(System.currentTimeMillis());
    private Path chain;
    private Path key;
    private LogLines log;
    private ServedTls tls;
    private SslContext first;

    @BeforeEach
    void serveTheFirst() throws Exception {
        chain = tempDir.resolve("broker.crt");
        key = tempDir.resolve("broker.key");
        install("first");
        log = new LogLines(ServedTls.class.getName());
        tls = new ServedTls(TlsConfig.of(chain, key), clock);
        first = tls.forClients();
    }

    @AfterEach
    void stopListening() {
        log.close();
    }

    private void install(String name) throws Exception {
        install(name, clock.instant().minus(DAY), clock.instant().plus(DAY.multipliedBy(30)));
    }

    private void install(String name, Instant from, Instant until) throws Exception {
        TestCertificates.selfSigned(name, from, until, chain, key);
    }

    private void lookTwice() {
        tls.look();
        tls.look();
    }

    private int complaints() {
        return log.with("WARNING", "goes on with the certificate it has, CN=first").size();
    }

    @Test
    @DisplayName("new files are taken up once they have been the same for two looks")
    void renewed() throws Exception {
        lookTwice();
        assertSame(first, tls.forClients(), "nothing had changed");

        install("second");
        tls.look();
        assertSame(first, tls.forClients(), "somebody might still have been writing them");
        install("third");
        tls.look();
        assertSame(first, tls.forClients(), "somebody was");
        tls.look();
        SslContext third = tls.forClients();
        assertNotSame(first, third);
        assertEquals(1, log.with("INFO", "certificate renewed", "CN=third valid until ").size(), log::toString);

        lookTwice();
        assertSame(third, tls.forClients(), "taken up once");
        assertEquals(0, log.with("WARNING").size(), log::toString);
    }

    @Test
    @DisplayName("a file whose date went backwards has changed, and one only touched has not")
    void contentsAndNotDates() throws Exception {
        FileTime before = Files.getLastModifiedTime(chain);
        install("second");
        Files.setLastModifiedTime(chain, before);
        Files.setLastModifiedTime(key, before);
        lookTwice();
        SslContext second = tls.forClients();
        assertNotSame(first, second);

        Files.setLastModifiedTime(chain, FileTime.from(clock.instant().plus(DAY)));
        lookTwice();
        assertSame(second, tls.forClients());
    }

    @Test
    @DisplayName("a certificate without its key changes nothing, is said once an hour, and is taken with it")
    void halfARenewal() throws Exception {
        String oldKey = Files.readString(key);
        install("second");
        String newKey = Files.readString(key);
        Files.writeString(key, oldKey);

        lookTwice();
        assertSame(first, tls.forClients());
        assertEquals(1, complaints(), log::toString);
        assertEquals(1, log.with("TLS private key does not belong to the certificate").size());
        clock.advance(Duration.ofMinutes(59));
        lookTwice();
        assertEquals(1, complaints(), "not at every look");
        clock.advance(Duration.ofMinutes(2));
        lookTwice();
        assertEquals(2, complaints(), "it is still so");
        clock.advance(Duration.ofHours(-12));
        lookTwice();
        assertEquals(3, complaints(), "a clock put back does not silence it for half a day");
        lookTwice();
        assertEquals(3, complaints());

        Files.writeString(key, newKey);
        lookTwice();
        assertNotSame(first, tls.forClients());
        assertEquals(1, log.with("certificate renewed", "CN=second").size(), log::toString);
    }

    @Test
    @DisplayName("something else wrong is said at once, and so is the same thing wrong a second time")
    void eachMistakeIsSaid() throws Exception {
        String goodChain = Files.readString(chain);
        Files.delete(chain);
        lookTwice();
        assertEquals(1, log.with("WARNING", "is not a file").size(), log::toString);
        Files.writeString(chain, "nonsense");
        lookTwice();
        assertEquals(1, log.with("WARNING", "is not a file of PEM certificates").size(), log::toString);
        assertEquals(2, complaints());

        Files.writeString(chain, goodChain);
        lookTwice();
        assertSame(first, tls.forClients(), "the files are what is in use again");
        Files.writeString(chain, "nonsense");
        lookTwice();
        assertEquals(3, complaints(), "it was put right in between");
        assertSame(first, tls.forClients());
    }

    @Test
    @DisplayName("one that is not valid yet waits until it is, and one that has expired is left")
    void outsideItsTime() throws Exception {
        Instant from = clock.instant().plus(Duration.ofHours(2));
        install("early", from, from.plus(DAY));
        lookTwice();
        assertSame(first, tls.forClients());
        assertEquals(1, log.with("WARNING", "not valid at this time", from.toString().substring(0, 16))
                .size(), log::toString);

        clock.advance(Duration.ofHours(3));
        tls.look();
        SslContext early = tls.forClients();
        assertNotSame(first, early);

        install("late", clock.instant().minus(DAY.multipliedBy(2)), clock.instant().minus(DAY));
        lookTwice();
        assertSame(early, tls.forClients());
    }

    @Test
    @DisplayName("a start takes a certificate that has expired, having nothing better to offer")
    void expiredAtTheStart() throws Exception {
        install("late", clock.instant().minus(DAY.multipliedBy(2)), clock.instant().minus(DAY));
        ServedTls started = new ServedTls(TlsConfig.of(chain, key), clock);
        assertTrue(started.reload().startsWith("certificate unchanged, CN=late valid until "));
    }

    @Test
    @DisplayName("asked to, the broker takes them at once, and says which it has")
    void asked() throws Exception {
        assertTrue(tls.reload().startsWith("certificate unchanged, CN=first valid until "));
        assertSame(first, tls.forClients());

        install("second");
        assertTrue(tls.reload().startsWith("certificate renewed, CN=second valid until "));
        SslContext second = tls.forClients();
        assertNotSame(first, second);
        lookTwice();
        assertSame(second, tls.forClients());

        Files.writeString(key, "nonsense");
        String said = assertThrows(IllegalArgumentException.class, tls::reload).getMessage();
        assertEquals("TLS private key file holds no PEM private key: " + key, said);
        assertSame(second, tls.forClients());
    }

    @Test
    @DisplayName("another list of client authorities is a change like any other")
    void authorities() throws Exception {
        Path authorities = tempDir.resolve("clients.crt");
        Files.copy(chain, authorities);
        ServedTls asking = new ServedTls(TlsConfig.of(chain, key).withClientCertificates(
                TlsConfig.ClientCertificates.REQUIRED, authorities), clock);
        SslContext before = asking.forClients();
        Files.copy(TestCertificates.issueUnrelatedAuthority(tempDir.resolve("other")), authorities,
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        asking.look();
        assertSame(before, asking.forClients());
        asking.look();
        SslContext withdrawn = asking.forClients();
        assertNotSame(before, withdrawn);
        assertEquals(1, log.with("INFO", "certificate unchanged, CN=first valid until ",
                ", client authorities replaced").size(), log::toString);

        // Refusing would go on letting in whoever was taken out, and present the same certificate.
        clock.advance(DAY.multipliedBy(40));
        Files.copy(chain, authorities, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        assertTrue(asking.reload().endsWith(", client authorities replaced"));
        assertNotSame(withdrawn, asking.forClients());
    }

    @Test
    @DisplayName("files that change while they are being read are left for the next look")
    void changedMeanwhile() throws Exception {
        Runnable[] meanwhile = {null};
        // The clock is asked between the reading of the files and the second look at them.
        Clock busy = new Clock() {
            @Override
            public Instant instant() {
                Runnable once = meanwhile[0];
                meanwhile[0] = null;
                if (once != null) {
                    once.run();
                }
                return clock.instant();
            }

            @Override
            public java.time.ZoneId getZone() {
                return clock.getZone();
            }

            @Override
            public Clock withZone(java.time.ZoneId zone) {
                return this;
            }
        };
        ServedTls read = new ServedTls(TlsConfig.of(chain, key), busy);
        SslContext before = read.forClients();
        install("second");
        meanwhile[0] = () -> {
            try {
                install("third");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        };
        assertTrue(assertThrows(IllegalArgumentException.class, read::reload).getMessage()
                .contains("were being changed while they were read"));
        assertSame(before, read.forClients());
        read.look();
        read.look();
        assertEquals(1, log.with("INFO", "certificate renewed, CN=third").size(), log::toString);
    }

    @Test
    @DisplayName("a certificate near its end is spoken of once a day, until it is renewed")
    void nearItsEnd() throws Exception {
        // From yesterday, for thirty days more: a fifth of that is six days and a bit.
        lookTwice();
        clock.advance(DAY.multipliedBy(23));
        lookTwice();
        assertEquals(0, log.with("WARNING").size(), log::toString);
        clock.advance(DAY);
        lookTwice();
        assertEquals(1, log.with("WARNING", "has to be renewed soon", "CN=first").size(), log::toString);
        clock.advance(DAY);
        lookTwice();
        assertEquals(2, log.with("WARNING", "has to be renewed soon").size());
        clock.advance(DAY.multipliedBy(6));
        lookTwice();
        assertEquals(1, log.with("WARNING", "has expired", chain.toString()).size(), log::toString);

        install("second", clock.instant().minus(DAY), clock.instant().plus(DAY.multipliedBy(365)));
        lookTwice();
        clock.advance(DAY.multipliedBy(350));
        lookTwice();
        assertEquals(3, log.with("WARNING").size(), "two weeks are enough for one that lasts a year");
        clock.advance(DAY.multipliedBy(2));
        lookTwice();
        assertEquals(1, log.with("WARNING", "has to be renewed soon", "CN=second").size());
    }

    @Test
    @DisplayName("whoever asks for a reload does not wait for a disk that has stopped answering")
    void aDiskThatDoesNotAnswer() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch answered = new CountDownLatch(1);
        ServedTls stuck = new ServedTls(TlsConfig.of(chain, key), new Clock() {
            @Override
            public Instant instant() {
                reading.countDown();
                try {
                    answered.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return clock.instant();
            }

            @Override
            public java.time.ZoneId getZone() {
                return clock.getZone();
            }

            @Override
            public Clock withZone(java.time.ZoneId zone) {
                return this;
            }
        });
        Thread looking = new Thread(stuck::look);
        looking.start();
        try {
            reading.await();
            assertTimeoutPreemptively(Duration.ofSeconds(30), () -> assertTrue(
                    assertThrows(IllegalArgumentException.class, stuck::reload).getMessage()
                            .contains("not answering")));
        } finally {
            answered.countDown();
            looking.join();
        }
        assertTrue(stuck.reload().startsWith("certificate unchanged"));
    }
}
