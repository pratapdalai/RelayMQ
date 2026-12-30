package com.relaymq.server.amqp;

import com.relaymq.amqp.codec.Binary;
import com.relaymq.amqp.codec.Symbol;
import com.relaymq.amqp.transport.AmqpFraming;
import com.relaymq.amqp.transport.Performative;
import com.relaymq.amqp.transport.SaslPerformative;
import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Credentials;
import com.relaymq.server.ConnectionLimit;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Authenticator;
import com.relaymq.server.security.LoginLimit;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One login per connection, on the AMQP listener.
 *
 * <p>A peer may send as many frames as it likes in one write, and by the time a login has failed
 * the ones behind it have been read and are waiting. The hang-up does not reach them. Each one that
 * is acted on is a password checked for a peer that has already been turned away.
 */
class AmqpLoginTest {

    @TempDir
    Path directory;

    private final AtomicInteger checked = new AtomicInteger();
    private QueueManager manager;

    @BeforeEach
    void open() throws Exception {
        manager = QueueManager.open(directory);
    }

    @AfterEach
    void close() throws Exception {
        manager.close();
    }

    /** One user, and a count of how often anybody's password was checked. */
    private Authenticator counting() {
        return credentials -> {
            checked.incrementAndGet();
            if (credentials instanceof Credentials.Password password
                    && password.username().equals("alice")
                    && new String(password.password()).equals("right")) {
                return new Principal("alice", Set.of());
            }
            throw new AuthenticationException("wrong password");
        };
    }

    private static SaslPerformative.Init plain(String password) {
        return new SaslPerformative.Init(Symbol.of("PLAIN"),
                Binary.of(("\0alice\0" + password).getBytes(StandardCharsets.UTF_8)), null);
    }

    /** Keeps the outcomes, counts the other frames, notes the close, and does nothing else. */
    private static final class Peer implements AmqpConnection.Output {

        private final List<Integer> outcomes = new ArrayList<>();
        private int amqpFrames;
        private boolean closed;

        @Override
        public ByteBufAllocator alloc() {
            return UnpooledByteBufAllocator.DEFAULT;
        }

        @Override
        public void write(ByteBuf frame) {
            try {
                if (frame.getByte(frame.readerIndex()) == 'A') {
                    return;
                }
                if (AmqpFraming.readHeader(frame).type() == AmqpFraming.TYPE_AMQP) {
                    amqpFrames++;
                } else if (SaslPerformative.read(frame) instanceof SaslPerformative.Outcome outcome) {
                    outcomes.add(outcome.code().intValue());
                }
            } finally {
                frame.release();
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void closeWhenFlushed() {
            closed = true;
        }

        @Override
        public void closeOncePeerHasClosed() {
            closed = true;
        }

        @Override
        public void expectProtocolHeader() {
        }
    }

    private AmqpConnection connection(Peer peer) {
        SecurityConfig security = new SecurityConfig(counting(), AccessPolicy.allowEverything(),
                null, true);
        AmqpConnection connection = new AmqpConnection(manager, security, peer, false, "test",
                new AmqpLinkRegistry(), Runnable::run, Runnable::run);
        connection.onProtocolHeader(AmqpFraming.SASL_PROTOCOL_HEADER);
        return connection;
    }

    @Test
    @DisplayName("a login that failed is the last one its connection gets")
    void nothingIsCheckedAfterALoginHasFailed() {
        Peer peer = new Peer();
        AmqpConnection connection = connection(peer);

        for (int guess = 0; guess < 199; guess++) {
            connection.onSaslPerformative(plain("guess-" + guess));
        }
        connection.onSaslPerformative(plain("right"));

        assertEquals(1, checked.get(), "one connection, one password checked");
        assertEquals(List.of(SaslPerformative.Outcome.AUTH_FAILED), peer.outcomes);
        assertTrue(peer.closed);
    }

    @Test
    @DisplayName("a peer that has been wrong too often is told to come back, and not that it failed")
    void tooManyFailuresIsATemporaryRefusal() {
        SecurityConfig security = new SecurityConfig(counting(), AccessPolicy.allowEverything(),
                null, true, new LoginLimit(1, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC)));
        List<Integer> outcomes = new ArrayList<>();
        for (String password : List.of("guess", "right")) {
            Peer peer = new Peer();
            AmqpConnection connection = new AmqpConnection(manager, security, peer, false, "test",
                    new AmqpLinkRegistry(), Runnable::run, Runnable::run);
            connection.onProtocolHeader(AmqpFraming.SASL_PROTOCOL_HEADER);
            connection.onSaslPerformative(plain(password));
            outcomes.addAll(peer.outcomes);
            assertTrue(peer.closed);
        }

        assertEquals(List.of(SaslPerformative.Outcome.AUTH_FAILED, SaslPerformative.Outcome.SYS_TEMP),
                outcomes);
        assertEquals(1, checked.get(), "the second was not looked at");
    }

    @Test
    @DisplayName("a connection that has logged in cannot log in again as somebody else")
    void nothingIsCheckedAfterALoginHasSucceeded() {
        Peer peer = new Peer();
        AmqpConnection connection = connection(peer);

        connection.onSaslPerformative(plain("right"));
        connection.onSaslPerformative(plain("guess"));

        assertEquals(1, checked.get(), "one connection, one password checked");
        assertTrue(peer.closed, "a SASL frame after the outcome is a peer out of step");
    }

    @Test
    @DisplayName("a peer that skips the login is served nothing and takes no place in the count")
    void nothingIsServedBeforeTheLogin() {
        Peer peer = new Peer();
        AmqpConnection connection = connection(peer);
        ConnectionLimit limit = new ConnectionLimit(1);
        connection.limitConnections(limit);

        connection.onPerformative(0, openFrame(), Unpooled.EMPTY_BUFFER);

        assertEquals(0, peer.amqpFrames, "not even an open");
        assertTrue(peer.closed);
        assertTrue(limit.admit(false), "the only place is still free");
    }

    @Test
    @DisplayName("a peer that has logged in still has to start the AMQP layer before using it")
    void theLoginIsFollowedByTheSecondHeader() {
        Peer hasty = new Peer();
        AmqpConnection connection = connection(hasty);
        connection.onSaslPerformative(plain("right"));
        connection.onPerformative(0, openFrame(), Unpooled.EMPTY_BUFFER);
        assertEquals(0, hasty.amqpFrames);
        assertTrue(hasty.closed);

        Peer orderly = new Peer();
        connection = connection(orderly);
        connection.onSaslPerformative(plain("right"));
        connection.onProtocolHeader(AmqpFraming.AMQP_PROTOCOL_HEADER);
        connection.onPerformative(0, openFrame(), Unpooled.EMPTY_BUFFER);
        assertEquals(1, orderly.amqpFrames, "the broker's own open");
        assertFalse(orderly.closed);
    }

    private static Performative.Open openFrame() {
        return new Performative.Open("nobody", null, null, null, null, null, null, null, null,
                null);
    }
}
