package com.relaymq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Credentials on the wire, and the one way a password usually reaches a log file.
 *
 * <p>Brokers log the commands they handle. A record's generated {@code toString} prints every
 * component, so a {@code Connect} carrying a password would print it — into the log, into whatever
 * ships the log, and into the backups of both. {@link #passwordIsNeverPrinted()} is the test that
 * holds that shut.
 */
class CredentialsTest {

    private static final String PASSWORD = "correct horse battery staple";

    private static final FrameCodec CODEC = FrameCodec.at(Protocol.VERSION);

    private static Command roundTrip(Command command) {
        ByteBuf buffer = Unpooled.buffer();
        try {
            CODEC.encodeCommand(buffer, 1, command);
            buffer.readInt(); // the length prefix, which the frame decoder would have consumed
            return CODEC.decodeCommand(buffer).command();
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("a password survives the round trip, bytes intact")
    void passwordRoundTrips() {
        Command.Connect sent = new Command.Connect(Protocol.VERSION, "payments-service",
                Credentials.password("alice", PASSWORD.toCharArray()));

        Command.Connect received = assertInstanceOf(Command.Connect.class, roundTrip(sent));
        Credentials.Password credentials =
                assertInstanceOf(Credentials.Password.class, received.credentials());

        assertEquals("alice", credentials.username());
        assertArrayEquals(PASSWORD.toCharArray(), credentials.password());
        assertEquals(sent, received);
    }

    @Test
    @DisplayName("a password with non-ASCII characters survives too")
    void nonAsciiPasswordRoundTrips() {
        char[] password = "pässwörd with 日本語 and emoji 🔐".toCharArray();
        Command.Connect sent = new Command.Connect(Protocol.VERSION, "client",
                Credentials.password("user", password.clone()));

        Command.Connect received = assertInstanceOf(Command.Connect.class, roundTrip(sent));
        assertArrayEquals(password,
                ((Credentials.Password) received.credentials()).password());
    }

    @Test
    @DisplayName("an anonymous connect round trips and carries nothing")
    void anonymousRoundTrips() {
        Command.Connect sent = Command.Connect.anonymous(Protocol.VERSION, "client");
        Command.Connect received = assertInstanceOf(Command.Connect.class, roundTrip(sent));

        assertInstanceOf(Credentials.Anonymous.class, received.credentials());
        assertEquals(Credentials.MECHANISM_ANONYMOUS, received.credentials().mechanism());
        assertEquals(sent, received);
    }

    @Test
    @DisplayName("the password is never printed, by the credentials or by the command")
    void passwordIsNeverPrinted() {
        Credentials.Password credentials = (Credentials.Password)
                Credentials.password("alice", PASSWORD.toCharArray());
        Command.Connect connect =
                new Command.Connect(Protocol.VERSION, "payments-service", credentials);

        for (String printed : new String[]{credentials.toString(), connect.toString()}) {
            assertFalse(printed.contains(PASSWORD),
                    "this string would end up in a log file: " + printed);
            assertTrue(printed.contains("redacted"), printed);
            // The user name is fine, and is the part an operator actually needs.
            assertTrue(printed.contains("alice"), printed);
        }
    }

    @Test
    @DisplayName("the password can be wiped, and copies do not share the array")
    void passwordCanBeWiped() {
        char[] original = PASSWORD.toCharArray();
        Credentials.Password credentials = (Credentials.Password)
                Credentials.password("alice", original);

        // The caller's array is theirs: clearing it must not empty the credentials.
        Arrays.fill(original, '\0');
        assertArrayEquals(PASSWORD.toCharArray(), credentials.password());

        // And what password() hands out is a copy, so a caller clearing it changes nothing here.
        char[] handedOut = credentials.password();
        Arrays.fill(handedOut, '\0');
        assertArrayEquals(PASSWORD.toCharArray(), credentials.password());

        credentials.clear();
        assertArrayEquals(new char[PASSWORD.length()], credentials.password());
    }

    @Test
    @DisplayName("equality covers the user name and the password")
    void equality() {
        Credentials same = Credentials.password("alice", PASSWORD.toCharArray());
        assertEquals(Credentials.password("alice", PASSWORD.toCharArray()), same);
        assertNotEquals(Credentials.password("alice", "other".toCharArray()), same);
        assertNotEquals(Credentials.password("bob", PASSWORD.toCharArray()), same);
        assertNotEquals(Credentials.anonymous(), same);

        // The hash is of the user name only: a hash of the password would be a weak digest of it
        // sitting in whatever map these end up in.
        assertEquals("alice".hashCode(), same.hashCode());
    }

    @Test
    @DisplayName("a blank user name is refused")
    void blankUsernameRefused() {
        assertThrows(IllegalArgumentException.class,
                () -> Credentials.password("", PASSWORD.toCharArray()));
        assertThrows(IllegalArgumentException.class,
                () -> Credentials.password("   ", PASSWORD.toCharArray()));
        assertThrows(NullPointerException.class,
                () -> Credentials.password(null, PASSWORD.toCharArray()));
    }

    @Test
    @DisplayName("an unknown mechanism is refused rather than guessed at")
    void unknownMechanismRefused() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            CODEC.encodeCommand(buffer, 1,
                    Command.Connect.anonymous(Protocol.VERSION, "client"));
            buffer.readInt();
            // Overwrite the mechanism byte, which is the last one an anonymous connect writes.
            buffer.setByte(buffer.writerIndex() - 1, (byte) 99);

            ProtocolException failure = assertThrows(ProtocolException.class,
                    () -> CODEC.decodeCommand(buffer));
            assertTrue(failure.getMessage().contains("mechanism"), failure.getMessage());
        } finally {
            buffer.release();
        }
    }

    @Test
    @DisplayName("an absurd password length is refused before anything is allocated for it")
    void oversizedPasswordRefused() {
        ByteBuf buffer = Unpooled.buffer();
        try {
            buffer.writeByte(Command.CODE_CONNECT);
            buffer.writeByte(0);
            buffer.writeInt(1);
            buffer.writeInt(Protocol.VERSION);
            WireFormat.writeString(buffer, "client");
            buffer.writeByte(Credentials.MECHANISM_PASSWORD);
            WireFormat.writeString(buffer, "alice");
            buffer.writeInt(Integer.MAX_VALUE); // a length the frame plainly does not contain

            assertThrows(ProtocolException.class, () -> CODEC.decodeCommand(buffer));
        } finally {
            buffer.release();
        }
    }
}
