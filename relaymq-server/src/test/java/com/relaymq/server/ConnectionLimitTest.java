package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.SecurityConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The ceiling on connected clients: the count itself, and who the handshake lets past it.
 *
 * <p>Through {@link CommandHandler} and not a socket, which is what the handler being a plain
 * command-in, response-out function is for. Who is let in is decided entirely there, and a test that
 * opened sockets to find out would be starting a broker to exercise an {@code if}. What the socket
 * adds -- that a refused client is hung up on, and that a place comes back when a connection drops
 * -- is {@link ResourceLimitIntegrationTest}'s.
 */
class ConnectionLimitTest {

    /** Cheap hashing: these tests check who is let in, not how long a hash takes. */
    private static final int FAST = 10_000;

    @TempDir
    Path tempDir;

    private QueueManager manager;

    @BeforeEach
    void open() throws IOException {
        manager = QueueManager.open(tempDir.resolve("data"));
    }

    @AfterEach
    void close() throws IOException {
        manager.close();
    }

    // ----------------------------------------------------------------------------------------
    // The count
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("as many as the limit are admitted, and the next is not")
    void admitsUpToTheLimit() {
        ConnectionLimit limit = new ConnectionLimit(2);

        assertTrue(limit.admit(false));
        assertTrue(limit.admit(false), "the limit itself is a connection that is allowed");
        assertFalse(limit.admit(false), "one past the limit is the first that is not");

        assertEquals(2, limit.open(), "a refused connection is not counted as open");
        assertEquals(1, limit.refused());
    }

    @Test
    @DisplayName("a released place is the next caller's")
    void aReleasedPlaceCanBeTakenAgain() {
        ConnectionLimit limit = new ConnectionLimit(1);
        assertTrue(limit.admit(false));
        assertFalse(limit.admit(false));

        limit.release();

        assertEquals(0, limit.open());
        assertTrue(limit.admit(false));
    }

    @Test
    @DisplayName("a privileged caller is admitted past the limit, and counted")
    void thePrivilegedAreAdmittedAndCounted() {
        ConnectionLimit limit = new ConnectionLimit(1);
        assertTrue(limit.admit(false));

        assertTrue(limit.admit(true), "the limit must never be what locks an administrator out");

        // Counted, so the figure an operator reads is how many connections there are and not how
        // many there are of the kind the limit applies to.
        assertEquals(2, limit.open());
        assertEquals(0, limit.refused(), "letting somebody in is not a refusal");
        assertFalse(limit.admit(false), "and nobody ordinary gets in behind them");
    }

    @Test
    @DisplayName("with no limit nobody is refused")
    void unlimitedRefusesNobody() {
        ConnectionLimit limit = ConnectionLimit.unlimited();
        for (int i = 0; i < 1_000; i++) {
            assertTrue(limit.admit(false));
        }
        assertEquals(1_000, limit.open(), "connections are counted whether or not they are limited");
        assertEquals(ConnectionLimit.UNLIMITED, limit.max());
        assertEquals(0, limit.refused());
    }

    @Test
    @DisplayName("releasing a place nobody holds is a bug, and says so")
    void releasingTwiceIsRefused() {
        ConnectionLimit limit = new ConnectionLimit(1);
        limit.admit(false);
        limit.release();

        // Silently allowing this would let the count go negative, and a negative count is a limit
        // that admits more than it says for the rest of the broker's life.
        assertThrows(IllegalStateException.class, limit::release);
        assertEquals(0, limit.open());
    }

    @Test
    @DisplayName("a negative limit is refused, and the refusal a client reads names the limit")
    void theLimitIsValidatedAndNamed() {
        assertThrows(IllegalArgumentException.class, () -> new ConnectionLimit(-1));
        assertTrue(new ConnectionLimit(25).refusal().contains("25"),
                "a client told it was refused should be told what the ceiling is");
    }

    // ----------------------------------------------------------------------------------------
    // The handshake, on a broker with no policy
    // ----------------------------------------------------------------------------------------

    private static Response connect(CommandHandler handler, Session session) {
        return handler.handle(session, Command.Connect.anonymous(Protocol.VERSION, "a-client"));
    }

    private static ErrorCode errorCodeOf(Response response) {
        return assertInstanceOf(Response.Error.class, response,
                "expected an error, got " + response).errorCode();
    }

    @Test
    @DisplayName("a client past the limit is refused, and its session is not connected")
    void aClientPastTheLimitIsRefused() {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = handlerWithoutPolicy(limit);
        assertInstanceOf(Response.Connected.class, connect(handler, new Session()));

        Session refused = new Session();
        Response.Error error = assertInstanceOf(Response.Error.class, connect(handler, refused));

        assertEquals(ErrorCode.TOO_MANY_CONNECTIONS, error.errorCode());
        assertTrue(error.message().contains("1 client connection"), error.message());
        assertFalse(refused.isConnected(),
                "a refused session must not be left able to send commands");
        assertEquals(ErrorCode.NOT_CONNECTED,
                errorCodeOf(handler.handle(refused, new Command.Ping())),
                "and the broker must go on treating it as a stranger");
        assertEquals(1, limit.open());
    }

    @Test
    @DisplayName("a disconnection gives the place back, exactly once")
    void disconnectingFreesThePlace() {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = handlerWithoutPolicy(limit);
        Session first = new Session();
        connect(handler, first);

        handler.onDisconnect(first);
        assertEquals(0, limit.open());
        assertInstanceOf(Response.Connected.class, connect(handler, new Session()),
                "the place a client left is the next client's");

        // A channel can report itself inactive and then fail, which reaches onDisconnect twice.
        // The second must not hand back a place that now belongs to somebody else.
        handler.onDisconnect(first);
        assertEquals(1, limit.open());
    }

    @Test
    @DisplayName("a refused client going away does not free anybody else's place")
    void aRefusedSessionHoldsNothingToGiveBack() {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = handlerWithoutPolicy(limit);
        connect(handler, new Session());
        Session refused = new Session();
        connect(handler, refused);

        // The broker hangs up on a refused client, so this runs for every refusal. If it released,
        // each refusal would let one more client in and the limit would hold for exactly one try.
        handler.onDisconnect(refused);

        assertEquals(1, limit.open());
        assertEquals(ErrorCode.TOO_MANY_CONNECTIONS, errorCodeOf(connect(handler, new Session())));
    }

    @Test
    @DisplayName("a socket that never connected holds no place and gives none back")
    void aSessionThatNeverConnectedHoldsNothing() {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = handlerWithoutPolicy(limit);
        connect(handler, new Session());

        handler.onDisconnect(new Session());

        assertEquals(1, limit.open());
    }

    @Test
    @DisplayName("a handshake that fails for another reason takes no place")
    void aRefusedHandshakeTakesNoPlace() {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = handlerWithoutPolicy(limit);

        Session wrongVersion = new Session();
        assertEquals(ErrorCode.UNSUPPORTED_VERSION, errorCodeOf(handler.handle(wrongVersion,
                Command.Connect.anonymous(Protocol.VERSION + 1, "from-the-future"))));
        assertEquals(0, limit.open());

        Session connected = new Session();
        connect(handler, connected);
        assertEquals(ErrorCode.PROTOCOL_ERROR, errorCodeOf(connect(handler, connected)),
                "connecting twice on one session is refused as it always was");
        assertEquals(1, limit.open(), "and must not count the one session twice");
        handler.onDisconnect(connected);
        assertEquals(0, limit.open());
    }

    @Test
    @DisplayName("without a policy the limit applies to everybody")
    void withoutAPolicyNobodyIsPrivileged() {
        // Under an unrestricted policy every caller is allowed everything, administration included.
        // If that made every caller an administrator for this purpose, the limit would admit
        // everyone and mean nothing -- on exactly the brokers least likely to notice.
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = handlerWithoutPolicy(limit);
        connect(handler, new Session());

        assertEquals(ErrorCode.TOO_MANY_CONNECTIONS, errorCodeOf(connect(handler, new Session())));
    }

    private CommandHandler handlerWithoutPolicy(ConnectionLimit limit) {
        return new CommandHandler(manager, SecurityConfig.insecureDevelopment(),
                BrokerMetrics.standalone(),
                com.relaymq.server.replication.ReplicationService.standalone(manager), limit);
    }

    // ----------------------------------------------------------------------------------------
    // The handshake, on a broker that knows who is who
    // ----------------------------------------------------------------------------------------

    private CommandHandler securedHandler(ConnectionLimit limit) throws IOException {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                user("producer", "producer"),
                user("operator", "operator"),
                user("replica", "replica"),
                user("queue-admin", "queue-admin"),
                ""));
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("producer", "ORDERS.*", Permission.PUT),
                AccessPolicy.rule("operator", Protocol.BROKER_TARGET, Permission.ADMIN),
                AccessPolicy.rule("replica", Protocol.BROKER_TARGET, Permission.REPLICATE),
                AccessPolicy.rule("queue-admin", "ORDERS.*", Permission.ADMIN)));
        return new CommandHandler(manager,
                new SecurityConfig(PasswordFileAuthenticator.load(users), policy, null, true),
                BrokerMetrics.standalone(),
                com.relaymq.server.replication.ReplicationService.standalone(manager), limit);
    }

    private static String user(String name, String role) {
        return name + ":" + PasswordHash.hash((name + "-password").toCharArray(), FAST) + ":" + role;
    }

    private static Response connectAs(CommandHandler handler, Session session, String user) {
        return connectAs(handler, session, user, user + "-password");
    }

    private static Response connectAs(CommandHandler handler, Session session, String user,
                                      String password) {
        return handler.handle(session, new Command.Connect(Protocol.VERSION, user,
                Credentials.password(user, password.toCharArray())));
    }

    @Test
    @DisplayName("an administrator gets in to a full broker; an ordinary client does not")
    void anAdministratorIsLetInPastTheLimit() throws Exception {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = securedHandler(limit);
        assertInstanceOf(Response.Connected.class, connectAs(handler, new Session(), "producer"));
        assertEquals(ErrorCode.TOO_MANY_CONNECTIONS,
                errorCodeOf(connectAs(handler, new Session(), "producer")));

        // The moment a broker is full of clients is the moment somebody needs to look at it.
        Session operator = new Session();
        assertInstanceOf(Response.Connected.class, connectAs(handler, operator, "operator"));
        assertEquals(2, limit.open(), "let in, and counted like anybody else");

        handler.onDisconnect(operator);
        assertEquals(1, limit.open(), "and counted out again when they go");
    }

    @Test
    @DisplayName("a replica gets in to a full broker")
    void aReplicaIsLetInPastTheLimit() throws Exception {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = securedHandler(limit);
        connectAs(handler, new Session(), "producer");

        // Refusing a replica does not shed load. It stops the leader being able to acknowledge a
        // write that waits for one, which turns one connection too many into an outage.
        assertInstanceOf(Response.Connected.class, connectAs(handler, new Session(), "replica"));
    }

    @Test
    @DisplayName("rights over some queues are not rights over the broker")
    void administeringAQueueIsNotEnough() throws Exception {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = securedHandler(limit);
        connectAs(handler, new Session(), "producer");

        // Otherwise the way round the limit would be to be granted ADMIN on a queue of your own,
        // which an application team is routinely given.
        assertEquals(ErrorCode.TOO_MANY_CONNECTIONS,
                errorCodeOf(connectAs(handler, new Session(), "queue-admin")));
    }

    @Test
    @DisplayName("a wrong password is told it is wrong, not that the broker is full")
    void aFailedAuthenticationLearnsNothingAndTakesNothing() throws Exception {
        ConnectionLimit limit = new ConnectionLimit(1);
        CommandHandler handler = securedHandler(limit);
        connectAs(handler, new Session(), "producer");

        // Authentication first. Answering "full" before checking the password would tell anybody
        // who can reach the port how busy the broker is, and would let them hold places without
        // credentials if the count came first.
        assertEquals(ErrorCode.AUTHENTICATION_FAILED,
                errorCodeOf(connectAs(handler, new Session(), "operator", "not-the-password")));
        assertEquals(1, limit.open());
        assertEquals(0, limit.refused(), "a failed login is not a connection the limit refused");
    }
}
