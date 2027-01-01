package com.relaymq.server.admin;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.SyncPolicy;
import com.relaymq.core.wal.WriteAheadLog;
import com.relaymq.protocol.Credentials;
import com.relaymq.protocol.Protocol;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.TestPorts;
import com.relaymq.server.UnfinishedRequests;
import com.relaymq.server.replication.ReplicationConfig;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Audit;
import com.relaymq.server.security.AuthenticationException;
import com.relaymq.server.security.Authenticator;
import com.relaymq.server.security.PasswordFileAuthenticator;
import com.relaymq.server.security.PasswordHash;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TestCertificates;
import com.relaymq.server.security.TlsConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.text.MessageFormat;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The admin API over a real socket: who gets in, what they may do, and that doing it through a
 * browser is the same as doing it over the wire.
 */
class AdminEndpointTest {

    /** Cheap hashing: these tests check who is let in, not how long a hash takes. */
    private static final int FAST = 10_000;

    private static final String ORDERS = "ORDERS.NEW";

    @TempDir
    Path tempDir;

    private QueueManager manager;
    private RelayMqServer server;
    private Handler auditHandler;

    private SecurityConfig security(TlsConfig tls) throws Exception {
        Path users = tempDir.resolve("users");
        Files.writeString(users, String.join("\n",
                "admin:" + PasswordHash.hash("admin-password".toCharArray(), FAST) + ":admin",
                "watcher:" + PasswordHash.hash("watcher-password".toCharArray(), FAST) + ":watcher",
                ""));
        AccessPolicy policy = AccessPolicy.of(List.of(
                AccessPolicy.rule("admin", "*",
                        Permission.ADMIN, Permission.BROWSE, Permission.PUT,
                        Permission.CONSUME),
                // A rule of its own, because a wildcard deliberately never covers $broker: an
                // operator who writes admin:* means every queue, and reading that as "and also
                // reload the user file" would grant more than was asked for. The admin API reaches
                // broker-level commands, so it needs what a wildcard will not give it.
                AccessPolicy.rule("admin", Protocol.BROKER_TARGET,
                        Permission.ADMIN, Permission.BROWSE),
                // Allowed to look and not to touch, which is the interesting principal: every
                // refusal it meets has to come from the policy and not from the endpoint.
                AccessPolicy.rule("watcher", "*", Permission.BROWSE),
                AccessPolicy.rule("watcher", Protocol.BROKER_TARGET, Permission.BROWSE)));
        return new SecurityConfig(PasswordFileAuthenticator.load(users), policy, tls,
                tls == null);
    }

    private void startBroker(AdminConfig admin, TlsConfig tls) throws Exception {
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, Duration.ofSeconds(30)));
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(security(tls))
                .withAdmin(admin));
    }

    /** The common case: an authenticated, writable, plaintext endpoint on a loopback broker. */
    private void startBroker() throws Exception {
        startBroker(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT), null);
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (auditHandler != null) {
            Logger.getLogger(Audit.LOGGER_NAME).removeHandler(auditHandler);
            auditHandler = null;
        }
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    // ---------------------------------------------------------------- requests

    private String url(String path) {
        return "http://127.0.0.1:" + server.adminPort() + path;
    }

    private HttpResponse<String> get(String path, String credentials) throws Exception {
        return send("GET", path, credentials, HttpClient.newHttpClient(), url(path));
    }

    private HttpResponse<String> send(String method, String path, String credentials,
                                      HttpClient client, String target, String... headers)
            throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(target))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (credentials != null) {
            request.header("Authorization", "Basic " + Base64.getEncoder()
                    .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        for (int i = 0; i < headers.length; i += 2) {
            request.header(headers[i], headers[i + 1]);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String credentials) throws Exception {
        return send("POST", path, credentials, HttpClient.newHttpClient(), url(path));
    }

    // ------------------------------------------------------- prepared transactions

    /** Prepares a transaction directly on the broker, as a client would have over the wire. */
    private com.relaymq.api.txn.Xid prepareABranch(String name) throws Exception {
        com.relaymq.api.txn.Xid xid = new com.relaymq.api.txn.Xid(1,
                "global-transaction".getBytes(StandardCharsets.UTF_8),
                name.getBytes(StandardCharsets.UTF_8));
        long txn = manager.beginTransaction();
        manager.put(ORDERS, "order-1".getBytes(StandardCharsets.UTF_8),
                QueueManager.PutOptions.defaults().inTransaction(txn));
        manager.prepare(txn, xid);
        return xid;
    }

    @Test
    @DisplayName("the in-doubt branches are listed, with the text an operator will paste back")
    void listsPreparedTransactions() throws Exception {
        startBroker();
        com.relaymq.api.txn.Xid branch = prepareABranch("a");

        HttpResponse<String> response = get("/api/v1/transactions", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"xid\":\"" + branch.canonical() + "\""),
                response.body());
        assertTrue(response.body().contains("\"formatId\":1"), response.body());
    }

    @Test
    @DisplayName("nothing in doubt is an empty list, not an error")
    void listsNothingWhenNothingIsInDoubt() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/api/v1/transactions", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertEquals("{\"transactions\":[]}", response.body());
    }

    @Test
    @DisplayName("a branch is committed through the API, and is gone afterwards")
    void commitsAPreparedTransaction() throws Exception {
        startBroker();
        com.relaymq.api.txn.Xid branch = prepareABranch("a");

        HttpResponse<String> response = post(
                "/api/v1/transactions/" + branch.canonical() + "/commit", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth(),
                "its put became visible");
        assertEquals("{\"transactions\":[]}",
                get("/api/v1/transactions", "admin:admin-password").body());
    }

    @Test
    @DisplayName("a branch is rolled back through the API")
    void rollsBackAPreparedTransaction() throws Exception {
        startBroker();
        com.relaymq.api.txn.Xid branch = prepareABranch("a");

        HttpResponse<String> response = post(
                "/api/v1/transactions/" + branch.canonical() + "/rollback", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a percent-encoded branch identifier is the same branch")
    void acceptsAnEncodedBranchIdentifier() throws Exception {
        startBroker();
        com.relaymq.api.txn.Xid branch = prepareABranch("a");

        // Colons need no escaping in a path segment, but a client that escapes them is not wrong,
        // and a console that round-trips the identifier through encodeURIComponent may well.
        String encoded = branch.canonical().replace(":", "%3A");
        assertEquals(200,
                post("/api/v1/transactions/" + encoded + "/commit", "admin:admin-password")
                        .statusCode());
    }

    @Test
    @DisplayName("text that is not a branch identifier is a bad request, not a missing one")
    void refusesAMalformedBranchIdentifier() throws Exception {
        startBroker();

        HttpResponse<String> response =
                post("/api/v1/transactions/not-an-xid/commit", "admin:admin-password");

        assertEquals(400, response.statusCode());
        assertTrue(response.body().contains("formatId"), response.body());
    }

    @Test
    @DisplayName("a branch this broker does not hold is refused, and says so")
    void refusesAnUnknownBranch() throws Exception {
        startBroker();

        HttpResponse<String> response =
                post("/api/v1/transactions/1:6161:6262/commit", "admin:admin-password");

        assertEquals(400, response.statusCode());
        assertTrue(response.body().contains("no prepared transaction"), response.body());
    }

    @Test
    @DisplayName("a branch answers only commit and rollback")
    void refusesAnotherBranchRoute() throws Exception {
        startBroker();

        assertEquals(404,
                post("/api/v1/transactions/1:6161:6262/forget", "admin:admin-password")
                        .statusCode());
        assertEquals(405,
                get("/api/v1/transactions/1:6161:6262/commit", "admin:admin-password")
                        .statusCode());
    }

    @Test
    @DisplayName("a watcher may not see or resolve what is in doubt")
    void aWatcherCannotTouchPreparedTransactions() throws Exception {
        startBroker();
        com.relaymq.api.txn.Xid branch = prepareABranch("a");

        // Browse on everything, admin on nothing: the list names distributed transactions that are
        // somebody else's business, and resolving one decides their outcome.
        assertEquals(403, get("/api/v1/transactions", "watcher:watcher-password").statusCode());
        assertEquals(403,
                post("/api/v1/transactions/" + branch.canonical() + "/commit",
                        "watcher:watcher-password").statusCode());
        assertFalse(manager.preparedTransactions().isEmpty(), "refused, not resolved");
    }

    @Test
    @DisplayName("a read-only endpoint lists what is in doubt and resolves nothing")
    void aReadOnlyEndpointWillNotResolve() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);
        com.relaymq.api.txn.Xid branch = prepareABranch("a");

        assertEquals(200, get("/api/v1/transactions", "admin:admin-password").statusCode());
        assertEquals(403,
                post("/api/v1/transactions/" + branch.canonical() + "/commit",
                        "admin:admin-password").statusCode());
        assertFalse(manager.preparedTransactions().isEmpty());
    }

    // ---------------------------------------------------------------- who gets in

    @Test
    @DisplayName("a request with no credentials is challenged")
    void unauthenticatedIsChallenged() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/api/v1/queues", null);

        assertEquals(401, response.statusCode());
        // What tells a client that is not the console which kind of credential to send.
        assertTrue(response.headers().firstValue("WWW-Authenticate").orElse("")
                .startsWith("Basic "), response.headers().map().toString());
        assertEquals("application/json; charset=utf-8",
                response.headers().firstValue("Content-Type").orElseThrow());
    }

    @Test
    @DisplayName("a wrong password is refused and says nothing about why")
    void aWrongPasswordIsRefused() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/api/v1/queues", "admin:not-the-password");

        assertEquals(401, response.statusCode());
        assertFalse(response.body().contains("no such user"));
        assertFalse(response.body().contains("wrong password"));
    }

    @Test
    @DisplayName("the right password reads the queues")
    void aGoodPasswordReadsTheQueues() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/api/v1/queues", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains(ORDERS), response.body());
        // An administrative answer describes one moment; a cached one describes a moment that has
        // passed.
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElseThrow());
    }

    // ---------------------------------------------------------------- what they may do

    @Test
    @DisplayName("the policy that governs the wire governs the browser")
    void thePolicyIsTheSamePolicy() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        // watcher holds BROWSE and not ADMIN, so it may read a queue and not empty one. Nothing in
        // the endpoint knows that; it comes back from the same CommandHandler the wire goes through.
        assertEquals(200, get("/api/v1/queues/" + ORDERS, "watcher:watcher-password").statusCode());
        HttpResponse<String> refused = post("/api/v1/queues/" + ORDERS + "/purge",
                "watcher:watcher-password");

        assertEquals(403, refused.statusCode());
        assertTrue(refused.body().contains("NOT_AUTHORIZED"), refused.body());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a purge over HTTP really purges, and is written to the audit log")
    void aPurgeOverHttpIsARealPurge() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));
        List<String> audited = captureAudit();

        HttpResponse<String> response = post("/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
        // The whole justification for routing through CommandHandler rather than reaching the queue
        // manager directly: "who emptied this queue" has an answer, and it is the same answer a
        // purge from the CLI would have left.
        assertTrue(audited.stream().anyMatch(line -> line.contains("principal=admin")
                        && line.contains("operation=purge")),
                "audit log held: " + audited);
    }

    @Test
    @DisplayName("the subscriptions listing is served")
    void subscriptionsAreServed() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/api/v1/subscriptions", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("subscriptions"), response.body());
    }

    // ---------------------------------------------------------------- the read/write split

    @Test
    @DisplayName("a read-only endpoint refuses a write however good the credentials")
    void readOnlyRefusesAWrite() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = post("/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password");

        // 403 and not 404: the route exists, this deployment withholds it. admin holds every
        // permission there is, so nothing but the configuration is refusing here.
        assertEquals(403, response.statusCode());
        assertTrue(response.body().contains("read-only"), response.body());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a read-only endpoint still reads")
    void readOnlyStillReads() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);

        assertEquals(200, get("/api/v1/queues", "admin:admin-password").statusCode());
        HttpResponse<String> broker = get("/api/v1/broker", "admin:admin-password");
        assertEquals(200, broker.statusCode());
        assertTrue(broker.body().contains("\"protocolVersion\":14,\"oldestProtocolVersion\":12,"
                + "\"logFormat\":1"), broker.body());
    }

    @Test
    @DisplayName("a read-only endpoint serves HEAD, which reads nothing and changes nothing")
    void readOnlyServesHead() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);

        HttpResponse<String> response = send("HEAD", "/api/v1/queues", "admin:admin-password",
                HttpClient.newHttpClient(), url("/api/v1/queues"));

        // The case that pins HEAD's membership of the read methods. On a writable endpoint it makes
        // no difference which set HEAD is in, so only a read-only one can tell -- and classifying it
        // as a write would have a deployment refuse a request that cannot change anything.
        assertEquals(200, response.statusCode());
        assertEquals("", response.body());
    }

    @Test
    @DisplayName("a read-only endpoint refuses a write before asking who is asking")
    void readOnlyRefusesBeforeAuthenticating() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);

        HttpResponse<String> response = post("/api/v1/queues/" + ORDERS + "/purge", null);

        // No credentials at all, and still 403 rather than 401. The answer does not depend on who is
        // asking, so a read-only endpoint cannot be made to derive a password by anyone who can
        // reach the port.
        assertEquals(403, response.statusCode());
        assertTrue(response.headers().firstValue("WWW-Authenticate").isEmpty());
    }

    // ---------------------------------------------------------------- the transport

    @Test
    @DisplayName("a password sent to a plaintext endpoint is refused when TLS is configured")
    void aPasswordOverPlaintextIsRefused() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        TlsConfig tls = TlsConfig.of(issued.serverCertificate(), issued.serverKey());
        // TLS on the wire port, plain HTTP on the admin port, and no acknowledgement that plaintext
        // passwords are acceptable. This is the deployment the rule exists for.
        startBroker(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT), tls);

        HttpResponse<String> response = get("/api/v1/queues", "admin:admin-password");

        assertEquals(403, response.statusCode());
        assertTrue(response.body().contains("TLS"), response.body());
    }

    @Test
    @DisplayName("the same credentials work once the endpoint itself serves TLS")
    void httpsServesTheApi() throws Exception {
        List<String> audited = captureAudit();
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        TlsConfig tls = TlsConfig.of(issued.serverCertificate(), issued.serverKey());
        startBroker(AdminConfig.on(0), tls);

        HttpClient client = HttpClient.newBuilder()
                .sslContext(trusting(issued.caCertificate()))
                .build();
        HttpResponse<String> response = send("GET", "/api/v1/queues", "admin:admin-password",
                client, "https://localhost:" + server.adminPort() + "/api/v1/queues");

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains(ORDERS), response.body());
        // Not remote=localhost/127.0.0.1:1234: the JDK looks an address up when it starts TLS on it.
        assertTrue(audited.stream().anyMatch(line -> line.startsWith("auth ok")
                && line.contains(" remote=/")), audited.toString());
    }

    @Test
    @DisplayName("an address is written as numbers, whatever name it has been looked up as")
    void anAddressHasNoName() throws Exception {
        InetAddress named = InetAddress.getByAddress("10.0.0.7.example.com",
                new byte[] {(byte) 203, 0, 113, 9});
        assertEquals("/203.0.113.9:4000", AdminEndpoint.remoteOf(new InetSocketAddress(named, 4000)));
        assertEquals("/[0:0:0:0:0:0:0:1]:4000", AdminEndpoint.remoteOf(
                new InetSocketAddress(InetAddress.getByName("::1"), 4000)));
    }

    @Test
    @DisplayName("a proxy may be trusted to have terminated the TLS, if an operator says so")
    void tlsTerminatedByAProxyIsAccepted() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        TlsConfig tls = TlsConfig.of(issued.serverCertificate(), issued.serverKey());
        // The same broker and the same plain HTTP port as aPasswordOverPlaintextIsRefused, differing
        // only in what the operator said about what is in front of it. That is the whole point of
        // the third state: the broker cannot tell, and will not guess in either direction.
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY), tls);

        HttpResponse<String> response = get("/api/v1/queues", "admin:admin-password");

        assertEquals(200, response.statusCode(), response.body());
        assertTrue(response.body().contains(ORDERS), response.body());
    }

    @Test
    @DisplayName("a broker refuses to start with an admin port it cannot encrypt")
    void tlsWithoutACertificateIsRefused() {
        IllegalArgumentException refused = org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> ServerConfig.ephemeral().withAdmin(AdminConfig.on(9900)));

        // Refused at construction, not at bind. A broker that started and then served plaintext on a
        // port whose users believe it is encrypted is the one outcome that must not be reachable.
        assertTrue(refused.getMessage().contains("no TLS configuration"), refused.getMessage());
        assertTrue(refused.getMessage().contains("PLAINTEXT"), refused.getMessage());
    }

    // ---------------------------------------------------------------- the edges

    @Test
    @DisplayName("an unknown path is a 404 and an unsupported method a 405")
    void theEdgesAnswerSensibly() throws Exception {
        startBroker();

        assertEquals(404, get("/api/v1/nonsense", "admin:admin-password").statusCode());
        assertEquals(405, post("/api/v1/queues", "admin:admin-password").statusCode());
        assertEquals(404, get("/api/v1/queues/" + ORDERS + "/nonsense",
                "admin:admin-password").statusCode());
    }

    @Test
    @DisplayName("HEAD answers like GET, with headers and no body")
    void headIsARead() throws Exception {
        startBroker();

        HttpResponse<String> response = send("HEAD", "/api/v1/queues", "admin:admin-password",
                HttpClient.newHttpClient(), url("/api/v1/queues"));

        assertEquals(200, response.statusCode());
        assertEquals("", response.body());
        // A read, so a read-only endpoint must serve it. Dropping HEAD from the set of read methods
        // would turn a harmless request into one a read-only deployment refuses.
        assertEquals("application/json; charset=utf-8",
                response.headers().firstValue("Content-Type").orElseThrow());
    }

    @Test
    @DisplayName("a request body is ignored rather than left unread")
    void aRequestBodyIsIgnored() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        // No route reads a body, but clients send them anyway -- curl -d '' being the common one.
        // What this pins is that sending one is harmless: the route runs and the answer is the
        // normal answer. It does not pin the drain itself, which is unobservable from a single
        // request; see the note on AdminEndpoint.MAX_IGNORED_BODY.
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(url("/api/v1/queues/" + ORDERS + "/purge")))
                        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                                "admin:admin-password".getBytes(StandardCharsets.UTF_8)))
                        .POST(HttpRequest.BodyPublishers.ofString("{\"ignored\":true}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode(), response.body());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    // ---------------------------------------------------------------- callers that never finish

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private int statusOf(HttpClient client, String target, String credentials) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(target)).timeout(PATIENCE);
        if (credentials != null) {
            request.header("Authorization", "Basic " + Base64.getEncoder()
                    .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    @Test
    @DisplayName("callers that never finish their headers keep nobody else out")
    void unfinishedHeadersHoldNothingUp() throws Exception {
        startBroker();
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            callers.open(server.adminPort(), 80, "GET / HTTP/1.1\r\nHost: a");

            assertEquals(200, statusOf(HttpClient.newHttpClient(), url("/"), null));
            assertEquals(200, statusOf(HttpClient.newHttpClient(), url("/api/v1/queues"),
                    "admin:admin-password"));
        }
    }

    @Test
    @DisplayName("nor do callers that promise a body and never send it")
    void unfinishedBodiesHoldNothingUp() throws Exception {
        startBroker();
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            callers.open(server.adminPort(), 80,
                    "POST /api/v1/log/prune HTTP/1.1\r\nHost: a\r\nContent-Length: 10\r\n\r\n");

            assertEquals(200, statusOf(HttpClient.newHttpClient(), url("/"), null));
            assertEquals(200, statusOf(HttpClient.newHttpClient(), url("/api/v1/queues"),
                    "admin:admin-password"));
        }
    }

    @Test
    @DisplayName("nor do callers that never finish starting TLS")
    void unfinishedHandshakesHoldNothingUp() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        startBroker(AdminConfig.on(0),
                TlsConfig.of(issued.serverCertificate(), issued.serverKey()));
        HttpClient client = HttpClient.newBuilder().sslContext(trusting(issued.caCertificate())).build();
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            callers.open(server.adminPort(), 80, "\u0016\u0003\u0001");

            assertEquals(200, statusOf(client,
                    "https://localhost:" + server.adminPort() + "/api/v1/queues",
                    "admin:admin-password"));
        }
    }

    @Test
    @DisplayName("an answer that takes its time is not what makes way for them")
    void aSlowAnswerIsLeftAlone() throws Exception {
        CountDownLatch asked = new CountDownLatch(1);
        CountDownLatch letGo = new CountDownLatch(1);
        Authenticator slow = credentials -> {
            asked.countDown();
            try {
                letGo.await();
            } catch (InterruptedException e) {
                throw new AuthenticationException("interrupted, with a file perhaps under it");
            }
            return new Principal("admin", Set.of("admin"));
        };
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(new SecurityConfig(slow, security(null).policy(), null, true))
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));
        CompletableFuture<HttpResponse<String>> answer = HttpClient.newHttpClient().sendAsync(
                HttpRequest.newBuilder(URI.create(url("/api/v1/queues")))
                        .header("Authorization", "Basic YTpi").build(),
                HttpResponse.BodyHandlers.ofString());
        asked.await();
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            callers.open(server.adminPort(), 80, "GET / HTTP/1.1\r\nHost: a");
            // Which takes making room, and nobody has been here longer than the one being answered.
            assertEquals(200, statusOf(HttpClient.newHttpClient(), url("/"), null));
            assertFalse(answer.isDone());
            letGo.countDown();

            assertEquals(200, answer.get(20, TimeUnit.SECONDS).statusCode());
        }
    }

    // ---------------------------------------------------------------- names in a path

    /** A request as its bytes, for what a client library would put right or refuse to send. */
    private String raw(String method, String target) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", server.adminPort())) {
            socket.getOutputStream().write((method + " " + target + " HTTP/1.1\r\nHost: a\r\n"
                    + "Connection: close\r\nAuthorization: Basic " + Base64.getEncoder().encodeToString(
                            "admin:admin-password".getBytes(StandardCharsets.UTF_8))
                    + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
            return new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    @DisplayName("a purge empties the queue it names and not one with a name like it")
    void aNameIsDecodedOnce() throws Exception {
        startBroker();
        // What the page sends for each name, and the name that used to be read out of it.
        Map<String, String> misread = Map.of("A+B", "A B", "50%25", "50%", "C%2BD", "C+D");
        for (Map.Entry<String, String> name : misread.entrySet()) {
            for (String queue : List.of(name.getKey(), name.getValue())) {
                if (manager.queueStats(queue).isEmpty()) {
                    manager.defineQueue(new QueueConfig(queue, true, 5, null, Duration.ofSeconds(30)));
                }
                manager.put(queue, "a message".getBytes(StandardCharsets.UTF_8));
            }
        }

        for (Map.Entry<String, String> name : misread.entrySet()) {
            String asThePageWritesIt = name.getKey().replace("%", "%25").replace("+", "%2B");
            assertEquals(200, post("/api/v1/queues/" + asThePageWritesIt + "/purge",
                    "admin:admin-password").statusCode(), name.getKey());
            assertEquals(0, manager.queueStats(name.getKey()).orElseThrow().depth(), name.getKey());
            assertEquals(1, manager.queueStats(name.getValue()).orElseThrow().depth(), name.getValue());
        }
    }

    @Test
    @DisplayName("a plus sign in a path is a plus sign, whether or not it was encoded")
    void aPlusIsNotASpace() throws Exception {
        startBroker();
        manager.defineQueue(QueueConfig.persistent("A B"));
        manager.defineQueue(QueueConfig.persistent("A+B"));

        assertEquals(200, send("DELETE", "", "admin:admin-password", HttpClient.newHttpClient(),
                url("/api/v1/queues/A+B")).statusCode());

        assertTrue(manager.queueStats("A+B").isEmpty());
        assertTrue(manager.queueStats("A B").isPresent());
    }

    @Test
    @DisplayName("a slash in a name does not make another segment of the path")
    void aSlashStaysInItsName() throws Exception {
        startBroker();
        manager.defineQueue(QueueConfig.persistent("orders/purge"));

        assertEquals(200, get("/api/v1/queues/orders%2Fpurge", "admin:admin-password").statusCode());
        assertEquals(405, get("/api/v1/queues/orders/purge", "admin:admin-password").statusCode());
    }

    @Test
    @DisplayName("a path that is not percent-encoded UTF-8 is refused rather than guessed at")
    void aMalformedPathIsRefused() throws Exception {
        startBroker();
        // What a lenient decoder makes of a byte that is not UTF-8.
        manager.defineQueue(QueueConfig.persistent("A\uFFFD"));

        for (String name : List.of("A%FF", "A%zz", "A%2", "A\u00e9")) {
            String answer = raw("DELETE", "/api/v1/queues/" + name);
            assertTrue(answer.startsWith("HTTP/1.1 400 "), name + ": " + answer);
        }
        assertTrue(manager.queueStats("A\uFFFD").isPresent());
    }

    // ---------------------------------------------------------------- creating a queue

    private HttpResponse<String> put(String path) throws Exception {
        return send("PUT", path, "admin:admin-password", HttpClient.newHttpClient(), url(path));
    }

    @Test
    @DisplayName("a queue is created with the settings the CLI would give it, and the log says so")
    void createsAQueue() throws Exception {
        startBroker();
        List<String> audited = captureAudit();

        HttpResponse<String> response = put("/api/v1/queues/BILLS");

        assertEquals(201, response.statusCode(), response.body());
        assertTrue(manager.queueStats("BILLS").orElseThrow().persistent());
        assertTrue(audited.stream().anyMatch(line -> line.endsWith("principal=admin operation=define "
                + "target=BILLS outcome=created, persistent, maxRedelivery 5, maxAbandoned 100, "
                + "lease 30000 ms, dead letters to BILLS.DLQ")), audited.toString());
    }

    @Test
    @DisplayName("every setting can be given, and one held in memory has no dead letter queue unasked")
    void createsAQueueAsAsked() throws Exception {
        startBroker();
        List<String> audited = captureAudit();

        assertEquals(201, put("/api/v1/queues/A%2BB%20C?persistent=false").statusCode());
        assertEquals(201, put("/api/v1/queues/BILLS?maxRedelivery=0&maxAbandoned=7&"
                + "deadLetterQueue=LOST%2BFOUND%20X&visibilityTimeoutSeconds=90").statusCode());
        assertEquals(201, put("/api/v1/queues/THROWAWAY?noDeadLetterQueue=true").statusCode());

        assertFalse(manager.queueStats("A+B C").orElseThrow().persistent());
        assertTrue(audited.stream().anyMatch(line -> line.endsWith("target=\"A+B C\" outcome=created, "
                + "in memory, maxRedelivery 5, maxAbandoned 100, lease 30000 ms, no dead letter queue")),
                audited.toString());
        assertTrue(audited.stream().anyMatch(line -> line.endsWith("target=BILLS outcome=created, "
                + "persistent, maxRedelivery 0, maxAbandoned 7, lease 90000 ms, "
                + "dead letters to \"LOST+FOUND X\"")), audited.toString());
        assertTrue(audited.stream().anyMatch(line -> line.contains("target=THROWAWAY ")
                && line.endsWith("no dead letter queue")), audited.toString());
    }

    @Test
    @DisplayName("a setting that is unknown, repeated or not understood is refused by name")
    void refusesASettingItCannotRead() throws Exception {
        startBroker();
        Map<String, String> wrong = new java.util.LinkedHashMap<>();
        wrong.put("maxDepth=5", "maxDepth");
        wrong.put("maxredelivery=5", "maxredelivery");
        wrong.put("persistent=true&persistent=false", "persistent");
        wrong.put("persistent=yes", "persistent");
        wrong.put("persistent", "persistent");
        wrong.put("maxRedelivery=five", "maxRedelivery");
        wrong.put("maxRedelivery=-1", "maxRedelivery");
        wrong.put("maxAbandoned=2147483648", "maxAbandoned");
        wrong.put("maxAbandoned=", "maxAbandoned");
        wrong.put("visibilityTimeoutSeconds=0", "visibilityTimeoutSeconds");
        wrong.put("visibilityTimeoutSeconds=1.5", "visibilityTimeoutSeconds");
        // A plus sign in a query is a space to half of what writes one and itself to the rest.
        wrong.put("deadLetterQueue=A+B", "deadLetterQueue");
        wrong.put("deadLetterQueue=%FF", "deadLetterQueue");
        // What a script sends whose variable is not set.
        wrong.put("deadLetterQueue=", "noDeadLetterQueue=true");
        wrong.put("deadLetterQueue=%20", "noDeadLetterQueue=true");
        wrong.put("deadLetterQueue=X&noDeadLetterQueue=true", "contradict");

        for (Map.Entry<String, String> one : wrong.entrySet()) {
            HttpResponse<String> response = put("/api/v1/queues/BILLS?" + one.getKey());
            assertEquals(400, response.statusCode(), one.getKey());
            assertTrue(response.body().contains(one.getValue()), one.getKey() + ": " + response.body());
        }
        assertEquals(400, put("/api/v1/queues/BILLS?deadLetterQueue=BILLS").statusCode());
        assertEquals(400, put("/api/v1/queues/%20").statusCode());
        assertTrue(manager.queueStats("BILLS").isEmpty());
    }

    @Test
    @DisplayName("a queue that is already there is a conflict, is left as it was, and is not logged")
    void refusesASecondQueueOfTheName() throws Exception {
        startBroker();
        List<String> audited = captureAudit();

        HttpResponse<String> response = put("/api/v1/queues/" + ORDERS + "?persistent=false");

        assertEquals(409, response.statusCode());
        assertTrue(response.body().contains("QUEUE_EXISTS"), response.body());
        assertTrue(manager.queueStats(ORDERS).orElseThrow().persistent());
        assertTrue(audited.stream().noneMatch(line -> line.contains("operation=define")),
                audited.toString());
    }

    @Test
    @DisplayName("creating a queue takes the permission it takes on the wire, and a writable endpoint")
    void creatingAQueueIsAnAdministratorsAct() throws Exception {
        startBroker(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT), null);
        String path = "/api/v1/queues/BILLS";
        assertEquals(403, send("PUT", path, "watcher:watcher-password", HttpClient.newHttpClient(),
                url(path)).statusCode());
        server.close();
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(security(null))
                .withAdmin(AdminConfig.on(0)
                        .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly()));
        HttpResponse<String> readOnly = put(path);

        assertEquals(403, readOnly.statusCode());
        assertTrue(readOnly.body().contains("read-only"), readOnly.body());
        assertTrue(manager.queueStats("BILLS").isEmpty());
    }

    @Test
    @DisplayName("a broker that is not leading does not create one, and says why")
    void aFollowerCreatesNothing() throws Exception {
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(security(null))
                .withReplication(ReplicationConfig.follower("replica", "127.0.0.1", TestPorts.next()))
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));

        HttpResponse<String> response = put("/api/v1/queues/BILLS");

        // The status a name that is taken has as well, so the page goes by the code beside it.
        assertEquals(409, response.statusCode());
        assertTrue(response.body().contains("\"error\":\"NOT_LEADER\""), response.body());
        assertTrue(manager.queueStats("BILLS").isEmpty());
    }

    @Test
    @DisplayName("the form in the console starts from the settings the API would use")
    void theFormHasTheSameDefaults() throws Exception {
        startBroker();

        String page = get("/", null).body().replaceAll("\\s+", " ");

        assertTrue(page.contains("<input id=\"definePersistent\" type=\"checkbox\" checked"), page);
        assertTrue(page.matches(".*<input id=\"defineRedelivery\"[^>]* value=\""
                + QueueConfig.DEFAULT_MAX_REDELIVERY + "\".*"), page);
        assertTrue(page.matches(".*<input id=\"defineAbandoned\"[^>]* value=\""
                + Protocol.DEFAULT_MAX_ABANDONED + "\".*"), page);
        assertTrue(page.matches(".*<input id=\"defineLease\"[^>]* value=\""
                + QueueConfig.DEFAULT_VISIBILITY_TIMEOUT.toSeconds() + "\".*"), page);
    }

    @Test
    @DisplayName("the form does not send a name that would be the address of something else")
    void theFormKeepsNamesThatAreNotAddresses() throws Exception {
        startBroker();
        String page = get("/", null).body().replaceAll("\\s+", " ");
        Matcher field = Pattern.compile("<input id=\"defineName\"[^>]* required pattern=\"([^\"]*)\"")
                .matcher(page);
        assertTrue(field.find(), page);
        // Matched against the whole of the field, as the browser does. An empty one is for `required`.
        Pattern allowed = Pattern.compile(field.group(1));

        for (String name : List.of(" ", "   ", ".", "..", " . ", " ..")) {
            assertFalse(allowed.matcher(name).matches(), "'" + name + "'");
        }
        for (String name : List.of("BILLS", " BILLS ", "A B", "...", ".A", "..A", "A.", "A..", ". .",
                "ORDERS.NEW", "../A", "A+B", "50%")) {
            assertTrue(allowed.matcher(name).matches(), "'" + name + "'");
        }
    }

    // ----------------------------------------------------------------

    @Test
    @DisplayName("a disk that does not take a change is the broker's fault and not the caller's")
    void aStorageFailureIsAServerError() throws Exception {
        // A segment is full with one record in it, so the next record starts another, and there is a
        // directory where the file for that one has to be made.
        manager = QueueManager.open(tempDir.resolve("data"), new WriteAheadLog.Config(
                SyncPolicy.ALWAYS, 21, 1_000), Clock.systemUTC());
        manager.defineQueue(new QueueConfig(ORDERS, true, 5, null, Duration.ofSeconds(30)));
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(security(null))
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));
        Files.createDirectory(tempDir.resolve("data").resolve("wal").resolve(
                String.format("log-%020d.seg", manager.nextSequence())));

        List<HttpResponse<String>> refused = List.of(
                put("/api/v1/queues/BILLS"),
                // And from then on, since the first write that fails is the log's last.
                post("/api/v1/queues/" + ORDERS + "/purge", "admin:admin-password"));

        for (HttpResponse<String> response : refused) {
            assertEquals(500, response.statusCode(), response.body());
            assertTrue(response.body().contains("\"error\":\"STORAGE_FAILURE\""), response.body());
        }
        assertTrue(manager.queueStats("BILLS").isEmpty());
    }

    @Test
    @DisplayName("the prefix itself lists what is on offer")
    void theIndexIsNotADeadEnd() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/api/v1/", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("queues"), response.body());
        assertTrue(response.body().contains("subscriptions"), response.body());
    }

    @Test
    @DisplayName("an admin port is not opened unless one was asked for")
    void theEndpointIsOffByDefault() throws Exception {
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral());

        assertEquals(AdminConfig.DISABLED, server.adminPort());
    }

    @Test
    @DisplayName("the admin port and the metrics port may not be the same port")
    void twoEndpointsMayNotShareAPort() {
        IllegalArgumentException refused = org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> ServerConfig.ephemeral()
                        .withMetricsPort(9099)
                        .withAdmin(AdminConfig.on(9099)
                                .withTransport(AdminConfig.Transport.PLAINTEXT)));

        // Caught here rather than surfacing as "address already in use" from whichever of the two
        // happened to bind second.
        assertTrue(refused.getMessage().contains("cannot share"), refused.getMessage());
    }

    // ---------------------------------------------------------------- another site's doing

    @Test
    @DisplayName("a write a browser says came from another site is refused")
    void aCrossSiteWriteIsRefused() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = send("POST", "/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password", HttpClient.newHttpClient(),
                url("/api/v1/queues/" + ORDERS + "/purge"), "Sec-Fetch-Site", "cross-site");

        // Genuine credentials, every permission there is, and still refused. Basic is cached by the
        // browser and attached to whatever later asks for this origin, so an operator who has signed
        // into the console today can otherwise be made to purge a queue by visiting a page that
        // holds nothing but a form. Nothing in the authentication can tell that apart -- the
        // credential is real and the permission is held -- which is why this is decided from the one
        // header the page making the request cannot set.
        assertEquals(403, response.statusCode());
        assertTrue(response.body().contains("another site"), response.body());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("the console's own writes are not")
    void aSameOriginWriteIsAllowed() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = send("POST", "/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password", HttpClient.newHttpClient(),
                url("/api/v1/queues/" + ORDERS + "/purge"), "Sec-Fetch-Site", "same-origin");

        assertEquals(200, response.statusCode(), response.body());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a client that sends no such header is not treated as suspicious")
    void aClientWithoutTheHeaderIsAllowed() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = post("/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password");

        // Every non-browser client is absent here: curl, a script, the CLI, a monitoring job.
        // Refusing those would make the API usable only from a browser, which is the opposite of
        // what it is for.
        assertEquals(200, response.statusCode(), response.body());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a cross-site write is refused before any password is checked")
    void aCrossSiteWriteIsRefusedBeforeAuthenticating() throws Exception {
        startBroker();

        HttpResponse<String> response = send("POST", "/api/v1/queues/" + ORDERS + "/purge",
                null, HttpClient.newHttpClient(),
                url("/api/v1/queues/" + ORDERS + "/purge"), "Sec-Fetch-Site", "cross-site");

        // No credentials at all and still 403 rather than 401: the answer does not depend on who is
        // asking, so finding it out should not cost a key derivation.
        assertEquals(403, response.statusCode());
        assertTrue(response.headers().firstValue("WWW-Authenticate").isEmpty());
    }

    @Test
    @DisplayName("a sibling site is another site")
    void aSameSiteWriteIsRefused() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = send("POST", "/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password", HttpClient.newHttpClient(),
                url("/api/v1/queues/" + ORDERS + "/purge"), "Sec-Fetch-Site", "same-site");

        // same-site means a different origin under the same registrable domain -- a sibling
        // subdomain. A broker on an internal network shares its domain with everything else on that
        // network, so "somewhere else in the company" is not a weaker attacker position than
        // "somewhere else entirely"; it is often a stronger one.
        assertEquals(403, response.statusCode(), response.body());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("the header's value is read without caring about its case")
    void theHeaderIsReadLeniently() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = send("POST", "/api/v1/queues/" + ORDERS + "/purge",
                "admin:admin-password", HttpClient.newHttpClient(),
                url("/api/v1/queues/" + ORDERS + "/purge"), "Sec-Fetch-Site", "Same-Origin");

        // Browsers send these lower case, and a value spelled otherwise is the only way to tell
        // whether the comparison folds case. It is tested on a value that should be *allowed*:
        // matching case-sensitively refuses everything it does not recognise, so a capitalised
        // refusal is refused either way and pins nothing. What this pins is that a path which
        // normalised the value differently does not lock an operator out of their own console.
        assertEquals(200, response.statusCode(), response.body());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a read from another site is not refused, because reading changes nothing")
    void aCrossSiteReadIsAllowed() throws Exception {
        startBroker();

        HttpResponse<String> response = send("GET", "/api/v1/queues", "admin:admin-password",
                HttpClient.newHttpClient(), url("/api/v1/queues"), "Sec-Fetch-Site", "cross-site");

        // A browser will not hand the answer to the page that asked for it without this broker
        // sending the CORS headers it does not send, so nothing is leaked by answering. Refusing
        // would only break a reader that puts the header on everything.
        assertEquals(200, response.statusCode(), response.body());
    }

    // ---------------------------------------------------------------- the console

    @Test
    @DisplayName("the port's root is the console")
    void theConsoleIsServedAtTheRoot() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/", "admin:admin-password");

        assertEquals(200, response.statusCode());
        assertEquals("text/html; charset=utf-8",
                response.headers().firstValue("Content-Type").orElseThrow());
        assertTrue(response.body().contains("<title>RelayMQ</title>"), response.body());
        // The console was written to need nothing from anywhere else, so it is served under a policy
        // that forbids everything it does not ask for.
        assertTrue(response.headers().firstValue("Content-Security-Policy").orElse("")
                .contains("default-src 'none'"), response.headers().map().toString());
    }

    @Test
    @DisplayName("the console's stylesheet and script are served as what they are")
    void theConsoleCarriesItsOwnFiles() throws Exception {
        startBroker();

        assertEquals("text/css; charset=utf-8", get("/console.css", "admin:admin-password")
                .headers().firstValue("Content-Type").orElseThrow());
        assertEquals("text/javascript; charset=utf-8", get("/console.js", "admin:admin-password")
                .headers().firstValue("Content-Type").orElseThrow());
    }

    @Test
    @DisplayName("the console is given to anybody, since it is what they sign in with")
    void theConsoleNeedsNoPassword() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/", null);

        // The same three files are in every copy of this release, and none of them says anything
        // about this broker. What does is one request further on, and behind the password.
        assertEquals(200, response.statusCode());
        assertFalse(response.body().contains(ORDERS), response.body());
        assertEquals(401, get("/api/v1/broker", null).statusCode());
    }

    // ---------------------------------------------------------------- signing in to it

    private static final String SESSION = "/api/v1/session";

    /** What the page asks, as the page asks it. */
    private HttpResponse<String> fromTheConsole(String method, String path, String credentials,
                                                SignedIn who) throws Exception {
        return who == null
                ? send(method, path, credentials, HttpClient.newHttpClient(), url(path),
                        "X-RelayMQ-Console", "")
                : send(method, path, credentials, HttpClient.newHttpClient(), url(path),
                        "X-RelayMQ-Console", who.id(), "Cookie", who.cookie());
    }

    /** What the browser holds, and what the page was told to call it. */
    private record SignedIn(String cookie, String id) {
    }

    private SignedIn signIn(String credentials) throws Exception {
        HttpResponse<String> response = fromTheConsole("POST", SESSION, credentials, null);
        assertEquals(200, response.statusCode(), response.body());
        String body = response.body();
        return new SignedIn(response.headers().firstValue("Set-Cookie").orElseThrow().split(";")[0],
                body.substring(body.indexOf("\"session\":\"") + 11, body.length() - 2));
    }

    @Test
    @DisplayName("a page opened as one person does not go on as another who signed in beside it")
    void aPageIsOnePersons() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));
        SignedIn watcher = signIn("watcher:watcher-password");
        SignedIn admin = signIn("admin:admin-password");
        String purge = "/api/v1/queues/" + ORDERS + "/purge";

        // Two tabs, one browser. The cookie is the one signed in with last, whichever tab asks.
        SignedIn stale = new SignedIn(admin.cookie(), watcher.id());

        assertEquals(401, fromTheConsole("GET", "/api/v1/queues", null, stale).statusCode());
        assertEquals(401, fromTheConsole("POST", purge, null, stale).statusCode());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
        assertEquals(200, fromTheConsole("POST", purge, null, admin).statusCode());
    }

    @Test
    @DisplayName("a reload that lands while a password is being checked ends the session it opens")
    void aReloadDuringSigningInIsNotMissed() throws Exception {
        AtomicLong generation = new AtomicLong();
        Authenticator slow = new Authenticator() {
            @Override
            public Principal authenticate(Credentials credentials) {
                generation.incrementAndGet();
                return new Principal("leaver", Set.of("admin"));
            }

            @Override
            public long generation() {
                return generation.get();
            }
        };
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(new SecurityConfig(slow, security(null).policy(), null, true))
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));

        SignedIn leaver = signIn("leaver:accepted a moment before the account went");

        assertEquals(401, fromTheConsole("GET", "/api/v1/queues", null, leaver).statusCode());
    }

    @Test
    @DisplayName("two brokers behind one name do not take each other's cookies for their own")
    void eachBrokerNamesItsOwnCookie() throws Exception {
        startBroker();
        String first = signIn("admin:admin-password").cookie();
        server.close();
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withSecurity(security(null))
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));
        String second = signIn("admin:admin-password").cookie();

        assertFalse(first.split("=")[0].equals(second.split("=")[0]), first + " " + second);
    }

    @Test
    @DisplayName("signing in once is enough for everything the page then asks")
    void aSessionStandsForThePassword() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));

        SignedIn me = signIn("admin:admin-password");

        assertEquals(200, fromTheConsole("GET", "/api/v1/queues", null, me).statusCode());
        assertEquals(200, fromTheConsole("POST", "/api/v1/queues/" + ORDERS + "/purge", null, me)
                .statusCode());
        assertEquals(0, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("somebody signed in may do what their roles allow and no more")
    void aSessionIsStillHeldToThePolicy() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));
        SignedIn me = signIn("watcher:watcher-password");

        assertEquals(200, fromTheConsole("GET", "/api/v1/queues", null, me).statusCode());
        assertEquals(403, fromTheConsole("POST", "/api/v1/queues/" + ORDERS + "/purge", null, me)
                .statusCode());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("the page is told whether to ask for a password, and who has given one")
    void thePageIsToldWhoIsSignedIn() throws Exception {
        startBroker();

        HttpResponse<String> before = fromTheConsole("GET", SESSION, null, null);
        SignedIn me = signIn("admin:admin-password");
        // A page just loaded has the cookie and has yet to be told what its session is called.
        HttpResponse<String> after = fromTheConsole("GET", SESSION, null,
                new SignedIn(me.cookie(), ""));

        assertEquals("{\"signInRequired\":true,\"passwordsAccepted\":true,\"user\":null,"
                + "\"session\":null}", before.body());
        assertEquals("{\"signInRequired\":true,\"passwordsAccepted\":true,\"user\":\"admin\","
                + "\"session\":\"" + me.id() + "\"}", after.body());
    }

    @Test
    @DisplayName("a wrong password signs nobody in, and the browser is not asked to try")
    void aWrongPasswordOpensNothing() throws Exception {
        startBroker();

        HttpResponse<String> response =
                fromTheConsole("POST", SESSION, "admin:not-the-password", null);

        assertEquals(401, response.statusCode());
        assertTrue(response.headers().firstValue("Set-Cookie").isEmpty());
        // A browser answers a challenge with its own dialog, over the page's form.
        assertTrue(response.headers().firstValue("WWW-Authenticate").isEmpty());
        assertEquals(response.body(),
                fromTheConsole("POST", SESSION, "nobody:not-the-password", null).body());
        assertEquals(401, fromTheConsole("POST", SESSION, null, null).statusCode());
    }

    @Test
    @DisplayName("no script can read the cookie, and no other site can have it sent")
    void theCookieIsKeptFromEverybodyElse() throws Exception {
        startBroker();

        String plain = fromTheConsole("POST", SESSION, "admin:admin-password", null)
                .headers().firstValue("Set-Cookie").orElseThrow();

        assertTrue(plain.startsWith("relaymq-"), plain);
        assertTrue(plain.endsWith("; Path=/; HttpOnly; SameSite=Strict"), plain);
    }

    @Test
    @DisplayName("behind TLS the cookie never travels without it")
    void theCookieIsSecureOverTls() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        TlsConfig tls = TlsConfig.of(issued.serverCertificate(), issued.serverKey());
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY), tls);

        String cookie = fromTheConsole("POST", SESSION, "admin:admin-password", null)
                .headers().firstValue("Set-Cookie").orElseThrow();

        assertTrue(cookie.startsWith("__Host-relaymq-"), cookie);
        assertTrue(cookie.endsWith("; Secure"), cookie);
    }

    @Test
    @DisplayName("a cookie is worth nothing on a request the page did not make")
    void aCookieAloneIsNobody() throws Exception {
        startBroker();
        manager.put(ORDERS, "a message".getBytes(StandardCharsets.UTF_8));
        SignedIn me = signIn("admin:admin-password");
        String purge = "/api/v1/queues/" + ORDERS + "/purge";

        HttpResponse<String> response = send("POST", purge, null, HttpClient.newHttpClient(),
                url(purge), "Cookie", me.cookie());

        // What a form on another site can bring about, in a browser that sends no Sec-Fetch-Site
        // because the console is plain HTTP: the cookie, and never a header of the site's choosing.
        assertEquals(401, response.statusCode());
        assertEquals(1, manager.queueStats(ORDERS).orElseThrow().depth());
    }

    @Test
    @DisplayName("a password the browser remembered from its own dialog signs nobody in to the page")
    void aRememberedPasswordIsNotASession() throws Exception {
        startBroker();

        HttpResponse<String> response =
                fromTheConsole("GET", "/api/v1/queues", "admin:admin-password", null);

        // Otherwise signing out would do nothing in a browser that had ever been asked by the API
        // itself, since it goes on attaching what it was told until it is closed.
        assertEquals(401, response.statusCode());
        assertTrue(response.headers().firstValue("WWW-Authenticate").isEmpty());
    }

    @Test
    @DisplayName("signing out ends the session, at the broker and not only in the browser")
    void signingOutIsFinal() throws Exception {
        startBroker();
        SignedIn me = signIn("admin:admin-password");

        HttpResponse<String> response = fromTheConsole("DELETE", SESSION, null, me);

        assertEquals(200, response.statusCode());
        assertTrue(response.headers().firstValue("Set-Cookie").orElseThrow()
                .endsWith("; Max-Age=0"), response.headers().map().toString());
        assertEquals(401, fromTheConsole("GET", "/api/v1/queues", null, me).statusCode());
        assertEquals(200, fromTheConsole("DELETE", SESSION, null, me).statusCode());
    }

    @Test
    @DisplayName("signing in again ends the session that was there")
    void signingInReplaces() throws Exception {
        List<String> audit = captureAudit();
        startBroker();
        SignedIn first = signIn("admin:admin-password");

        fromTheConsole("POST", SESSION, "watcher:watcher-password", first);

        assertEquals(401, fromTheConsole("GET", "/api/v1/queues", null, first).statusCode());
        assertTrue(audit.stream().anyMatch(line -> line.startsWith("console signed out session="
                + first.id())), audit.toString());
    }

    @Test
    @DisplayName("re-reading the user file signs everybody out")
    void aReloadSignsEverybodyOut() throws Exception {
        startBroker();
        SignedIn me = signIn("admin:admin-password");

        assertEquals(200, fromTheConsole("POST", "/api/v1/security/reload", null, me)
                .statusCode());

        // Even the one who asked for it. The file does not say what changed, and an account that
        // was taken away has to stop working now and not when its owner closes a browser.
        assertEquals(401, fromTheConsole("GET", "/api/v1/queues", null, me).statusCode());
    }

    @Test
    @DisplayName("a read-only console can be signed in to, and is still read-only")
    void aReadOnlyConsoleCanBeSignedInTo() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);

        SignedIn me = signIn("admin:admin-password");

        assertEquals(200, fromTheConsole("GET", "/api/v1/queues", null, me).statusCode());
        assertEquals(403, fromTheConsole("POST", "/api/v1/queues/" + ORDERS + "/purge", null, me)
                .statusCode());
        assertEquals(200, fromTheConsole("DELETE", SESSION, null, me).statusCode());
    }

    @Test
    @DisplayName("another site cannot sign anybody in")
    void anotherSiteCannotSignAnybodyIn() throws Exception {
        startBroker();

        // Into an account of its own choosing, say, for the operator to go on working in.
        assertEquals(403, send("POST", SESSION, "admin:admin-password", HttpClient.newHttpClient(),
                url(SESSION), "X-RelayMQ-Console", "", "Sec-Fetch-Site", "cross-site").statusCode());
        assertEquals(400, send("POST", SESSION, "admin:admin-password", HttpClient.newHttpClient(),
                url(SESSION)).statusCode());
    }

    @Test
    @DisplayName("over an unencrypted port the page is told not to ask, and a password is refused")
    void noSigningInWithoutEncryption() throws Exception {
        TestCertificates.Issued issued = TestCertificates.issue(tempDir.resolve("pki"));
        TlsConfig tls = TlsConfig.of(issued.serverCertificate(), issued.serverKey());
        startBroker(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT), tls);

        assertTrue(fromTheConsole("GET", SESSION, null, null).body()
                .contains("\"passwordsAccepted\":false"));
        HttpResponse<String> response =
                fromTheConsole("POST", SESSION, "admin:admin-password", null);
        assertEquals(403, response.statusCode());
        assertTrue(response.headers().firstValue("Set-Cookie").isEmpty());
    }

    @Test
    @DisplayName("a broker with no user file has nobody sign in")
    void anOpenBrokerAsksNobody() throws Exception {
        manager = QueueManager.open(tempDir.resolve("data"), WriteAheadLog.Config.durable(),
                Clock.systemUTC());
        server = RelayMqServer.start(manager, ServerConfig.ephemeral()
                .withAdmin(AdminConfig.on(0).withTransport(AdminConfig.Transport.PLAINTEXT)));

        assertTrue(fromTheConsole("GET", SESSION, null, null).body()
                .contains("\"signInRequired\":false"));
        assertEquals(200, fromTheConsole("GET", "/api/v1/queues", null, null).statusCode());
    }

    @Test
    @DisplayName("the session route answers three methods, and nothing underneath it")
    void theSessionRouteIsItself() throws Exception {
        startBroker();

        assertEquals(405, fromTheConsole("PUT", SESSION, null, null).statusCode());
        assertEquals(404, get(SESSION + "/admin", "admin:admin-password").statusCode());
    }

    @Test
    @DisplayName("what somebody did while signed in is one session in the audit log, without the token")
    void signingInIsAudited() throws Exception {
        List<String> audit = captureAudit();
        startBroker();

        SignedIn me = signIn("admin:admin-password");
        fromTheConsole("POST", "/api/v1/log/prune", null, me);
        fromTheConsole("DELETE", SESSION, null, me);

        for (String what : List.of("console signed in", "admin", "console signed out")) {
            assertTrue(audit.stream().anyMatch(line -> line.startsWith(what + " session=" + me.id())
                    && line.contains("principal=admin")), what + " in " + audit);
        }
        String token = me.cookie().substring(me.cookie().indexOf('=') + 1);
        assertTrue(audit.stream().noneMatch(line -> line.contains(token)), audit.toString());
    }

    @Test
    @DisplayName("a console the browser already has is not sent again")
    void theConsoleRevalidates() throws Exception {
        startBroker();
        HttpResponse<String> first = get("/", "admin:admin-password");
        String etag = first.headers().firstValue("ETag").orElseThrow();
        assertEquals("no-cache", first.headers().firstValue("Cache-Control").orElseThrow());

        HttpResponse<String> again = send("GET", "/", "admin:admin-password",
                HttpClient.newHttpClient(), url("/"), "If-None-Match", etag);

        // no-cache plus an ETag: ask every time, but keep what you have if nothing changed. The
        // alternative -- letting a browser hold the files -- means an operator who has just upgraded
        // reads last version's console against this version's API.
        assertEquals(304, again.statusCode());
        assertEquals("", again.body());
    }

    @Test
    @DisplayName("the console's two addresses are the same document")
    void theConsoleHasOneEtagForOneFile() throws Exception {
        startBroker();

        String root = get("/", "admin:admin-password").headers().firstValue("ETag").orElseThrow();
        String named = get("/index.html", "admin:admin-password")
                .headers().firstValue("ETag").orElseThrow();

        // Both serve index.html, so both must carry the same tag; a browser that moved between the
        // two and was told they differed would download the page again for nothing.
        assertEquals(root, named);
    }

    @Test
    @DisplayName("there is no path out of the console")
    void theConsoleIsAnAllowList() throws Exception {
        startBroker();

        // Nothing from the request is ever joined with a resource name: the path is looked up in a
        // table of four. So a traversal has nothing to traverse, the jar's own layout is not
        // reachable, and a file nobody listed is not served because nobody listed it.
        assertEquals(404, get("/console/index.html", "admin:admin-password").statusCode());
        assertEquals(404, get("/..%2fpom.xml", "admin:admin-password").statusCode());
        assertEquals(404, get("/console.js.map", "admin:admin-password").statusCode());
    }

    @Test
    @DisplayName("an unknown page says where the console and the API are")
    void anUnknownPageIsNotFound() throws Exception {
        startBroker();

        HttpResponse<String> response = get("/dashboard", "admin:admin-password");

        assertEquals(404, response.statusCode());
        assertTrue(response.body().contains(AdminApi.PREFIX), response.body());
    }

    @Test
    @DisplayName("the console answers HEAD and refuses a write")
    void theConsoleReadsOnly() throws Exception {
        startBroker();

        HttpResponse<String> head = send("HEAD", "/", "admin:admin-password",
                HttpClient.newHttpClient(), url("/"));
        HttpResponse<String> written = post("/", "admin:admin-password");

        assertEquals(200, head.statusCode());
        assertEquals("", head.body());
        // A writable endpoint, so the deployment's split let POST through. There is still nothing
        // here to write, and saying 405 is how a client learns that rather than guessing.
        assertEquals(405, written.statusCode());
    }

    @Test
    @DisplayName("the index says that a writable deployment is writable")
    void theIndexReportsThatWritesAreOffered() throws Exception {
        startBroker();

        String body = get(AdminApi.PREFIX, "admin:admin-password").body();

        // There is no harmless write to probe with -- finding out whether purging is permitted by
        // purging something is not a question anybody asks twice -- so the console is told.
        assertTrue(body.contains("\"writesAllowed\":true"), body);
        assertTrue(body.contains("read-write"), body);
    }

    @Test
    @DisplayName("the index says that a read-only deployment is not")
    void theIndexReportsThatWritesAreWithheld() throws Exception {
        startBroker(AdminConfig.on(0)
                .withTransport(AdminConfig.Transport.PLAINTEXT).readOnly(), null);

        String body = get(AdminApi.PREFIX, "admin:admin-password").body();

        assertTrue(body.contains("\"writesAllowed\":false"), body);
        assertTrue(body.contains("read-only"), body);
    }

    @Test
    @DisplayName("the API's index is a read, and nothing else")
    void theIndexIsARead() throws Exception {
        startBroker();

        assertEquals(405, post(AdminApi.PREFIX, "admin:admin-password").statusCode());
    }

    // ---------------------------------------------------------------- helpers

    /** Collects the audit log for the duration of a test. */
    private List<String> captureAudit() {
        List<String> lines = new ArrayList<>();
        auditHandler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                // Formatted, not concatenated. Audit messages are {0}-style templates, so a test
                // that joined the parameters on the end would be asserting against a string no
                // operator will ever read -- and would pass just as happily if the principal and
                // the operation had been logged against the wrong placeholders.
                lines.add(record.getParameters() == null
                        ? record.getMessage()
                        : MessageFormat.format(record.getMessage(), record.getParameters()));
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger.getLogger(Audit.LOGGER_NAME).addHandler(auditHandler);
        return lines;
    }

    /** An SSL context that trusts one PEM-encoded certificate authority and nothing else. */
    private static SSLContext trusting(Path caCertificate) throws Exception {
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream pem = Files.newInputStream(caCertificate)) {
            X509Certificate certificate = (X509Certificate) CertificateFactory.getInstance("X.509")
                    .generateCertificate(pem);
            trust.setCertificateEntry("relaymq-test-ca", certificate);
        }
        TrustManagerFactory trustManagers =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagers.init(trust);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, trustManagers.getTrustManagers(), null);
        return context;
    }

    @Test
    @DisplayName("dead letters are sent back over HTTP, or to a queue named in the query")
    void requeueOverHttp() throws Exception {
        startBroker();
        manager.defineQueue(new QueueConfig("LATE", true, 0, "DEAD", Duration.ofSeconds(30)));
        for (int i = 0; i < 3; i++) {
            manager.put("LATE", new byte[1]);
            manager.negativeAcknowledge("LATE", manager.get("LATE").orElseThrow().id());
        }

        HttpResponse<String> one = post("/api/v1/queues/DEAD/requeue?max=1", "admin:admin-password");
        assertEquals(200, one.statusCode(), one.body());
        Matcher answer = Pattern.compile("\\{\"moved\":1,\"waiting\":2,\"inFlight\":0,\"noSource\":0,"
                + "\"noQueue\":0,\"notAuthorized\":0,\"queueFull\":0,\"faulty\":0,\"next\":\"([^\"]+)\"}")
                .matcher(one.body());
        assertTrue(answer.matches(), one.body());
        long first = manager.get("LATE").orElseThrow().id();
        manager.negativeAcknowledge("LATE", first);

        manager.defineQueue(new QueueConfig("a+b c", true, 0, null, Duration.ofSeconds(30)));
        assertEquals(200, post("/api/v1/queues/DEAD/requeue?to=a%2Bb%20c&max=1&after="
                + answer.group(1), "admin:admin-password").statusCode());
        assertNotEquals(first, manager.get("a+b c").orElseThrow().id(), "it is behind that one");

        for (String wrong : List.of("?tp=LATE", "?max=few", "?max=0", "?LATE", "?to=",
                "?to=%20", "?after=here")) {
            assertEquals(400, post("/api/v1/queues/DEAD/requeue" + wrong, "admin:admin-password")
                    .statusCode(), wrong);
        }
        assertEquals(403, post("/api/v1/queues/DEAD/requeue", "watcher:watcher-password").statusCode());
        assertEquals(405, get("/api/v1/queues/DEAD/requeue", "admin:admin-password").statusCode());
        assertEquals(2, manager.queueStats("DEAD").orElseThrow().depth());

        assertEquals(200, post("/api/v1/queues/DEAD/requeue", "admin:admin-password").statusCode());
        assertEquals(2, manager.queueStats("LATE").orElseThrow().depth());
    }
}
