package com.relaymq.server.metrics;

import com.relaymq.core.QueueManager;
import com.relaymq.core.queue.QueueConfig;
import com.relaymq.server.RelayMqServer;
import com.relaymq.server.ServerConfig;
import com.relaymq.server.UnfinishedRequests;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The metrics endpoint on a real port, scraped with a real HTTP client.
 *
 * <p>Deliberately short, because the endpoint is deliberately short: everything worth asserting
 * about the content is in {@code PrometheusExporterTest}, which needs no socket. What is left here
 * is what only a socket can show -- that it binds where it was told, answers the path a scraper
 * actually requests, refuses everything else, and goes away when the broker does.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MetricsEndpointTest {

    private static final String ORDERS = "ORDERS";

    // Static, because a per-instance one is not injected until after @BeforeAll runs, and the
    // shared broker is opened there.
    @TempDir
    static Path directory;

    private QueueManager manager;
    private RelayMqServer server;
    private HttpClient client;

    /**
     * One broker for the whole class, not one per test.
     *
     * <p>Started per test at first, which is the habit, and it cost more than it looked. A broker is
     * four thread pools and two bound ports, and eight of them in sequence is real wall-clock time
     * added to a suite that runs in one JVM alongside the cluster tests -- and those decide elections
     * and commits against fixed timeouts. Adding this class made the full suite fail in two runs out
     * of three, in two different cluster tests, neither of them touched by this milestone: the
     * failures were timeouts, and what had changed was the load. Six of these eight tests only read,
     * so they share.
     *
     * <p>The two that do not share say so, because each is about a broker's lifecycle rather than
     * about an answer.
     */
    @BeforeAll
    void startSharedBroker() throws Exception {
        manager = QueueManager.open(directory);
        // Port zero for both: the operating system picks, so two of these can run at once.
        server = RelayMqServer.start(manager, ServerConfig.ephemeral().withMetricsPort(0));
        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @AfterAll
    void stopSharedBroker() throws IOException {
        if (server != null) {
            server.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return send("GET", path);
    }

    private HttpResponse<String> send(String method, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + server.metricsPort() + path))
                .method(method, HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(10))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("a scrape answers 200 with the exposition content type and real numbers")
    void scrapeAnswers() throws Exception {
        // Its own queue, so this cannot depend on which test ran first now that the broker is
        // shared. A test that reads a shared fixture has to assert something it put there itself.
        manager.defineQueue(QueueConfig.persistent("SCRAPED"));
        manager.put("SCRAPED", "one".getBytes(StandardCharsets.UTF_8));

        HttpResponse<String> response = get(MetricsEndpoint.METRICS_PATH);

        assertEquals(200, response.statusCode());
        assertEquals(PrometheusExporter.CONTENT_TYPE,
                response.headers().firstValue("Content-Type").orElse(""),
                "a scraper checks this before parsing");
        assertTrue(response.body().contains("relaymq_queue_depth{queue=\"SCRAPED\"} 1"),
                "the scrape should show the message that was just put: " + response.body());
    }

    @Test
    @DisplayName("the health path answers without touching the queue manager")
    void healthAnswers() throws Exception {
        HttpResponse<String> response = get(MetricsEndpoint.HEALTH_PATH);
        assertEquals(200, response.statusCode());
        assertEquals("ok\n", response.body());
    }

    @Test
    @DisplayName("the root says where to go rather than leaving somebody guessing")
    void rootIsHelpful() throws Exception {
        HttpResponse<String> response = get("/");
        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains(MetricsEndpoint.METRICS_PATH), response.body());
    }

    @Test
    @DisplayName("an unknown path is a 404, not a scrape")
    void unknownPathIsRefused() throws Exception {
        HttpResponse<String> response = get("/admin/delete-everything");
        assertEquals(404, response.statusCode());
        assertFalse(response.body().contains("relaymq_"), "and it leaks no metrics on the way");
    }

    @Test
    @DisplayName("a write method is refused; this endpoint has no route that changes anything")
    void writesAreRefused() throws Exception {
        assertEquals(405, send("POST", MetricsEndpoint.METRICS_PATH).statusCode());
        assertEquals(405, send("DELETE", MetricsEndpoint.METRICS_PATH).statusCode());
    }

    @Test
    @DisplayName("HEAD answers the headers and no body")
    void headHasNoBody() throws Exception {
        HttpResponse<String> response = send("HEAD", MetricsEndpoint.METRICS_PATH);
        assertEquals(200, response.statusCode());
        assertEquals("", response.body(), "a HEAD with a body is a protocol error");
        assertTrue(get(MetricsEndpoint.METRICS_PATH).body().startsWith("# HELP"),
                "and the GET it stands in for still answers properly afterwards");

        // No assertion on Content-Length. It is absent on HEAD, and deliberately: see the comment in
        // MetricsEndpoint.respond. Asserting its absence would be asserting a JDK behaviour rather
        // than anything this broker decides.
    }

    @Test
    @DisplayName("callers that never finish what they ask do not make the broker look dead")
    void unfinishedRequestsHoldNothingUp() throws Exception {
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            callers.open(server.metricsPort(), 40, "GET /healthz HTTP/1.1\r\nHost: a");

            assertEquals("ok\n", get(MetricsEndpoint.HEALTH_PATH).body());
            assertEquals(200, get(MetricsEndpoint.METRICS_PATH).statusCode());
        }
    }

    @Test
    @DisplayName("scrapes that are held up do not stop the broker saying that it is up")
    void heldScrapesDoNotHideTheBroker() throws Exception {
        manager.defineQueue(QueueConfig.persistent("HELD"));
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch letGo = new CountDownLatch(1);
        // Called with the queue manager's lock held, which a scrape needs.
        QueueManager.ActivityListener listener = queue -> {
            holding.countDown();
            try {
                letGo.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        manager.addActivityListener(listener);
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            CompletableFuture<Long> put = CompletableFuture.supplyAsync(() -> {
                try {
                    return manager.put("HELD", new byte[1]);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            holding.await();
            // As many as are answered at once.
            callers.open(server.metricsPort(), 2, "GET /metrics HTTP/1.1\r\nHost: a\r\n\r\n");
            HttpRequest scrape = HttpRequest.newBuilder().uri(URI.create("http://127.0.0.1:"
                    + server.metricsPort() + MetricsEndpoint.METRICS_PATH)).build();
            CompletableFuture<HttpResponse<String>> scraped =
                    client.sendAsync(scrape, HttpResponse.BodyHandlers.ofString());
            callers.open(server.metricsPort(), 40, "GET /healthz HTTP/1.1\r\nHost: a");

            assertEquals("ok\n", get(MetricsEndpoint.HEALTH_PATH).body());
            assertFalse(scraped.isDone());

            letGo.countDown();
            assertEquals(200, scraped.get(20, TimeUnit.SECONDS).statusCode(), "late, and not cut off");
            put.join();
        } finally {
            letGo.countDown();
            manager.removeActivityListener(listener);
        }
    }

    @Test
    @DisplayName("closing the broker closes the port")
    void closingTheBrokerClosesThePort() throws Exception {
        // Its own broker, because the point of it is to stop one.
        int port;
        try (QueueManager own = QueueManager.open(directory.resolve("closing"));
             RelayMqServer closing = RelayMqServer.start(own,
                     ServerConfig.ephemeral().withMetricsPort(0))) {
            port = closing.metricsPort();
            HttpRequest alive = HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + port + MetricsEndpoint.METRICS_PATH))
                    .timeout(Duration.ofSeconds(10))
                    .build();
            assertEquals(200, client.send(alive, HttpResponse.BodyHandlers.ofString()).statusCode());
        }

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + port + MetricsEndpoint.METRICS_PATH))
                .timeout(Duration.ofSeconds(5))
                .build();
        assertThrows(ConnectException.class,
                () -> client.send(request, HttpResponse.BodyHandlers.ofString()),
                "a stopped broker should not leave a port answering for it");
    }

    @Test
    @DisplayName("no metrics port means no listener at all")
    void offByDefault() throws Exception {
        try (QueueManager other = QueueManager.open(directory.resolve("other"));
             RelayMqServer plain = RelayMqServer.start(other, ServerConfig.ephemeral())) {

            assertEquals(ServerConfig.METRICS_DISABLED, plain.metricsPort(),
                    "the endpoint is unauthenticated, so a broker does not open it unasked");
        }
    }
}
