package com.relaymq.server.metrics;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Serves {@link PrometheusExporter} on a port, and nothing else.
 *
 * <p>Thin on purpose. Everything worth testing is in the exporter, which is a string; this is the
 * part that cannot be tested without a socket, so there is as little of it as possible.
 *
 * <h2>Why the JDK's HTTP server and not Netty</h2>
 *
 * <p>Netty is already a dependency and this could have been a channel on the existing acceptor
 * group. It is not, for one reason: a scrape must never be able to interfere with the broker. On
 * its own two-thread pool, a metrics endpoint that hangs -- a stuck disk inside {@code logStats},
 * say -- costs a scrape and nothing else. Sharing the broker's event loops would put a monitoring
 * request on the same threads as a producer's put, and the whole argument for exposing metrics is
 * that watching the broker should not change it.
 *
 * <h2>What it will not do</h2>
 *
 * <p>It reads no request body, parses no query string, and answers exactly two paths. Anything else
 * gets a 404. There is no route that writes, so the worst a request can achieve is to read numbers
 * -- which matters, because this endpoint has no authentication; see
 * {@link com.relaymq.server.ServerConfig#withMetricsPort(int)}.
 */
public final class MetricsEndpoint implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(MetricsEndpoint.class.getName());

    /** Where a scraper looks without being told. */
    public static final String METRICS_PATH = "/metrics";

    /** Liveness: this answers if the process is up, whatever it thinks of itself. */
    public static final String HEALTH_PATH = "/healthz";

    private final HttpServer http;
    private final ExecutorService workers;

    private MetricsEndpoint(HttpServer http, ExecutorService workers) {
        this.http = http;
        this.workers = workers;
    }

    /**
     * Binds and starts serving.
     *
     * @param bindAddress the interface to bind, the broker's own
     * @param port        the port, or 0 for any free one
     */
    public static MetricsEndpoint start(String bindAddress, int port, PrometheusExporter exporter)
            throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress(bindAddress, port), 0);
        // Two threads, named, daemon. Two because a scrape is rare and cheap and the only reason for
        // a second is so that one slow scrape does not queue the next; daemon so that a broker that
        // has otherwise finished is not held open by a port nobody is scraping.
        ExecutorService workers = Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "relaymq-metrics");
            thread.setDaemon(true);
            return thread;
        });
        http.setExecutor(workers);
        http.createContext(METRICS_PATH, exchange -> serve(exchange, exporter));
        http.createContext(HEALTH_PATH, exchange -> respond(exchange, 200, "text/plain; charset=utf-8",
                "ok\n"));
        // The root, so that somebody who opens the port in a browser is told where to go rather than
        // being left to guess.
        http.createContext("/", exchange -> {
            if ("/".equals(exchange.getRequestURI().getPath())) {
                respond(exchange, 200, "text/plain; charset=utf-8",
                        "RelayMQ metrics\n" + METRICS_PATH + "\n" + HEALTH_PATH + "\n");
            } else {
                respond(exchange, 404, "text/plain; charset=utf-8", "no such path\n");
            }
        });
        http.start();
        LOG.info(() -> "metrics listening on " + bindAddress + ":" + http.getAddress().getPort()
                + METRICS_PATH + " (unauthenticated)");
        return new MetricsEndpoint(http, workers);
    }

    private static void serve(HttpExchange exchange, PrometheusExporter exporter) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod()) && !"HEAD".equals(exchange.getRequestMethod())) {
            respond(exchange, 405, "text/plain; charset=utf-8", "only GET\n");
            return;
        }
        String body;
        try {
            body = exporter.render();
        } catch (IOException | RuntimeException e) {
            // A 500 rather than a half-written scrape. Prometheus records the scrape as failed,
            // which is the honest answer and is itself alertable; returning the metrics gathered
            // before the failure would publish a page that looks complete and is not.
            LOG.log(Level.WARNING, "could not render metrics", e);
            respond(exchange, 500, "text/plain; charset=utf-8",
                    "could not render metrics: " + e.getMessage() + "\n");
            return;
        }
        respond(exchange, 200, PrometheusExporter.CONTENT_TYPE, body);
    }

    private static void respond(HttpExchange exchange, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        boolean head = "HEAD".equals(exchange.getRequestMethod());
        // -1 for HEAD: no body, and no Content-Length either.
        //
        // A mutation that passes the real length instead survives, and chasing it down is worth
        // recording. RFC 9110 does ask a HEAD response to carry the headers the equivalent GET would
        // send, Content-Length among them, so the mutant looked like the more correct version. It is
        // not, here: the JDK's server suppresses the body for HEAD whichever length it is given, so
        // the two are indistinguishable to a client -- and passing a length logs
        // "sendResponseHeaders: being invoked with a content length for a HEAD request" on every
        // request. The header can be forced by setting it by hand first, and then the warning is the
        // library saying not to. A scraper issues GET; an endpoint that logged a warning per HEAD to
        // supply a header nothing reads would be the worse trade.
        exchange.sendResponseHeaders(status, head ? -1 : bytes.length);
        if (!head) {
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        } else {
            exchange.close();
        }
    }

    /** The port actually bound, which is what a test needs when it asked for zero. */
    public int port() {
        return http.getAddress().getPort();
    }

    @Override
    public void close() {
        // No delay: a scrape in flight is worth nothing to anybody once the broker is stopping, and
        // a shutdown that waits on one is a shutdown that waits for a scraper's read timeout.
        http.stop(0);
        workers.shutdown();
        try {
            if (!workers.awaitTermination(2, TimeUnit.SECONDS)) {
                // Not interrupted beyond this. These threads touch the log only through atomics and
                // snapshot methods, so none of them holds a FileChannel -- but the rule in this
                // broker is that nothing interrupts a thread that might, and an exception for
                // "probably safe" is how that rule stops being a rule.
                LOG.warning("metrics threads did not stop within two seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
