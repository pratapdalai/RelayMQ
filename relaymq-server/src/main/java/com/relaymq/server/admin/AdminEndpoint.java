package com.relaymq.server.admin;

import com.relaymq.api.json.Json;
import com.relaymq.server.CommandHandler;
import com.relaymq.server.Session;
import com.relaymq.server.security.SecurityConfig;
import com.relaymq.server.security.TlsConfig;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Serves {@link AdminApi} and the console over HTTP, on a port of its own.
 *
 * <p>Thin, like {@link com.relaymq.server.metrics.MetricsEndpoint} and for the same reason: routing
 * is in {@link AdminApi}, deciding who a request belongs to is in {@link AdminAuthentication}, and
 * both of those are tested without a socket. What is left here is the part that cannot be -- binding,
 * threads, headers and shutdown -- so there is as little of it as possible.
 *
 * <h2>The order a request is answered in</h2>
 *
 * <ol>
 *   <li>Is this method allowed to change anything <em>in this deployment</em>? A read-only endpoint
 *       refuses a write here, before authenticating, because the answer does not depend on who is
 *       asking: the operator withheld the write half from everybody. Refusing first also means a
 *       read-only endpoint cannot be made to derive a password at all.
 *   <li>Who is this? {@link AdminAuthentication}, against the broker's own user store.
 *   <li>What may they do? {@link AdminApi}, which dispatches through
 *       {@link CommandHandler#handle} so the policy check, the leadership check and the audit entry
 *       are the ones every other client gets.
 * </ol>
 *
 * <h2>Reads and writes are split by HTTP method, not by a list of routes</h2>
 *
 * <p>{@code GET} and {@code HEAD} read; everything else writes. That is what the methods mean, and a
 * rule of one line cannot fall out of step with the routing table -- where a hand-maintained list of
 * read-only paths would, the first time a route was added by somebody who did not know the list
 * existed. The failure mode of forgetting matters here: a route left off a deny-list is a write that
 * a read-only deployment performs.
 *
 * <h2>Two contexts, one gate</h2>
 *
 * <p>{@link AdminApi#PREFIX} is the API and {@code /} is the console, and both go through the same
 * {@link #serve} -- drained, checked against the read/write split, authenticated -- before either
 * knows what it is answering. The console gets no exemption from the password: not because its three
 * files are secret, but because the browser's sign-in dialog appears on a navigation and not on a
 * {@code fetch}, so the page being authenticated is what gets the credentials cached for the
 * requests the page then makes. A console served anonymously in front of an authenticated API would
 * load, look fine, and show nothing but refusals.
 *
 * <h2>Threads</h2>
 *
 * <p>Four, named, daemon, and not the broker's event loops. A console that hangs must cost a console
 * and nothing else. Four rather than the metrics endpoint's two because a console issues several
 * requests at once to fill a page, and because an authenticating request may spend 95&nbsp;ms in a
 * key derivation -- see {@link AdminAuthentication} -- which is long enough that a two-thread pool
 * would queue visibly.
 */
public final class AdminEndpoint implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(AdminEndpoint.class.getName());

    /** Methods that may not change anything. Everything else is a write. */
    private static final Set<String> READ_METHODS = Set.of("GET", "HEAD");

    private static final String JSON = "application/json; charset=utf-8";

    /**
     * The values of {@code Sec-Fetch-Site} that mean "not another site's doing".
     *
     * <p>{@code same-origin} is a request this page made; {@code none} is one the person typed or
     * bookmarked. Anything else -- {@code cross-site}, {@code same-site} -- was initiated by a
     * document the broker did not serve.
     */
    private static final Set<String> OWN_SITE = Set.of("same-origin", "none");

    /**
     * How much of a request body is read before being discarded.
     *
     * <p>No route reads one -- arguments arrive in the path and the query string -- but the body is
     * drained anyway so that a client which sent one is not left writing into a closed connection and
     * reporting a broken pipe instead of the answer it was given. Bounded, because an endpoint that
     * read an unbounded body it had no use for would be a way to spend a broker's memory.
     */
    private static final int MAX_IGNORED_BODY = 64 * 1024;

    private final HttpServer http;
    private final ExecutorService workers;

    private AdminEndpoint(HttpServer http, ExecutorService workers) {
        this.http = http;
        this.workers = workers;
    }

    /**
     * Binds and starts serving.
     *
     * @param bindAddress the interface to bind, the broker's own
     * @param config      the port, the read/write split and the transport
     * @param security    the broker's security configuration, used to authenticate and, for
     *                    {@link AdminConfig.Transport#TLS}, to encrypt
     * @param commands    the one dispatcher every client's commands go through
     */
    public static AdminEndpoint start(String bindAddress, AdminConfig config,
                                      SecurityConfig security, CommandHandler commands)
            throws IOException {
        AdminApi api = new AdminApi(commands, config.access());
        // Read now rather than per request, so a jar packaged without its console is a broker that
        // refuses to start rather than one with a blank page nobody finds until they need it.
        ConsoleFiles console = ConsoleFiles.load();
        // The endpoint's own encryption, not the broker's. A broker can serve TLS to its clients and
        // plain HTTP here at the same time, and that combination is exactly the one the
        // plaintext-password rule exists for.
        AdminAuthentication authentication =
                new AdminAuthentication(security, config.isEncrypted());

        InetSocketAddress address = new InetSocketAddress(bindAddress, config.port());
        HttpServer http = config.transport() == AdminConfig.Transport.TLS
                ? https(address, security.tls())
                : HttpServer.create(address, 0);

        ExecutorService workers = Executors.newFixedThreadPool(4, runnable -> {
            Thread thread = new Thread(runnable, "relaymq-admin");
            thread.setDaemon(true);
            return thread;
        });
        http.setExecutor(workers);
        http.createContext(AdminApi.PREFIX, exchange ->
                serve(exchange, authentication, config, (request, method, session) -> {
                    // HEAD is routed as the GET it is. RFC 9110 makes HEAD identical to GET but for
                    // the absent body, so a resource that answers one must answer the other -- and
                    // the difference is a transport concern, which is here. Letting it reach
                    // AdminApi would force every route to spell out two methods where it means one,
                    // and the first route that listed only GET would answer 405 to a request HTTP
                    // says it must serve.
                    String routed = "HEAD".equals(method) ? "GET" : method;
                    AdminApi.Result result = api.handle(routed, request.getRequestURI().getPath(),
                            request.getRequestURI().getRawQuery(), session);
                    respond(request, result.status(), result.json(), false);
                }));
        http.createContext("/", exchange ->
                serve(exchange, authentication, config, (request, method, session) -> {
                    if (!READ_METHODS.contains(method)) {
                        // Reached only on a read-write endpoint, where the split let the method
                        // through: there is still nothing to write here.
                        respond(request, 405, error("the console answers GET and HEAD"), false);
                    } else if (!console.serve(request, method)) {
                        respond(request, 404, error("no such page; the console is at / and the API "
                                + "is at " + AdminApi.PREFIX), false);
                    }
                }));
        http.start();

        LOG.info(() -> "admin console listening on " + scheme(config) + bindAddress + ":"
                + http.getAddress().getPort() + "/ with its API at " + AdminApi.PREFIX
                + " (" + config.access() + ", " + config.transport() + ")");
        if (!config.isEncrypted() && security.authenticator().requiresCredentials()
                && !security.allowPasswordsOverPlaintext()) {
            // Not fatal -- the endpoint still serves an anonymous read of nothing and still answers
            // a browser -- but an operator who meets a 403 on every request deserves to have been
            // told why at startup rather than reading it out of a stack of refusals.
            LOG.warning(() -> "the admin API is unencrypted and this broker requires a password, so "
                    + "every authenticated request will be refused; serve it over TLS, or say "
                    + AdminConfig.Transport.TLS_TERMINATED_BY_A_PROXY + " if something in front of "
                    + "it already encrypts the path");
        }
        return new AdminEndpoint(http, workers);
    }

    /**
     * An HTTPS server using the broker's own certificate.
     *
     * <p>The key and certificate are PEM files, which the JDK cannot load into an {@link SSLContext}
     * without being handed a {@code KeyStore} first. Rather than write a PEM parser, this goes
     * through the one already on the classpath: Netty's builder, pinned to the JDK provider so that
     * what comes back really is a {@link JdkSslContext} and its {@link SSLContext} can be taken out.
     * The alternative was a second way of reading the same two files, which is a second way for them
     * to be read differently.
     *
     * <p>Client certificates are not requested here even when the wire listener requires them. A
     * browser cannot be asked for one usefully, and an endpoint that demanded one would be an
     * endpoint no console could reach; the credential for this API is the password.
     */
    private static HttpsServer https(InetSocketAddress address, TlsConfig tls) throws IOException {
        if (tls == null) {
            // Belt and braces: ServerConfig refuses this combination at construction, so reaching
            // here means something built an AdminEndpoint directly. Still refused rather than
            // downgraded, because serving plaintext on a port whose clients believe it is encrypted
            // is the one outcome that must not be possible.
            throw new IllegalStateException(
                    "the admin API was configured for TLS but this broker has no TLS configuration");
        }
        SSLContext context;
        try {
            io.netty.handler.ssl.SslContext netty = SslContextBuilder
                    .forServer(tls.certificateChain().toFile(), tls.privateKey().toFile(),
                            tls.privateKeyPassword())
                    .sslProvider(SslProvider.JDK)
                    .protocols(TlsConfig.PROTOCOLS.toArray(String[]::new))
                    .build();
            context = ((JdkSslContext) netty).context();
        } catch (Exception e) {
            throw new IOException("could not set up TLS for the admin API from " + tls, e);
        }
        HttpsServer https = HttpsServer.create(address, 0);
        SSLContext configured = context;
        https.setHttpsConfigurator(new HttpsConfigurator(configured) {
            @Override
            public void configure(HttpsParameters parameters) {
                SSLParameters defaults = configured.getDefaultSSLParameters();
                // Set explicitly rather than inherited from the JVM, for the reason the wire
                // listener gives: a differently configured JVM must not be able to re-enable a
                // protocol version nobody chose.
                defaults.setProtocols(TlsConfig.PROTOCOLS.toArray(String[]::new));
                parameters.setSSLParameters(defaults);
            }
        });
        return https;
    }

    /** What a context does once its request has been drained, allowed and authenticated. */
    @FunctionalInterface
    private interface Route {
        void answer(HttpExchange request, String method, Session session) throws IOException;
    }

    /**
     * Whether a browser is telling us that some other site set this request going.
     *
     * <h2>What this is defending against</h2>
     *
     * <p>Basic authentication is cached by the browser and attached to every later request to the
     * same origin, including one that a page on an unrelated site caused. So an operator who has the
     * console open, or who has signed into it at all today, can be made to purge a queue by visiting
     * a page that contains nothing but a form pointed at this port -- their browser supplies the
     * credential, and the broker sees an authenticated, authorised request from an administrator,
     * because that is exactly what it is. Nothing in the authentication can tell the difference; the
     * credential is genuine and the person really does hold the permission.
     *
     * <p>{@code Sec-Fetch-Site} is set by the browser and cannot be set by the document making the
     * request, which is the whole point of it: unlike {@code Origin} or {@code Referer} it is a
     * statement by the browser about the page rather than by the page about itself. A cross-site
     * form submission arrives as {@code cross-site} and is refused here.
     *
     * <p>Absence is treated as fine rather than suspicious, because every non-browser client is
     * absent: {@code curl}, a script, the CLI, a monitoring job. Refusing those would mean the API
     * could be used only from a browser, which is the opposite of what it is for. The cost of that
     * choice is that a browser too old to send the header is not protected -- see the README.
     *
     * <p>Checked before authenticating, for the same reason the read-only split is: the answer does
     * not depend on who is asking, so it should not cost a key derivation to find out.
     */
    private static boolean initiatedElsewhere(HttpExchange exchange) {
        String site = exchange.getRequestHeaders().getFirst("Sec-Fetch-Site");
        // Not echoed back in the refusal. The value is a browser's, but a non-browser can put
        // anything in it, and a message that quotes what it was handed is a message that repeats
        // somebody else's text to whoever reads the log.
        return site != null && !OWN_SITE.contains(site.toLowerCase(java.util.Locale.ROOT));
    }

    /** How the log should spell the endpoint's address, which is the first thing an operator copies. */
    private static String scheme(AdminConfig config) {
        // TLS_TERMINATED_BY_A_PROXY is http here on purpose: this process really is serving plain
        // HTTP, and an operator connecting straight to this port rather than through the proxy needs
        // the address that works.
        return config.transport() == AdminConfig.Transport.TLS ? "https://" : "http://";
    }

    private static void serve(HttpExchange exchange, AdminAuthentication authentication,
                              AdminConfig config, Route route) {
        try {
            drain(exchange);
            String method = exchange.getRequestMethod().toUpperCase(java.util.Locale.ROOT);

            if (!READ_METHODS.contains(method) && !config.writesAllowed()) {
                respond(exchange, 403, error("this endpoint is served read-only; "
                        + method + " is not available on it"), false);
                return;
            }

            if (!READ_METHODS.contains(method) && initiatedElsewhere(exchange)) {
                respond(exchange, 403, error("a write to the admin API may not be initiated by "
                        + "another site"), false);
                return;
            }

            Session session = sessionFor(exchange, config);
            AdminAuthentication.Outcome outcome =
                    authentication.authenticate(exchange.getRequestHeaders().getFirst("Authorization"),
                            session);
            if (outcome instanceof AdminAuthentication.Outcome.Refused refused) {
                respond(exchange, refused.status(), error(refused.message()), refused.challenge());
                return;
            }

            route.answer(exchange, method, session);
        } catch (IOException | RuntimeException e) {
            // A 500 with a body that says nothing. The exception goes to the broker's log, where an
            // operator can read it; a stack trace in an HTTP response is a description of the
            // software's insides handed to whoever asked.
            LOG.log(Level.WARNING, "the admin API could not answer "
                    + exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath(), e);
            try {
                respond(exchange, 500, error("the broker could not answer this request"), false);
            } catch (IOException ignored) {
                // The client is gone, or the response was already begun. Nothing left to say.
            }
        } finally {
            exchange.close();
        }
    }

    /**
     * A session for one request, carrying where it came from and whether it was encrypted.
     *
     * <p>A fresh one each time, because HTTP has no connection to hang one on. That is sound here
     * only because no route this API exposes leaves anything in a session: none of them gets a
     * message, takes a lease or opens a transaction, so there is nothing for a disconnect to put
     * back. A route that did would need the session to outlive the request, and giving it one would
     * mean inventing exactly the second notion of a session this design is avoiding.
     */
    private static Session sessionFor(HttpExchange exchange, AdminConfig config) {
        return new Session(config.isEncrypted(), String.valueOf(exchange.getRemoteAddress()));
    }

    private static void drain(HttpExchange exchange) throws IOException {
        try (InputStream body = exchange.getRequestBody()) {
            body.readNBytes(MAX_IGNORED_BODY);
        }
    }

    private static String error(String message) {
        return Json.object("error", Json.string("REQUEST"), "message", Json.string(message));
    }

    private static void respond(HttpExchange exchange, int status, String json, boolean challenge)
            throws IOException {
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", JSON);
        // An administrative answer is a statement about one moment. A proxy or a browser that served
        // it again later would be showing a queue depth, or a leadership, that has since changed.
        headers.set("Cache-Control", "no-store");
        // The console is served from the same origin as this API; nosniff keeps a browser from
        // deciding for itself that a JSON body is something executable.
        headers.set("X-Content-Type-Options", "nosniff");
        if (challenge) {
            headers.set("WWW-Authenticate", AdminAuthentication.CHALLENGE);
        }
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        boolean head = "HEAD".equalsIgnoreCase(exchange.getRequestMethod());
        // -1 for HEAD, for the reason MetricsEndpoint records at length: the JDK's server suppresses
        // the body either way and logs a warning per request if given a length.
        exchange.sendResponseHeaders(status, head ? -1 : bytes.length);
        if (!head) {
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }

    /** The port actually bound, which is what a test needs when it asked for zero. */
    public int port() {
        return http.getAddress().getPort();
    }

    @Override
    public void close() {
        // No grace period, as with the metrics endpoint: a request in flight is worth nothing once
        // the broker is stopping, and waiting on one is waiting for somebody's read timeout.
        http.stop(0);
        workers.shutdown();
        try {
            if (!workers.awaitTermination(2, TimeUnit.SECONDS)) {
                // Never interrupted. These threads call into the command handler, which reaches the
                // queue manager and therefore a FileChannel -- and interrupting a thread inside one
                // closes it permanently. That rule has no exceptions in this broker.
                LOG.warning("admin API threads did not stop within two seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
