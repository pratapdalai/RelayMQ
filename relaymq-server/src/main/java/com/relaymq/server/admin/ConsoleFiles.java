package com.relaymq.server.admin;

import com.relaymq.server.HttpWorkers;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The console's files, read out of the jar once and served from memory.
 *
 * <h2>An allow-list, not a path</h2>
 *
 * <p>Every static file server that takes a path from the request and looks it up has the same bug
 * waiting in it, and the bug is always written the same way: somebody sanitises {@code ..}, somebody
 * else notices {@code %2e%2e}, and the third person finds that the classpath will happily hand over
 * a resource from a different jar entirely. This class never builds a resource name from a request.
 * The four paths it serves are written out below, each pointing at a file this build is known to
 * contain, and a request for anything else is not found. Adding a file to the console means adding a
 * line here, which is the cost of there being no way to ask for a file nobody meant to serve.
 *
 * <h2>Read at startup</h2>
 *
 * <p>All of it, into byte arrays, when the endpoint starts. Three small files that change only when
 * the broker is upgraded are not worth a stream per request, and reading them up front turns a
 * mis-packaged jar into a broker that will not start rather than a console that is blank in a way
 * nobody discovers until they need it.
 *
 * <h2>Why these responses carry an ETag and {@code no-cache}</h2>
 *
 * <p>The two together mean "ask every time, but you may keep what you have if nothing changed". A
 * console is reloaded constantly and almost never changes, so revalidating is nearly free -- and the
 * alternative, letting a browser hold the files for an hour, means an operator who has just upgraded
 * a broker is reading last version's console against this version's API, which is the sort of
 * problem that gets diagnosed as a broker fault.
 */
final class ConsoleFiles {

    /** Where the files live in the jar. Never joined with anything from a request. */
    private static final String ROOT = "/console/";

    /**
     * Request path to file name. The whole of what this serves.
     *
     * <p>{@code /} and {@code /index.html} are both the page, so that the port's root is the console
     * and a reload of a bookmarked URL is the same document either way.
     */
    private static final Map<String, String> SERVED = Map.of(
            "/", "index.html",
            "/index.html", "index.html",
            "/console.css", "console.css",
            "/console.js", "console.js");

    /**
     * A strict policy, which this console can afford because it was written to need nothing.
     *
     * <p>No inline script, no inline style, no fonts, no images, no analytics, and the only host it
     * talks to is the one it came from. So everything can be refused by default and the four things
     * it does need named explicitly. If a future change to the console needs this relaxed, that is
     * worth noticing: the page would be reaching for something a broker's console has no business
     * loading.
     */
    private static final String CSP = "default-src 'none'; script-src 'self'; style-src 'self'; "
            + "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

    /** One file, as it will be sent. */
    private record Resource(byte[] bytes, String contentType, String etag) {
    }

    private final Map<String, Resource> files;

    private ConsoleFiles(Map<String, Resource> files) {
        this.files = files;
    }

    /**
     * Reads the console out of the classpath.
     *
     * @throws IOException if a file this build is supposed to contain is not there, which is a
     *                     packaging fault and not something to serve around
     */
    static ConsoleFiles load() throws IOException {
        Map<String, Resource> loaded = new LinkedHashMap<>();
        Map<String, Resource> byName = new LinkedHashMap<>();
        for (Map.Entry<String, String> served : SERVED.entrySet()) {
            String name = served.getValue();
            // Two paths share index.html; read it once so they also share an ETag, which is what a
            // browser needs in order to recognise them as the same document.
            Resource resource = byName.get(name);
            if (resource == null) {
                resource = read(name);
                byName.put(name, resource);
            }
            loaded.put(served.getKey(), resource);
        }
        return new ConsoleFiles(Map.copyOf(loaded));
    }

    private static Resource read(String name) throws IOException {
        try (InputStream in = ConsoleFiles.class.getResourceAsStream(ROOT + name)) {
            if (in == null) {
                throw new IOException("the console file " + ROOT + name + " is not on the classpath; "
                        + "this broker was built without its console");
            }
            byte[] bytes = in.readAllBytes();
            return new Resource(bytes, contentTypeOf(name), etagOf(bytes));
        }
    }

    private static String contentTypeOf(String name) {
        if (name.endsWith(".html")) {
            return "text/html; charset=utf-8";
        }
        if (name.endsWith(".css")) {
            return "text/css; charset=utf-8";
        }
        if (name.endsWith(".js")) {
            return "text/javascript; charset=utf-8";
        }
        // Unreachable while SERVED holds only the three above, and deliberately not a guess: a file
        // served as the wrong type is a file a browser may decide to treat as something else.
        throw new IllegalStateException("no content type for the console file " + name);
    }

    /**
     * An ETag from the bytes, so two brokers of the same build agree on it.
     *
     * <p>A timestamp would not: files unpacked from a jar carry whenever they were written, which
     * differs between machines and between deployments, so a client moving between two brokers
     * behind the same address would be told the console had changed when it had not.
     */
    private static String etagOf(byte[] bytes) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return '"' + Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(java.util.Arrays.copyOf(digest, 16)) + '"';
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JVM has SHA-256", e);
        }
    }

    /**
     * Answers a request for a console file, or reports that there is no such file.
     *
     * @param method the request method, upper case, already narrowed to a read by the caller
     * @return false if this is not a console path, in which case nothing has been written
     */
    boolean serve(HttpExchange exchange, String method) throws IOException {
        Resource resource = files.get(exchange.getRequestURI().getPath());
        if (resource == null) {
            return false;
        }
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", resource.contentType());
        headers.set("ETag", resource.etag());
        headers.set("Cache-Control", "no-cache");
        headers.set("X-Content-Type-Options", "nosniff");
        headers.set("Content-Security-Policy", CSP);
        // Said twice, in the two spellings browsers understand. frame-ancestors above is the modern
        // one; this is the one that is honoured where that is not.
        headers.set("X-Frame-Options", "DENY");
        // A console is reached by its address, never followed to from somewhere else, so there is no
        // referrer worth sending and one would leak the broker's address into whatever was clicked.
        headers.set("Referrer-Policy", "no-referrer");

        if (resource.etag().equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
            // 304 must carry no body and no length, and the JDK's server warns per request if given
            // one, exactly as it does for HEAD.
            exchange.sendResponseHeaders(304, -1);
            return true;
        }
        // -1 for HEAD, and no test here pins it: the JDK's server suppresses the body either way,
        // so sending the real length instead is not observable from a client -- a mutation that does
        // so survives, and is recorded as surviving rather than chased with a test that would be
        // asserting against the server's internals. It is still -1, because the alternative logs a
        // warning per request, and a broker that writes a line to its log every time somebody probes
        // it with HEAD has a log that is harder to read for no benefit.
        boolean head = "HEAD".equals(method);
        exchange.sendResponseHeaders(200, head ? -1 : resource.bytes().length);
        if (!head) {
            try (OutputStream out = exchange.getResponseBody()) {
                HttpWorkers.send(out, resource.bytes());
            }
        }
        return true;
    }
}
