package com.relaymq.server;

import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Callers that begin a request to an HTTP port and never finish it, for as long as this is open.
 *
 * <p>What a port scanner, a broken proxy and somebody who means harm all look like, and none of them
 * has to know a password.
 */
public final class UnfinishedRequests implements AutoCloseable {

    private final List<Socket> callers = new ArrayList<>();

    /** Has {@code count} callers more send {@code beginning}, and nothing after it. */
    public UnfinishedRequests open(int port, int count, String beginning) throws IOException {
        for (int i = 0; i < count; i++) {
            Socket caller = new Socket("127.0.0.1", port);
            callers.add(caller);
            caller.getOutputStream().write(beginning.getBytes(StandardCharsets.ISO_8859_1));
        }
        return this;
    }

    @Override
    public void close() throws IOException {
        for (Socket caller : callers) {
            caller.close();
        }
    }
}
