package com.relaymq.server;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.ClosedByInterruptException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Who is cut off to make room on an HTTP port, and who never is.
 *
 * <p>With a grace of nothing or of a day, so that which of the two happens does not depend on how long
 * the test takes. That the ports themselves stay open is in {@code AdminEndpointTest} and
 * {@code MetricsEndpointTest}.
 */
@Timeout(60)
class HttpWorkersTest {

    private static final Duration A_DAY = Duration.ofDays(1);

    private HttpWorkers workers;
    private HttpServer http;

    @AfterEach
    void stop() {
        if (http != null) {
            http.stop(0);
        }
        workers.close();
    }

    /** With an end, and interruptible, so that what is wrong here is a failure and not a hang. */
    private static <T> T answerOf(CompletableFuture<T> told) throws Exception {
        return told.get(20, TimeUnit.SECONDS);
    }

    /** A request that waits to be cut off, or to be let go, and says which it was. */
    private static final class Caller implements Runnable {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch letGo = new CountDownLatch(1);
        final CompletableFuture<Boolean> cutOff = new CompletableFuture<>();

        @Override
        public void run() {
            started.countDown();
            try {
                letGo.await();
                cutOff.complete(HttpWorkers.wasCutOff());
            } catch (InterruptedException e) {
                cutOff.complete(HttpWorkers.wasCutOff());
            }
        }

        Caller on(HttpWorkers workers) throws InterruptedException {
            workers.execute(this);
            started.await();
            return this;
        }
    }

    @Test
    @DisplayName("while there is room, nobody is cut off for being slow")
    void nobodyIsCutOffForNothing() throws Exception {
        workers = new HttpWorkers("test", 1, 3, Duration.ZERO);
        List<Caller> callers = List.of(new Caller().on(workers), new Caller().on(workers),
                new Caller().on(workers));
        callers.forEach(caller -> caller.letGo.countDown());
        for (Caller caller : callers) {
            assertFalse(answerOf(caller.cutOff));
        }
    }

    @Test
    @DisplayName("when there is none, it is whoever has kept the broker waiting longest")
    void theLongestSilentGoes() throws Exception {
        workers = new HttpWorkers("test", 1, 2, Duration.ZERO);
        CountDownLatch move = new CountDownLatch(1);
        CountDownLatch moved = new CountDownLatch(1);
        CompletableFuture<Boolean> slowCutOff = new CompletableFuture<>();
        CountDownLatch letGo = new CountDownLatch(1);
        // First to arrive, and so first to go, but for having taken a piece of its answer since.
        workers.execute(() -> {
            try {
                move.await();
                HttpWorkers.sending();
                moved.countDown();
                letGo.await();
                slowCutOff.complete(false);
            } catch (InterruptedException e) {
                slowCutOff.complete(true);
            }
        });
        Caller silent = new Caller().on(workers);
        move.countDown();
        moved.await();

        Caller next = new Caller().on(workers);

        assertTrue(answerOf(silent.cutOff));
        letGo.countDown();
        assertFalse(answerOf(slowCutOff));
        next.letGo.countDown();
        assertFalse(answerOf(next.cutOff), "one caller goes for each request that has no room");
    }

    @Test
    @DisplayName("a request being answered is never interrupted, however many are waiting")
    void anAnswerIsNeverInterrupted() throws Exception {
        workers = new HttpWorkers("test", 1, 1, Duration.ZERO);
        CountDownLatch answering = new CountDownLatch(1);
        CountDownLatch letGo = new CountDownLatch(1);
        CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
        workers.execute(() -> {
            try {
                HttpWorkers.answering();
                answering.countDown();
                letGo.await();
                interrupted.complete(Thread.currentThread().isInterrupted());
            } catch (InterruptedException | IOException e) {
                interrupted.complete(true);
            }
        });
        answering.await();
        Caller waiting = new Caller();
        waiting.letGo.countDown();
        workers.execute(waiting);

        assertFalse(interrupted.isDone());
        letGo.countDown();

        assertFalse(answerOf(interrupted));
        assertFalse(answerOf(waiting.cutOff), "and it is answered once there is a thread for it");
    }

    @Test
    @DisplayName("a request that was cut off as it finished arriving is not answered")
    void whatWasCutOffIsNotAnswered() throws Exception {
        workers = new HttpWorkers("test", 1, 1, Duration.ZERO);
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Throwable> refused = new CompletableFuture<>();
        workers.execute(() -> {
            started.countDown();
            while (!HttpWorkers.wasCutOff()) {
                Thread.onSpinWait();
            }
            try {
                HttpWorkers.answering();
                refused.complete(null);
            } catch (IOException e) {
                refused.complete(e);
            }
        });
        started.await();
        Caller next = new Caller();
        workers.execute(next);

        assertInstanceOf(ClosedByInterruptException.class, answerOf(refused));
        // On whichever thread it is, it does not inherit the interrupt that was meant for the other.
        next.letGo.countDown();
        assertFalse(answerOf(next.cutOff));
    }

    @Test
    @DisplayName("a crowd of callers about to finish waits its turn and loses nobody")
    void aCrowdWaitsItsTurn() throws Exception {
        workers = new HttpWorkers("test", 1, 2, A_DAY);
        Caller first = new Caller().on(workers);
        Caller second = new Caller().on(workers);
        Caller third = new Caller();
        workers.execute(third);

        assertEquals(1, third.started.getCount());
        first.letGo.countDown();
        assertFalse(answerOf(first.cutOff));
        third.started.await();
        second.letGo.countDown();
        third.letGo.countDown();
        assertFalse(answerOf(second.cutOff));
        assertFalse(answerOf(third.cutOff));
    }

    @Test
    @DisplayName("room is made once the grace is up, without another request having to arrive")
    void theGraceRunsOutByItself() throws Exception {
        workers = new HttpWorkers("test", 1, 1, Duration.ofMillis(50));
        Caller silent = new Caller().on(workers);

        Caller next = new Caller().on(workers);

        assertTrue(answerOf(silent.cutOff));
        next.letGo.countDown();
        assertFalse(answerOf(next.cutOff));
    }

    @Test
    @DisplayName("only so many are answered at once, whatever is on the wire beside them")
    void answersTakeTurns() throws Exception {
        workers = new HttpWorkers("test", 2, 8, A_DAY);
        AtomicInteger now = new AtomicInteger();
        List<Integer> most = new CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(8);
        for (int i = 0; i < 8; i++) {
            workers.execute(() -> {
                try {
                    HttpWorkers.answering();
                    most.add(now.incrementAndGet());
                    Thread.yield();
                    now.decrementAndGet();
                    // Its turn ends here, with its answer still to be taken.
                    HttpWorkers.sending();
                    done.countDown();
                    done.await();
                } catch (IOException | InterruptedException e) {
                    most.add(Integer.MAX_VALUE);
                }
            });
        }
        done.await();
        assertEquals(8, most.size());
        assertTrue(most.stream().allMatch(count -> count <= 2), most.toString());
    }

    @Test
    @DisplayName("there is an end to how many may wait")
    void theLineHasAnEnd() throws Exception {
        workers = new HttpWorkers("test", 1, 1, A_DAY);
        Caller first = new Caller().on(workers);

        assertThrows(RejectedExecutionException.class, () -> {
            for (int i = 0; i < 10_000; i++) {
                workers.execute(() -> { });
            }
        });
        first.letGo.countDown();
        assertFalse(answerOf(first.cutOff));
    }

    @Test
    @DisplayName("callers that ask for a long answer and do not read it keep nobody else out")
    void unreadAnswersHoldNothingUp() throws Exception {
        workers = new HttpWorkers("test", 1, 2, Duration.ofMillis(50));
        http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        http.setExecutor(workers);
        // More than any socket holds, so that sending it is waiting for somebody to read it.
        byte[] all = new byte[32 * 1024 * 1024];
        http.createContext("/long", exchange -> {
            HttpWorkers.answering();
            HttpWorkers.sending();
            exchange.sendResponseHeaders(200, all.length);
            HttpWorkers.send(exchange.getResponseBody(), all);
            exchange.close();
        });
        http.createContext("/short", exchange -> {
            HttpWorkers.answering();
            HttpWorkers.sending();
            exchange.sendResponseHeaders(200, 2);
            HttpWorkers.send(exchange.getResponseBody(), new byte[2]);
            exchange.close();
        });
        http.start();
        int port = http.getAddress().getPort();
        try (UnfinishedRequests callers = new UnfinishedRequests()) {
            callers.open(port, 6, "GET /long HTTP/1.1\r\nHost: a\r\n\r\n");

            HttpClient client = HttpClient.newHttpClient();
            for (String path : List.of("/short", "/long")) {
                HttpResponse<byte[]> answer = client.send(HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + port + path))
                        .timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.ofByteArray());
                assertEquals(200, answer.statusCode());
                // Whole, though it was sent beside callers who were being cut off for not reading.
                assertEquals(path.equals("/short") ? 2 : all.length, answer.body().length);
            }
        }
    }
}
