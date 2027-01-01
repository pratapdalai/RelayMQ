package com.relaymq.client;

import com.relaymq.core.queue.QueueConfig;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.Response;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.TestPorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Sending a whole dead letter queue back, which takes as many requests as it takes. */
class RequeueTest extends BrokerTestBase {

    private static final String ORDERS = "ORDERS";
    private static final String DEAD = "ORDERS.DLQ";

    private RelayMqClient client;

    @BeforeEach
    void connect() throws Exception {
        manager.defineQueue(new QueueConfig(ORDERS, true, 0, DEAD, Duration.ofSeconds(30)));
        client = RelayMqClient.connect(clientConfig("admin"));
    }

    @AfterEach
    void disconnect() {
        client.close();
    }

    private void deadLetter(int messages) throws Exception {
        for (int i = 0; i < messages; i++) {
            manager.put(ORDERS, new byte[] {(byte) i});
            manager.negativeAcknowledge(ORDERS, manager.get(ORDERS).orElseThrow().id());
        }
    }

    private int depth(String queue) {
        return manager.queueStats(queue).orElseThrow().depth();
    }

    @Test
    @DisplayName("a queue longer than one request moves is moved whole")
    void allOfThem() throws Exception {
        deadLetter(600);
        assertEquals(new RequeueResult(600, 0, 0, 0, 0, 0, 0), client.requeue(DEAD));
        assertEquals(600, depth(ORDERS));
        assertEquals(0, depth(DEAD));
        assertEquals(0, client.requeue(DEAD).moved());
    }

    @Test
    @DisplayName("and one that is asked for in part is moved in part")
    void someOfThem() throws Exception {
        deadLetter(300);
        assertEquals(270, client.requeue(DEAD, null, 270).moved());
        assertEquals(30, depth(DEAD));
        manager.defineQueue(QueueConfig.persistent("REPAIR"));
        assertEquals(1, client.requeue(DEAD, "REPAIR", 1).moved());
        assertEquals(1, depth("REPAIR"));
        assertThrows(IllegalArgumentException.class, () -> client.requeue(DEAD, null, 0));
        assertThrows(IllegalArgumentException.class, () -> client.requeue(DEAD, " ", 1));
        assertEquals(29, depth(DEAD));
    }

    private static final int EVERYTHING = Integer.MAX_VALUE;

    private static Response.Requeued moved(int messages, int waiting, String next) {
        return new Response.Requeued(messages, waiting, 1, 1, 0, 0, 0, 0, next);
    }

    /** What a client asks for, of a broker that gives these answers. */
    private static List<String> asked(Deque<Response> answers, Function<RelayMqClient, Object> use)
            throws Exception {
        int port = TestPorts.next();
        try (ScriptedBroker broker = new ScriptedBroker(port, command -> switch (command) {
            case Command.Connect c -> new Response.Connected(c.versions().newest(), "s");
            case Command.Requeue ignored -> answers.remove();
            default -> new Response.Pong();
        }); RelayMqClient client = RelayMqClient.connect(ClientConfig.of("127.0.0.1", port, "admin"))) {
            use.apply(client);
            return broker.received.stream().filter(Command.Requeue.class::isInstance)
                    .map(command -> (Command.Requeue) command)
                    .map(command -> command.max() + " " + command.after()).toList();
        }
    }

    @Test
    @DisplayName("each part goes on from where the one before it stopped, and what stayed is added up")
    void goesOn() throws Exception {
        assertEquals(List.of(EVERYTHING + " ", EVERYTHING + " a", EVERYTHING + " b"),
                asked(new ArrayDeque<>(List.of(moved(4, 9, "a"), moved(4, 5, "b"), moved(2, 3, ""))),
                        client -> {
                            assertEquals(new RequeueResult(10, 1, 3, 0, 0, 0, 0), client.requeue("D"));
                            return null;
                        }));
        assertEquals(List.of("6 ", "2 a"),
                asked(new ArrayDeque<>(List.of(moved(4, 9, "a"), moved(2, 7, "b"))), client -> {
                    assertEquals(6, client.requeue("D", null, 6).moved());
                    return null;
                }));
    }

    @Test
    @DisplayName("it stops at as many as there were, whatever is dead-lettered meanwhile")
    void itEnds() throws Exception {
        // Ten when it starts, one of which stays each time.
        assertEquals(List.of(EVERYTHING + " ", EVERYTHING + " a"),
                asked(new ArrayDeque<>(List.of(moved(4, 6, "a"), moved(4, 6, "b"))), client -> {
                    assertEquals(8, client.requeue("D").moved());
                    return null;
                }));
    }

    @Test
    @DisplayName("a refusal half way says how many had been moved")
    void refusedHalfWay() throws Exception {
        asked(new ArrayDeque<>(List.of(moved(4, 6, "a"),
                new Response.Error(ErrorCode.STORAGE_LOW, "short of disk"))), client -> {
            BrokerException refusal = assertThrows(BrokerException.class, () -> client.requeue("D"));
            assertEquals(ErrorCode.STORAGE_LOW, refusal.errorCode());
            assertEquals("STORAGE_LOW: short of disk, after 4 message(s) had been requeued",
                    refusal.getMessage());
            return null;
        });
    }

    @Test
    @DisplayName("a refusal of the first request is passed on as it is")
    void refusedAtOnce() {
        BrokerException refusal = assertThrows(BrokerException.class, () -> client.requeue("NOPE"));
        assertEquals(ErrorCode.UNKNOWN_QUEUE, refusal.errorCode());
        assertTrue(refusal.getMessage().endsWith("no such queue: NOPE"), refusal.getMessage());
    }
}
