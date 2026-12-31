package com.relaymq.client;

import com.relaymq.client.internal.ClientChannelHandler;
import com.relaymq.client.internal.PendingRequests;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import com.relaymq.server.ScriptedBroker;
import com.relaymq.server.TestPorts;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What an answer does that comes when nobody is waiting for it any more. */
@Timeout(60)
class LateAnswerTest {

    @Test
    @DisplayName("a refusal that comes after its caller gave up costs the other requests nothing")
    void aLateRefusalLeavesTheConnectionAlone() throws Exception {
        int port = TestPorts.next();
        CountDownLatch gaveUp = new CountDownLatch(1);
        try (ScriptedBroker broker = new ScriptedBroker(port, command -> switch (command) {
            case Command.Connect c -> new Response.Connected(Protocol.VERSION, "scripted");
            case Command.Put put -> {
                awaitUninterrupted(gaveUp);
                yield new Response.Error(ErrorCode.NOT_REPLICATED, "no replica has it");
            }
            default -> new Response.Pong();
        });
             RelayMqClient client = RelayMqClient.connect(
                     ClientConfig.of("127.0.0.1", port, "client"))) {
            // An interrupt gives up on a request exactly as its timeout does, and does not depend on
            // how long this machine takes over the handshake.
            Thread.currentThread().interrupt();
            assertThrows(RelayMqException.class, () -> client.put("ORDERS", "slow"));
            assertTrue(Thread.interrupted());

            // Sent while the refusal is still to come, as another thread's request would be, and
            // answered after it: the script answers one command at a time.
            CompletableFuture<Response> other = client.sendAsync(new Command.Ping());
            gaveUp.countDown();

            assertInstanceOf(Response.Pong.class, other.get(20, TimeUnit.SECONDS));
            assertEquals(1, client.sessionEpoch(), "and it is still the connection it was sent on");
            assertEquals(1, broker.received(Command.Connect.class).size());
        }
    }

    @Test
    @DisplayName("an error about the connection itself still ends it, for everybody on it")
    void anErrorAboutTheConnectionEndsIt() {
        PendingRequests pending = new PendingRequests();
        EmbeddedChannel channel = new EmbeddedChannel(new ClientChannelHandler(pending, "a broker", cause -> { }));
        CompletableFuture<Response> waiting = pending.register(7);

        channel.writeInbound(new FrameCodec.ResponseEnvelope(6,
                new Response.Error(ErrorCode.QUEUE_FULL, "nobody is waiting for this")));
        assertTrue(channel.isOpen());
        assertFalse(waiting.isDone());

        channel.writeInbound(new FrameCodec.ResponseEnvelope(0,
                new Response.Error(ErrorCode.PROTOCOL_ERROR, "that was not a frame")));
        assertFalse(channel.isOpen());
        ExecutionException failure = assertThrows(ExecutionException.class, waiting::get);
        assertTrue(assertInstanceOf(ConnectionException.class, failure.getCause()).getMessage()
                .contains("that was not a frame"), failure.getMessage());
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }
}
