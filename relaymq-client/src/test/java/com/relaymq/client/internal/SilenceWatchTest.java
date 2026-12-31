package com.relaymq.client.internal;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * When a silent connection is asked, and when it is given up, on a clock that the test moves.
 *
 * <p>With a request timeout of eight seconds, so that a part is one. That the client does the right
 * thing about it, over a socket, is in {@code FailoverTest}.
 */
class SilenceWatchTest {

    /** A connection whose system takes no more of what is written than it is told to. */
    private static final class SlowChannel extends EmbeddedChannel {
        private long room;

        @Override
        protected void doWrite(ChannelOutboundBuffer in) {
            if (room > 0 && in.current() != null) {
                in.progress(room);
                room = 0;
            }
        }

        void take(long bytes) {
            room = bytes;
            flush();
        }
    }

    private final List<CompletableFuture<Void>> asked = new ArrayList<>();
    private int gone;

    private <C extends EmbeddedChannel> C watched(C channel, Duration requestTimeout) {
        channel.freezeTime();
        channel.pipeline().addFirst(new SilenceWatch(requestTimeout, target -> {
            CompletableFuture<Void> answer = new CompletableFuture<>();
            asked.add(answer);
            return answer;
        }, () -> gone++));
        return channel;
    }

    private EmbeddedChannel watched() {
        return watched(new EmbeddedChannel(), Duration.ofSeconds(8));
    }

    private static void pass(EmbeddedChannel channel, int parts) {
        for (int i = 0; i < parts; i++) {
            channel.advanceTimeBy(1, TimeUnit.SECONDS);
            channel.runScheduledPendingTasks();
        }
    }

    private static void hear(EmbeddedChannel channel) {
        channel.writeInbound(Unpooled.wrappedBuffer(new byte[1]));
    }

    @Test
    @DisplayName("silence is asked about after a quarter of the request timeout and believed after three")
    void askedOnceAndThenGone() {
        EmbeddedChannel channel = watched();
        pass(channel, 1);
        assertEquals(0, asked.size());
        pass(channel, 1);
        assertEquals(1, asked.size());
        pass(channel, 3);
        assertEquals(0, gone);
        pass(channel, 1);
        assertEquals(1, gone);
        pass(channel, 20);
        assertEquals(1, gone);
        assertEquals(1, asked.size(), "one that does not answer is not asked over and over");
    }

    @Test
    @DisplayName("one that answers is asked again each time it falls silent, and never given up")
    void answersKeepIt() {
        EmbeddedChannel channel = watched();
        for (int i = 1; i <= 20; i++) {
            pass(channel, 2);
            assertEquals(i, asked.size());
            asked.get(i - 1).complete(null);
            hear(channel);
        }
        assertEquals(0, gone);
    }

    @Test
    @DisplayName("any byte at all is a sign of life, whether or not it answers what was asked")
    void anythingHeardKeepsIt() {
        EmbeddedChannel channel = watched();
        for (int i = 0; i < 20; i++) {
            pass(channel, 5);
            hear(channel);
        }
        assertEquals(0, gone);
        pass(channel, 6);
        assertEquals(1, gone);
    }

    @Test
    @DisplayName("time in which this process did not run is not held against the other end")
    void stoppedForAWhile() {
        EmbeddedChannel channel = watched();
        pass(channel, 5);
        channel.advanceTimeBy(1, TimeUnit.HOURS);
        hear(channel);
        channel.runScheduledPendingTasks();
        pass(channel, 4);
        assertEquals(0, gone);

        // Nor when the end of a part is noticed before what is waiting in the socket is.
        hear(channel);
        channel.advanceTimeBy(1, TimeUnit.HOURS);
        channel.runScheduledPendingTasks();
        assertEquals(0, gone);
    }

    @Test
    @DisplayName("a long message that is still being taken keeps the connection, and one that is stuck does not")
    void writingKeepsIt() {
        SlowChannel channel = watched(new SlowChannel(), Duration.ofSeconds(8));
        channel.writeAndFlush(Unpooled.wrappedBuffer(new byte[1000]));
        for (int i = 0; i < 20; i++) {
            pass(channel, 5);
            channel.take(10);
        }
        assertEquals(0, gone);

        // More to write is no sign of life, only having written is. One part to see the last of it.
        for (int i = 0; i < 7; i++) {
            assertEquals(0, gone, "after " + i);
            channel.writeAndFlush(Unpooled.wrappedBuffer(new byte[1000]));
            pass(channel, 1);
        }
        assertEquals(1, gone);
        channel.close();
    }

    @Test
    @DisplayName("an impatient caller does not make a hiccup a broker that has gone")
    void notLessThanAMoment() {
        EmbeddedChannel channel = watched(new EmbeddedChannel(), Duration.ofMillis(8));
        for (int i = 0; i < 599; i++) {
            channel.advanceTimeBy(1, TimeUnit.MILLISECONDS);
            channel.runScheduledPendingTasks();
        }
        assertEquals(0, gone);
        channel.advanceTimeBy(1, TimeUnit.MILLISECONDS);
        channel.runScheduledPendingTasks();
        assertEquals(1, gone);
    }

    @Test
    @DisplayName("nothing is asked or given up once the watch has ended, as it does with the connection")
    void ended() {
        EmbeddedChannel channel = watched();
        pass(channel, 1);
        // What closing a real one does to its handlers. Closing this one would stop its clock too.
        channel.pipeline().remove(SilenceWatch.class);
        pass(channel, 20);
        assertEquals(0, asked.size());
        assertEquals(0, gone);
    }
}
