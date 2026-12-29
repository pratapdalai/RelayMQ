package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Command;
import com.relaymq.protocol.Response;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A pipeline of writes down one connection, all of them waiting for the disk at the same moment.
 *
 * <p>What the pipelining tests claim is that a write does not hold its broker thread while the disk
 * catches up, so one thread can have hundreds at the disk and one force can cover them. They used to
 * infer that from a force count well below the number of writes, which is only true where the disk
 * is slower than the client. Here it is made to be true and then checked exactly, in two steps a
 * blocking broker cannot pass:
 *
 * <ol>
 *   <li>With the committer {@linkplain HeldCommitter held}, nothing is being forced. Every write is
 *       sent, and a {@code Ping} behind them. The ping's answer must be the first thing to come
 *       back: the one broker thread has taken every write and reached the command after them, with
 *       not one of them answered. A thread waiting for the first write's force never gets there.
 *   <li>The committer is let go, every write is answered, and the log has forced <em>once</em>.
 * </ol>
 */
final class PipelineAtTheDisk {

    private PipelineAtTheDisk() {
    }

    /**
     * Sends {@code writes}, each a command that is answered only once a record of its own is
     * durable, and returns their answers by correlation id.
     *
     * @param manager the queue manager of the broker {@code client} is connected to
     */
    static Map<Integer, Response> exchange(QueueManager manager, TestClient client,
                                           List<Command> writes) throws Exception {
        List<Integer> sent = new ArrayList<>(writes.size());
        Map<Integer, Response> answers = new HashMap<>();
        try (HeldCommitter committer = HeldCommitter.hold(manager)) {
            long forcesBefore = manager.forceCount();
            for (Command write : writes) {
                sent.add(client.sendWithoutWaiting(write));
            }
            int ping = client.sendWithoutWaiting(new Command.Ping());

            TestClient.Received first = client.receive();
            assertEquals(ping, first.correlationId(),
                    "the broker's thread must get past " + writes.size() + " writes to the command "
                            + "behind them while every one is still waiting for the disk, but the "
                            + "first answer back was to request " + first.correlationId() + ": "
                            + first.response());
            assertInstanceOf(Response.Pong.class, first.response());
            assertEquals(forcesBefore, manager.forceCount(),
                    "and nothing has been forced, so all " + writes.size() + " are waiting together");

            committer.release();
            for (int i = 0; i < sent.size(); i++) {
                TestClient.Received received = client.receive();
                answers.put(received.correlationId(), received.response());
            }
            assertEquals(1, manager.forceCount() - forcesBefore,
                    writes.size() + " writes that were all waiting when the disk came free are one "
                            + "force; any more and something is being forced for itself");
        }
        for (Integer correlationId : sent) {
            assertTrue(answers.containsKey(correlationId),
                    "no answer came back for request " + correlationId);
        }
        return answers;
    }
}
