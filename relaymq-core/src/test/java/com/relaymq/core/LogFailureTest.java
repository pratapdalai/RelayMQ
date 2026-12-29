package com.relaymq.core;

import com.relaymq.core.queue.QueueConfig;
import com.relaymq.core.wal.FailingDisk;
import com.relaymq.core.wal.WriteAheadLog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The disk refusing one write, seen from a producer: what was acknowledged is there after a restart.
 *
 * <p>Measured before the log learned to stop: five messages, a refused one, five more, all ten
 * acknowledged, and five of them found.
 */
@Timeout(60)
class LogFailureTest {

    @TempDir
    Path directory;

    private QueueManager open() throws IOException {
        return QueueManager.open(directory, WriteAheadLog.Config.durable(), Clock.systemUTC());
    }

    private static byte[] body(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private List<String> afterARestart() throws IOException {
        List<String> found = new ArrayList<>();
        try (QueueManager manager = open()) {
            for (var next = manager.get("ORDERS"); next.isPresent(); next = manager.get("ORDERS")) {
                found.add(new String(next.get().body(), StandardCharsets.UTF_8));
            }
        }
        return found;
    }

    @Test
    @DisplayName("every message acknowledged after a refused write survives the restart")
    void nothingAcknowledgedIsLost() throws Exception {
        List<String> acknowledged = new ArrayList<>();
        List<IOException> told = new ArrayList<>();
        try (QueueManager manager = open()) {
            manager.onLogFailure(told::add);
            manager.defineQueue(QueueConfig.persistent("ORDERS"));
            for (int i = 0; i < 10; i++) {
                if (i == 5) {
                    FailingDisk.refusingAWrite(manager.log(), 0);
                }
                try {
                    manager.put("ORDERS", body("m" + i));
                    acknowledged.add("m" + i);
                } catch (IOException e) {
                    // Refused, which is an answer a producer can act on.
                }
            }
        }
        assertEquals(List.of("m0", "m1", "m2", "m3", "m4"), acknowledged);
        assertEquals(acknowledged, afterARestart());
        assertEquals(1, told.size());
    }

    @Test
    @DisplayName("a broker whose log has failed still closes, with a transaction open")
    void closesWithATransactionOpen() throws Exception {
        try (QueueManager manager = open()) {
            manager.defineQueue(QueueConfig.persistent("ORDERS"));
            manager.put("ORDERS", body("kept"));
            long txn = manager.beginTransaction();
            manager.put("ORDERS", body("never committed"), QueueManager.PutOptions.defaults().inTransaction(txn));
            FailingDisk.refusingAForce(manager.log());
            assertThrows(IOException.class, () -> manager.put("ORDERS", body("refused")));
        }
        List<String> found = afterARestart();
        assertEquals("kept", found.get(0));
        assertFalse(found.contains("never committed"), found.toString());
    }
}
