package com.relaymq.core.wal;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the log does after the disk has refused it something once.
 *
 * <p>The records of a failed write are gone and their place in the segment is not, so anything
 * written beyond it is somewhere recovery never gets to. Each test here lets the disk fail once and
 * then work, and asks for the same thing: nothing said to be durable is missing after a restart.
 */
@Timeout(60)
class FailedWriteTest {

    @TempDir
    Path directory;

    private WriteAheadLog open(SyncPolicy policy, long segmentBytes) throws IOException {
        // An interval no test waits out, except the one that means to.
        WriteAheadLog log = WriteAheadLog.open(directory,
                new WriteAheadLog.Config(policy, segmentBytes, policy == SyncPolicy.INTERVAL ? 20 : 1_000));
        log.recover((location, record) -> { });
        return log;
    }

    private WriteAheadLog durableLog() throws IOException {
        return open(SyncPolicy.ALWAYS, 1 << 20);
    }

    private static LogRecord.Put record(int i) {
        return new LogRecord.Put(LogRecord.AUTOCOMMIT, i, "ORDERS", (byte) 4, 0, 0, 0,
                Map.of(), ("m" + i).getBytes(StandardCharsets.UTF_8), null, 0);
    }

    private static void write(WriteAheadLog log, int from, int to) throws IOException {
        for (int i = from; i < to; i++) {
            log.append(record(i));
            log.sync();
        }
    }

    /** The message ids a restart finds, in order. */
    private List<Long> afterARestart() throws IOException {
        List<Long> found = new ArrayList<>();
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> found.add(((LogRecord.Put) record).messageId()));
        }
        return found;
    }

    private static void assertRefusesEverything(WriteAheadLog log) {
        assertTrue(log.hasFailed());
        IOException refused = assertThrows(IOException.class, () -> log.append(record(99)));
        assertTrue(refused.getMessage().contains("until this broker is restarted: ")
                && refused.getMessage().endsWith(refused.getCause().getMessage()), refused.getMessage());
        assertThrows(IOException.class, () -> log.appendEncoded(RecordCodec.encode(record(99))));
        assertThrows(IOException.class, log::flush);
        assertThrows(IOException.class, log::roll);
        assertThrows(IOException.class, () -> log.pruneBefore(1));
        assertThrows(IOException.class, () -> log.truncateFrom(1));
        assertThrows(IOException.class, () -> log.resetTo(0));
    }

    @Test
    @DisplayName("a refused write is the last: nothing is written beyond the gap it leaves")
    void nothingIsWrittenBeyondAGap() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
            WriteAheadLog.Location safe = log.appendLocating(record(3));
            log.sync();
            FailingDisk.refusingAWrite(log, 0);
            long lost = log.append(record(4));
            assertThrows(IOException.class, () -> log.syncThrough(lost));

            assertRefusesEverything(log);
            assertThrows(IOException.class, () -> log.syncThrough(lost), "nor confirmed later");
            log.syncThrough(safe.sequence());
            assertEquals(record(3).messageId(),
                    ((LogRecord.Put) RecordCodec.decode(log.readEncodedAt(safe), 0, safe.length()))
                            .messageId(), "what was safe can still be read");
        }
        assertEquals(List.of(0L, 1L, 2L, 3L), afterARestart());
    }

    @Test
    @DisplayName("a write that got half way is cut off by the restart, and the log goes on from there")
    void aHalfWrittenRecordIsCutOff() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
            FailingDisk.refusingAWrite(log, 11);
            log.append(record(3));
            assertThrows(IOException.class, log::sync);
            assertRefusesEverything(log);
        }
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
        try (WriteAheadLog log = durableLog()) {
            write(log, 7, 9);
        }
        assertEquals(List.of(0L, 1L, 2L, 7L, 8L), afterARestart());
    }

    @Test
    @DisplayName("a failed force is the last, though the next one would have succeeded")
    void aFailedForceIsNotTriedAgain() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            FailingDisk.refusingAForce(log);
            long unknown = log.append(record(2));
            assertThrows(IOException.class, () -> log.syncThrough(unknown));
            assertThrows(IOException.class, () -> log.syncThrough(unknown));
            assertFalse(log.isDurable(unknown));
            assertRefusesEverything(log);
        }
        assertEquals(List.of(0L, 1L), afterARestart(), "nobody was told that the third was safe, and"
                + " it may be there in part");
    }

    @Test
    @DisplayName("what a restart finds is written again before it is called durable")
    void whatIsFoundIsWrittenAgain() throws Exception {
        Path segment;
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
            segment = log.segmentFiles().get(0);
        }
        byte[] before = Files.readAllBytes(segment);
        FileTime longAgo = FileTime.fromMillis(1_000_000_000_000L);
        Files.setLastModifiedTime(segment, longAgo);
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
        assertTrue(Files.getLastModifiedTime(segment).compareTo(longAgo) > 0,
                "a force of pages the system has given up on does nothing and succeeds");
        assertArrayEquals(before, Files.readAllBytes(segment));
    }

    @Test
    @DisplayName("all of it, and before the force")
    void allOfItIsWrittenAgain() throws Exception {
        Path path = directory.resolve("one.seg");
        try (LogSegment segment = LogSegment.createOrOpen(path, 0)) {
            for (int i = 0; i < 5; i++) {
                segment.append(RecordCodec.encode(new LogRecord.Put(LogRecord.AUTOCOMMIT, i, "ORDERS",
                        (byte) 4, 0, 0, 0, Map.of(), new byte[700_000], null, 0)));
            }
            segment.force();
            segment.replay((location, record) -> { });
            long[] writtenTo = new long[1];
            List<Long> forcedAt = new ArrayList<>();
            segment.writeThrough(new LogSegment.Disk() {
                @Override
                public void write(java.nio.channels.FileChannel channel, java.nio.ByteBuffer frames,
                                  long offset) throws IOException {
                    assertEquals(writtenTo[0], offset);
                    writtenTo[0] += frames.remaining();
                    LogSegment.Disk.super.write(channel, frames, offset);
                }

                @Override
                public void force(java.nio.channels.FileChannel channel) {
                    forcedAt.add(writtenTo[0]);
                }
            });
            byte[] before = Files.readAllBytes(path);
            segment.rewriteAndForce();
            assertEquals(List.of(segment.sizeBytes()), forcedAt);
            assertArrayEquals(before, Files.readAllBytes(path));
        }
    }

    @Test
    @DisplayName("a restart the disk refuses says so, lets the file go, and has lost nothing")
    void aRestartTheDiskRefuses() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
        }
        WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable());
        FailingDisk disk = FailingDisk.refusingAWriteInRecovery(log);
        assertThrows(IOException.class, () -> log.recover((location, record) -> { }));
        assertTrue(log.hasFailed());
        assertFalse(disk.fileIsOpen());
        log.close();
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
    }

    @Test
    @DisplayName("and so does one refused as it cuts off a record that was half written")
    void aRestartThatCannotCutTheTailOff() throws Exception {
        Path segment;
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
            segment = log.segmentFiles().get(0);
        }
        Files.write(segment, new byte[] {0, 0, 0}, java.nio.file.StandardOpenOption.APPEND);
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable())) {
            FailingDisk.refusingAForceInRecovery(log);
            assertThrows(IOException.class, () -> log.recover((location, record) -> { }));
            assertTrue(log.hasFailed());
        }
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
    }

    @Test
    @DisplayName("and one refused as it forces what it wrote again")
    void aRestartThatCannotForce() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
        }
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable())) {
            FailingDisk.refusingAForceInRecovery(log);
            assertThrows(IOException.class, () -> log.recover((location, record) -> { }));
            assertTrue(log.hasFailed());
        }
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
    }

    @Test
    @DisplayName("a log the disk will not let begin says that it was the disk, and leaves nothing")
    void aFirstStartTheDiskRefuses() throws Exception {
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable())) {
            FailingDisk.refusingAWriteInRecovery(log);
            assertThrows(LogWriteFailedException.class,
                    () -> log.recover((location, record) -> { }));
            assertEquals(List.of(), log.segmentFiles());
        }
        assertEquals(List.of(), afterARestart());
    }

    @Test
    @DisplayName("damage is not a failed write")
    void damageIsNotAFailedWrite() throws Exception {
        Path segment;
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
            segment = log.segmentFiles().get(0);
        }
        byte[] bytes = Files.readAllBytes(segment);
        bytes[bytes.length / 2] ^= 1;
        Files.write(segment, bytes);
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable())) {
            assertThrows(CorruptLogException.class, () -> log.recover((location, record) -> { }));
            assertFalse(log.hasFailed());
        }
    }

    @Test
    @DisplayName("a page the system lets go of between the two readings is noticed")
    void whatIsWrittenAgainIsWhatWasReplayed() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.ALWAYS, 1 << 22)) {
            for (int i = 0; i < 3; i++) {
                log.append(new LogRecord.Put(LogRecord.AUTOCOMMIT, i, "ORDERS", (byte) 4, 0, 0, 0,
                        Map.of(), new byte[700_000], null, 0));
            }
        }
        try (WriteAheadLog log = WriteAheadLog.open(directory, WriteAheadLog.Config.durable())) {
            log.recoverThrough(new LogSegment.Disk() {
                @Override
                public void write(java.nio.channels.FileChannel channel, java.nio.ByteBuffer frames,
                                  long offset) throws IOException {
                    LogSegment.Disk.super.write(channel, frames, offset);
                    if (offset == 0) {
                        // Further on, where it has yet to be read the second time.
                        LogSegment.Disk.super.write(channel, java.nio.ByteBuffer.wrap(new byte[] {7}),
                                1_500_000);
                    }
                }
            });
            assertThrows(IOException.class, () -> log.recover((location, record) -> { }));
            assertTrue(log.hasFailed());
        }
    }

    @Test
    @DisplayName("a force that first fails as the log closes is reported, and the file let go")
    void failingToClose() throws Exception {
        WriteAheadLog log = durableLog();
        write(log, 0, 2);
        FailingDisk disk = FailingDisk.refusingAForce(log);
        log.append(record(2));
        assertThrows(IOException.class, log::close);
        assertTrue(log.hasFailed());
        assertFalse(disk.fileIsOpen());
        log.close();
        assertEquals(List.of(0L, 1L), afterARestart());
    }

    @Test
    @DisplayName("a delivery of a record that is on the disk does not wait for a batch being written")
    void aDeliveryDoesNotWaitForABatch() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            WriteAheadLog.Location old = log.appendLocating(record(0));
            log.sync();
            FailingDisk disk = FailingDisk.holdingAWriteItWillRefuse(log);
            log.append(record(1));
            CompletableFuture<Void> batch = inBackground(log::sync);
            disk.awaitReached();
            inBackground(() -> log.readEncodedAt(old)).get(20, TimeUnit.SECONDS);
            disk.release();
            assertThrows(ExecutionException.class, () -> batch.get(20, TimeUnit.SECONDS));
        }
    }

    @Test
    @DisplayName("without a policy that forces, what a failed force may have lost is kept if it is there")
    void acknowledgedRecordsAreNotCutOff() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, 1 << 20)) {
            write(log, 0, 3);
            FailingDisk.refusingAForce(log);
            assertThrows(IOException.class, log::roll);
        }
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
    }

    @Test
    @DisplayName("bytes another thread is still writing are not confirmed by a force that finds none")
    void aForceWaitsForAWriteUnderWay() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 1);
            FailingDisk disk = FailingDisk.holdingAWriteItWillRefuse(log);
            WriteAheadLog.Location unforced = log.appendLocating(record(1));
            long lost = unforced.sequence();
            // Which writes the buffer out holding nothing a force waits for.
            CompletableFuture<Void> consumer = inBackground(() -> log.readEncodedAt(unforced));
            disk.awaitReached();
            CompletableFuture<Void> producer = inBackground(() -> log.syncThrough(lost));
            Thread.sleep(100);
            assertFalse(producer.isDone(), "confirmed, or refused, before its record was written");
            disk.release();
            assertThrows(ExecutionException.class, () -> consumer.get(20, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> producer.get(20, TimeUnit.SECONDS));
            assertFalse(log.isDurable(lost));
        }
        assertEquals(List.of(0L), afterARestart());
    }

    @Test
    @DisplayName("running out of memory in the middle of a write is a failed write")
    void anErrorIsAFailureToo() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            FailingDisk.runningOutOfMemory(log);
            CompletableFuture<Throwable> told = new CompletableFuture<>();
            log.awaitDurable(log.append(record(2)), told::complete);
            assertInstanceOf(IOException.class, told.get(20, TimeUnit.SECONDS));
            assertTrue(log.hasFailed());
            assertThrows(IOException.class, () -> log.append(record(3)));
        }
        assertEquals(List.of(0L, 1L), afterARestart());
    }

    @Test
    @DisplayName("stopping while the background flush is at the disk is not a failure")
    void stoppingIsNotAFailure() throws Exception {
        WriteAheadLog log = open(SyncPolicy.INTERVAL, 1 << 20);
        FailingDisk disk = FailingDisk.holdingAForce(log);
        log.append(record(0));
        disk.awaitReached();
        CompletableFuture<Void> close = inBackground(log::close);
        Thread.sleep(100);
        disk.release();
        close.get(20, TimeUnit.SECONDS);
        assertFalse(log.hasFailed());
        assertEquals(List.of(0L), afterARestart());
    }

    @Test
    @DisplayName("a replica is still sent what was on the disk before the failure")
    void aReplicaGetsWhatWasSafe() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 3);
            FailingDisk.refusingAWrite(log, 0);
            log.append(record(3));
            assertThrows(IOException.class, log::sync);
            assertEquals(3, log.readEncodedFrom(0, 100, 1 << 20).size());
            assertEquals(1, log.readEncodedFrom(2, 100, 1 << 20).size());
            assertThrows(IOException.class, () -> log.readEncodedFrom(3, 100, 1 << 20));
        }
    }

    @Test
    @DisplayName("closing a log that failed writes nothing more, and does not throw")
    void closingWritesNothingMore() throws Exception {
        WriteAheadLog log = durableLog();
        write(log, 0, 2);
        Path segment = log.segmentFiles().get(0);
        long confirmed = Files.size(segment);
        FailingDisk disk = FailingDisk.holdingAForceItWillRefuse(log);
        log.append(record(2));
        CompletableFuture<Void> force = inBackground(log::sync);
        disk.awaitReached();
        log.append(record(3));
        disk.release();
        assertThrows(ExecutionException.class, () -> force.get(20, TimeUnit.SECONDS));
        log.close();
        assertEquals(confirmed, Files.size(segment), "more is left than was ever confirmed");
    }

    @Test
    @DisplayName("a producer waiting behind the force that fails does not make one of its own")
    void aProducerBehindAFailedForceIsRefused() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            FailingDisk disk = FailingDisk.holdingAForceItWillRefuse(log);
            log.append(record(2));
            CompletableFuture<Void> first = inBackground(log::sync);
            disk.awaitReached();
            long behind = log.append(record(3));
            CompletableFuture<Void> second = inBackground(() -> log.syncThrough(behind));
            CompletableFuture<Void> roll = inBackground(log::roll);
            Thread.sleep(100);
            disk.release();

            for (CompletableFuture<Void> each : List.of(first, second, roll)) {
                assertInstanceOf(IOException.class, assertThrows(ExecutionException.class,
                        () -> each.get(20, TimeUnit.SECONDS)).getCause());
            }
            assertFalse(log.isDurable(behind));
            assertEquals(1, log.segmentFiles().size(), "rolled past what was lost");
        }
    }

    @Test
    @DisplayName("a producer whose record an earlier force covered is told that, whoever fails after it")
    void aCoveredWaiterIsNotToldOfAFailure() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            java.util.concurrent.CountDownLatch parked = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
            log.awaitDurable(log.append(record(0)), outcome -> {
                parked.countDown();
                try {
                    go.await(20, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(parked.await(20, TimeUnit.SECONDS));

            // Both wait on a committer that is not looking, and the first is covered meanwhile.
            CompletableFuture<String> covered = new CompletableFuture<>();
            CompletableFuture<String> lost = new CompletableFuture<>();
            long first = log.append(record(1));
            log.awaitDurable(first, outcome -> covered.complete(String.valueOf(outcome)));
            log.syncThrough(first);
            FailingDisk.refusingAWrite(log, 0);
            log.awaitDurable(log.append(record(2)), outcome -> lost.complete(String.valueOf(outcome)));
            go.countDown();
            assertEquals("null", covered.get(20, TimeUnit.SECONDS));
            assertTrue(lost.get(20, TimeUnit.SECONDS).contains(FailingDisk.REASON));
        }
    }

    @Test
    @DisplayName("a producer waiting to be called back is told, and one that asks afterwards is too")
    void waitersAreTold() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 1);
            FailingDisk.refusingAWrite(log, 0);
            CompletableFuture<Throwable> told = new CompletableFuture<>();
            log.awaitDurable(log.append(record(1)), told::complete);
            assertInstanceOf(IOException.class, told.get(20, TimeUnit.SECONDS));

            CompletableFuture<Throwable> later = new CompletableFuture<>();
            log.awaitDurable(1, later::complete);
            assertInstanceOf(IOException.class, later.getNow(null));
            List<Throwable> covered = new ArrayList<>();
            log.awaitDurable(0, covered::add);
            assertEquals(1, covered.size());
            assertNull(covered.get(0), "its record was on the disk before anything failed");
        }
    }

    @Test
    @DisplayName("moving to a new segment is a write like any other")
    void aFailedRollIsTheLastWrite() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            FailingDisk.refusingAForce(log);
            assertThrows(IOException.class, log::roll);
            assertRefusesEverything(log);
        }
        assertEquals(List.of(0L, 1L), afterARestart());
    }

    @Test
    @DisplayName("what a roll had forced is kept when the segment after it cannot be made")
    void aRollThatFailsHalfWay() throws Exception {
        Path inTheWay = directory.resolve(String.format("log-%020d.seg", 3));
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            log.append(record(2));
            Files.createDirectory(inTheWay);
            assertThrows(IOException.class, log::roll);
            assertRefusesEverything(log);
        }
        Files.delete(inTheWay);
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
    }

    @Test
    @DisplayName("a truncation that fails leaves a log that refuses, not one that is half open")
    void aFailedTruncationIsTheLastWrite() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 4);
            FailingDisk.refusingAForce(log);
            assertThrows(IOException.class, () -> log.truncateFrom(2));
            assertRefusesEverything(log);
        }
        assertEquals(List.of(0L, 1L, 2L, 3L), afterARestart());
    }

    @Test
    @DisplayName("nor does one that fails with the file already closed")
    void aTruncationThatFailsHalfWay() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            log.roll();
            write(log, 2, 4);
            log.roll();
            write(log, 4, 6);
            // The one in the middle is no longer a segment, which is found once the last is gone.
            Files.write(log.segmentFiles().get(1), "not a segment of anybody's log".getBytes());
            assertThrows(IOException.class, () -> log.truncateFrom(1));
            assertRefusesEverything(log);
        }
    }

    @Test
    @DisplayName("nor a reset, nor a segment that cannot be created")
    void aFailedResetAndAFailedCreation() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            write(log, 0, 2);
            FailingDisk.refusingAWrite(log, 0);
            log.append(record(2));
            assertThrows(IOException.class, () -> log.resetTo(50));
            assertRefusesEverything(log);
        }
        Path elsewhere = Files.createDirectory(directory.resolve("elsewhere"));
        try (WriteAheadLog log = WriteAheadLog.open(elsewhere, WriteAheadLog.Config.durable())) {
            log.recover((location, record) -> { });
            write(log, 0, 2);
            Files.createDirectory(elsewhere.resolve(String.format("log-%020d.seg", 2)));
            assertThrows(IOException.class, log::roll);
            assertRefusesEverything(log);
        }
    }

    @Test
    @DisplayName("a policy that does not force refuses too, from the append that failed onwards")
    void aLogThatDoesNotForceRefusesToo() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.NEVER, 1 << 20)) {
            write(log, 0, 3);
            FailingDisk.refusingAWrite(log, 5);
            assertThrows(IOException.class, () -> log.append(record(3)));
            assertRefusesEverything(log);
            assertThrows(IOException.class, log::sync);
            assertThrows(IOException.class, () -> log.syncThrough(0));
        }
        assertEquals(List.of(0L, 1L, 2L), afterARestart());
    }

    @Test
    @DisplayName("a background flush that fails is found by the next append")
    void aFailedBackgroundFlushIsFound() throws Exception {
        try (WriteAheadLog log = open(SyncPolicy.INTERVAL, 1 << 20)) {
            CompletableFuture<IOException> told = new CompletableFuture<>();
            log.onFailure(told::complete);
            FailingDisk.refusingAForce(log);
            log.append(record(0));
            assertEquals(FailingDisk.REASON, told.get(20, TimeUnit.SECONDS).getMessage());
            assertRefusesEverything(log);
            // Many periods. A flush that tried again would succeed, and call the record safe.
            Thread.sleep(200);
            assertEquals(0, log.forceCount());
            assertThrows(IOException.class, () -> log.readEncodedFrom(0, 10, 1 << 20));
        }
    }

    @Test
    @DisplayName("whoever asks to be told of a failure is told once, or at once if it is too late")
    void theFailureIsAnnounced() throws Exception {
        try (WriteAheadLog log = durableLog()) {
            List<IOException> told = new ArrayList<>();
            log.onFailure(told::add);
            write(log, 0, 2);
            assertEquals(List.of(), told);
            FailingDisk.refusingAWrite(log, 0);
            log.append(record(2));
            assertThrows(IOException.class, log::sync);
            assertThrows(IOException.class, log::sync);
            assertThrows(IOException.class, () -> log.append(record(3)));
            assertEquals(1, told.size());

            List<IOException> late = new ArrayList<>();
            log.onFailure(late::add);
            assertEquals(told, late);
        }
    }

    private interface Failing {
        void run() throws IOException;
    }

    private static CompletableFuture<Void> inBackground(Failing work) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                work.run();
                done.complete(null);
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return done;
    }
}
