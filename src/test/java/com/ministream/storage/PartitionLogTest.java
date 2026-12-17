package com.ministream.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionLogTest {

    @TempDir
    Path dir;

    private static final LogConfig SMALL_SEGMENTS = new LogConfig(2_000, 256, -1, -1, 0);

    private static List<NewRecord> batch(int count, String prefix) {
        List<NewRecord> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            out.add(new NewRecord(-1, null, (prefix + i + "-padding-padding").getBytes(StandardCharsets.UTF_8)));
        }
        return out;
    }

    /** Reads every record from offset to the end of the log. */
    private static List<LogRecord> readAll(PartitionLog log, long from) throws IOException {
        List<LogRecord> out = new ArrayList<>();
        long offset = from;
        while (offset < log.logEndOffset()) {
            List<LogRecord> chunk = log.read(offset, 500);
            out.addAll(chunk);
            offset = chunk.get(chunk.size() - 1).offset() + 1;
        }
        return out;
    }

    @Test
    void offsetsAreSequentialAcrossBatchesAndSegments() throws IOException {
        try (PartitionLog log = PartitionLog.open(dir, SMALL_SEGMENTS)) {
            long expectedBase = 0;
            for (int b = 0; b < 30; b++) {
                assertEquals(expectedBase, log.append(batch(10, "b" + b + "-")));
                expectedBase += 10;
            }
            assertTrue(log.segmentCount() > 5, "small segments should have rolled several times");

            List<LogRecord> all = readAll(log, 0);
            assertEquals(300, all.size());
            for (int i = 0; i < all.size(); i++) {
                assertEquals(i, all.get(i).offset());
            }
        }
    }

    @Test
    void reopenAfterCleanCloseKeepsEverything() throws IOException {
        try (PartitionLog log = PartitionLog.open(dir, SMALL_SEGMENTS)) {
            log.append(batch(100, "x"));
        }
        assertTrue(Files.exists(dir.resolve(PartitionLog.CLEAN_SHUTDOWN_FILE)));
        try (PartitionLog log = PartitionLog.open(dir, SMALL_SEGMENTS)) {
            assertFalse(Files.exists(dir.resolve(PartitionLog.CLEAN_SHUTDOWN_FILE)), "marker is cleared while open");
            assertEquals(100, log.logEndOffset());
            assertEquals(100, readAll(log, 0).size());
            assertEquals(100, log.append(batch(1, "y")));
        }
    }

    @Test
    void reopenAfterCrashRecoversTheNewestSegment() throws IOException {
        PartitionLog crashed = PartitionLog.open(dir, SMALL_SEGMENTS);
        crashed.append(batch(100, "x"));
        crashed.flush();
        // No close, so there is no clean shutdown marker. Leave the files open like a killed process would.
        try (PartitionLog log = PartitionLog.open(dir, SMALL_SEGMENTS)) {
            assertEquals(100, log.logEndOffset());
            assertEquals(100, readAll(log, 0).size());
        }
    }

    @Test
    void outOfRangeReadsThrowAndTheEndReturnsEmpty() throws IOException {
        try (PartitionLog log = PartitionLog.open(dir, SMALL_SEGMENTS)) {
            log.append(batch(5, "x"));
            assertEquals(List.of(), log.read(5, 1000));
            assertThrows(OffsetOutOfRangeException.class, () -> log.read(6, 1000));
            assertThrows(OffsetOutOfRangeException.class, () -> log.read(-1, 1000));
        }
    }

    @Test
    void sizeRetentionDeletesOldSegmentsButNeverTheActiveOne() throws IOException {
        LogConfig config = new LogConfig(2_000, 256, 5_000, -1, 0);
        try (PartitionLog log = PartitionLog.open(dir, config)) {
            for (int i = 0; i < 40; i++) {
                log.append(batch(10, "r" + i + "-"));
            }
            long before = log.sizeInBytes();
            int deleted = log.enforceRetention(System.currentTimeMillis());
            assertTrue(deleted > 0);
            assertTrue(log.sizeInBytes() < before);
            assertTrue(log.sizeInBytes() >= 5_000, "retention keeps at least retentionBytes");
            assertTrue(log.logStartOffset() > 0);
            assertThrows(OffsetOutOfRangeException.class, () -> log.read(0, 100));
            assertEquals(400 - log.logStartOffset(), readAll(log, log.logStartOffset()).size());
        }
    }

    @Test
    void timeRetentionDeletesStaleSegments() throws IOException {
        LogConfig config = new LogConfig(2_000, 256, -1, 60_000, 0);
        try (PartitionLog log = PartitionLog.open(dir, config)) {
            for (int i = 0; i < 20; i++) {
                log.append(batch(10, "r" + i + "-"));
            }
            int segments = log.segmentCount();
            assertEquals(0, log.enforceRetention(System.currentTimeMillis()));
            // Pretend an hour has passed. Every segment but the active one goes.
            assertEquals(segments - 1, log.enforceRetention(System.currentTimeMillis() + 3_600_000));
            assertEquals(1, log.segmentCount());
        }
    }

    @Test
    void readersRunWhileAWriterAppends() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SMALL_SEGMENTS)) {
            ExecutorService pool = Executors.newFixedThreadPool(3);
            Future<?> writer = pool.submit(() -> {
                for (int i = 0; i < 500; i++) {
                    log.append(batch(4, "w" + i + "-"));
                }
                return null;
            });
            List<Future<Integer>> readers = new ArrayList<>();
            for (int r = 0; r < 2; r++) {
                readers.add(pool.submit(() -> {
                    long offset = 0;
                    while (offset < 2000) {
                        List<LogRecord> chunk = log.read(offset, 300);
                        for (LogRecord rec : chunk) {
                            assertEquals(offset, rec.offset());
                            offset++;
                        }
                    }
                    return (int) offset;
                }));
            }
            writer.get(30, TimeUnit.SECONDS);
            for (Future<Integer> reader : readers) {
                assertEquals(2000, reader.get(30, TimeUnit.SECONDS));
            }
            pool.shutdown();
        }
    }
}
