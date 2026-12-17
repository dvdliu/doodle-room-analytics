package com.ministream.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogSegmentTest {

    @TempDir
    Path dir;

    private static List<LogRecord> records(long from, int count, int valueSize) {
        List<LogRecord> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            byte[] value = new byte[valueSize];
            String tag = "v" + (from + i);
            byte[] tagBytes = tag.getBytes(StandardCharsets.UTF_8);
            System.arraycopy(tagBytes, 0, value, 0, Math.min(tagBytes.length, valueSize));
            out.add(new LogRecord(from + i, 1000 + i, ("k" + (from + i)).getBytes(StandardCharsets.UTF_8), value));
        }
        return out;
    }

    @Test
    void appendAndReadFromAnyOffset() throws IOException {
        try (LogSegment seg = LogSegment.open(dir, 100, 256, false)) {
            List<LogRecord> written = records(100, 500, 50);
            seg.append(written);
            assertEquals(600, seg.nextOffset());
            assertTrue(seg.indexEntryCount() > 10, "expected a sparse index to be built");

            for (long start : new long[]{100, 101, 237, 499, 599}) {
                List<LogRecord> read = seg.read(start, 1_000_000);
                assertEquals(start, read.get(0).offset());
                assertEquals(written.subList((int) (start - 100), 500), read);
            }
            assertEquals(List.of(), seg.read(600, 1000));
        }
    }

    @Test
    void readRespectsMaxBytesButReturnsAtLeastOneRecord() throws IOException {
        try (LogSegment seg = LogSegment.open(dir, 0, 4096, false)) {
            List<LogRecord> written = records(0, 10, 100);
            seg.append(written);
            int one = written.get(0).sizeInBytes();

            assertEquals(3, seg.read(0, one * 3 + 5).size());
            assertEquals(1, seg.read(0, 1).size(), "a tiny maxBytes still returns one record");
        }
    }

    @Test
    void reopenFromIndexFindsTheEnd() throws IOException {
        try (LogSegment seg = LogSegment.open(dir, 0, 128, false)) {
            seg.append(records(0, 200, 30));
        }
        try (LogSegment seg = LogSegment.open(dir, 0, 128, false)) {
            assertEquals(200, seg.nextOffset());
            assertEquals(150, seg.read(150, 100).get(0).offset());
            seg.append(records(200, 1, 30));
            assertEquals(201, seg.nextOffset());
        }
    }

    @Test
    void recoveryCutsOffATornWrite() throws IOException {
        int goodSize;
        try (LogSegment seg = LogSegment.open(dir, 0, 128, false)) {
            seg.append(records(0, 50, 40));
            goodSize = seg.size();
        }
        // Simulate a crash in the middle of writing the next record.
        Path log = LogSegment.logFile(dir, 0);
        Files.write(log, new byte[]{0, 0, 0, 0, 0, 0, 0, 50, 0, 0, 0, 60, 1, 2, 3}, java.nio.file.StandardOpenOption.APPEND);

        try (LogSegment seg = LogSegment.open(dir, 0, 128, true)) {
            assertEquals(goodSize, seg.size());
            assertEquals(50, seg.nextOffset());
            assertEquals(goodSize, Files.size(log));
            seg.append(records(50, 1, 40));
            assertEquals(records(50, 1, 40), seg.read(50, 1000));
        }
    }

    @Test
    void recoveryStopsAtACorruptRecord() throws IOException {
        List<LogRecord> written = records(0, 20, 40);
        try (LogSegment seg = LogSegment.open(dir, 0, 128, false)) {
            seg.append(written);
        }
        // Flip a byte inside record 10. Records 10 and later are dropped.
        long corruptAt = 0;
        for (int i = 0; i < 10; i++) {
            corruptAt += written.get(i).sizeInBytes();
        }
        try (RandomAccessFile f = new RandomAccessFile(LogSegment.logFile(dir, 0).toFile(), "rw")) {
            f.seek(corruptAt + 30);
            int b = f.read();
            f.seek(corruptAt + 30);
            f.write(b ^ 0xFF);
        }
        try (LogSegment seg = LogSegment.open(dir, 0, 128, true)) {
            assertEquals(10, seg.nextOffset());
            assertEquals(written.subList(0, 10), seg.read(0, 1_000_000));
        }
    }

    @Test
    void indexPointingPastTheLogTriggersRecovery() throws IOException {
        try (LogSegment seg = LogSegment.open(dir, 0, 64, false)) {
            seg.append(records(0, 100, 30));
        }
        // Chop the log in half but leave the index alone, as if the index got flushed and the log did not.
        Path log = LogSegment.logFile(dir, 0);
        try (RandomAccessFile f = new RandomAccessFile(log.toFile(), "rw")) {
            f.setLength(f.length() / 2);
        }
        try (LogSegment seg = LogSegment.open(dir, 0, 64, false)) {
            long next = seg.nextOffset();
            assertTrue(next > 0 && next < 100, "expected a partial log but got next offset " + next);
            assertEquals(next - 1, seg.read(next - 1, 1000).get(0).offset());
        }
    }
}
