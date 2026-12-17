package com.ministream.storage;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LogRecordTest {

    @Test
    void roundTripsKeyValueAndNulls() {
        LogRecord[] records = {
                new LogRecord(7, 123L, "k".getBytes(StandardCharsets.UTF_8), "hello".getBytes(StandardCharsets.UTF_8)),
                new LogRecord(8, 456L, null, "no key".getBytes(StandardCharsets.UTF_8)),
                new LogRecord(9, 789L, null, null),
                new LogRecord(10, 0L, new byte[0], new byte[0]),
        };
        for (LogRecord r : records) {
            ByteBuffer buf = ByteBuffer.allocate(r.sizeInBytes());
            r.writeTo(buf);
            assertEquals(0, buf.remaining());
            buf.flip();
            assertEquals(r, LogRecord.readFrom(buf));
            assertEquals(0, buf.remaining());
        }
    }

    @Test
    void flippedBitFailsChecksum() {
        LogRecord r = new LogRecord(1, 2, "key".getBytes(StandardCharsets.UTF_8), "value".getBytes(StandardCharsets.UTF_8));
        ByteBuffer buf = ByteBuffer.allocate(r.sizeInBytes());
        r.writeTo(buf);
        int last = buf.capacity() - 1;
        buf.put(last, (byte) (buf.get(last) ^ 1));
        buf.flip();
        assertThrows(CorruptRecordException.class, () -> LogRecord.readFrom(buf));
    }

    @Test
    void truncatedRecordIsRejected() {
        LogRecord r = new LogRecord(1, 2, null, "value".getBytes(StandardCharsets.UTF_8));
        ByteBuffer buf = ByteBuffer.allocate(r.sizeInBytes());
        r.writeTo(buf);
        buf.flip();
        buf.limit(buf.limit() - 3);
        assertThrows(CorruptRecordException.class, () -> LogRecord.readFrom(buf));
    }
}
