package com.ministream.storage;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.CRC32C;

/**
 * One record stored in a partition log, along with its on-disk encoding.
 *
 * <pre>
 * offset       int64
 * length       int32   bytes that follow this field
 * crc          int32   CRC32C of everything after this field
 * timestamp    int64
 * keyLength    int32   -1 for a null key
 * key          bytes
 * valueLength  int32   -1 for a null value
 * value        bytes
 * </pre>
 *
 * The offset and length come first so a reader can skip over a record after reading only 12
 * bytes. The CRC covers the rest, so a torn write at the end of a file is caught on recovery.
 */
public record LogRecord(long offset, long timestamp, byte[] key, byte[] value) {

    /** Size of the offset and length fields that start every record. */
    public static final int HEADER_SIZE = 12;

    /** Smallest possible body, with a null key and a null value. */
    static final int MIN_BODY_SIZE = 4 + 8 + 4 + 4;

    public int sizeInBytes() {
        return HEADER_SIZE + bodySize();
    }

    int bodySize() {
        return MIN_BODY_SIZE + length(key) + length(value);
    }

    public void writeTo(ByteBuffer buf) {
        buf.putLong(offset);
        buf.putInt(bodySize());
        int crcPosition = buf.position();
        buf.putInt(0);
        int start = buf.position();
        buf.putLong(timestamp);
        putBytes(buf, key);
        putBytes(buf, value);
        buf.putInt(crcPosition, crc(buf, start, buf.position()));
    }

    /**
     * Reads one record starting at the buffer's position and moves the position past it.
     * Throws CorruptRecordException if the record is cut short or fails its checksum.
     */
    public static LogRecord readFrom(ByteBuffer buf) {
        if (buf.remaining() < HEADER_SIZE) {
            throw new CorruptRecordException("record header is cut short");
        }
        long offset = buf.getLong();
        int length = buf.getInt();
        if (length < MIN_BODY_SIZE || length > buf.remaining()) {
            throw new CorruptRecordException("bad record length " + length + " at offset " + offset);
        }
        int start = buf.position();
        int end = start + length;
        int storedCrc = buf.getInt();
        if (crc(buf, start + 4, end) != storedCrc) {
            throw new CorruptRecordException("checksum mismatch at offset " + offset);
        }
        long timestamp = buf.getLong();
        byte[] key = getBytes(buf, end);
        byte[] value = getBytes(buf, end);
        if (buf.position() != end) {
            throw new CorruptRecordException("record length does not match its fields at offset " + offset);
        }
        return new LogRecord(offset, timestamp, key, value);
    }

    private static int crc(ByteBuffer buf, int from, int to) {
        CRC32C crc = new CRC32C();
        ByteBuffer view = buf.duplicate();
        view.limit(to).position(from);
        crc.update(view);
        return (int) crc.getValue();
    }

    private static int length(byte[] b) {
        return b == null ? 0 : b.length;
    }

    private static void putBytes(ByteBuffer buf, byte[] b) {
        if (b == null) {
            buf.putInt(-1);
        } else {
            buf.putInt(b.length);
            buf.put(b);
        }
    }

    private static byte[] getBytes(ByteBuffer buf, int end) {
        if (end - buf.position() < 4) {
            throw new CorruptRecordException("field length is cut short");
        }
        int len = buf.getInt();
        if (len == -1) {
            return null;
        }
        if (len < 0 || len > end - buf.position()) {
            throw new CorruptRecordException("bad field length " + len);
        }
        byte[] out = new byte[len];
        buf.get(out);
        return out;
    }

    // Records hold arrays, so compare them by content instead of by reference.
    @Override
    public boolean equals(Object o) {
        return o instanceof LogRecord r
                && offset == r.offset
                && timestamp == r.timestamp
                && Arrays.equals(key, r.key)
                && Arrays.equals(value, r.value);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * Long.hashCode(offset) + Arrays.hashCode(key)) + Arrays.hashCode(value);
    }

    @Override
    public String toString() {
        return "LogRecord(offset=" + offset + ", timestamp=" + timestamp
                + ", key=" + length(key) + "B, value=" + length(value) + "B)";
    }
}
