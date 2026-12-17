package com.ministream.storage;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * One file of a partition log, holding a contiguous run of offsets starting at baseOffset.
 *
 * A segment is a {@code .log} file of encoded records plus an {@link OffsetIndex}. Only the
 * newest segment of a partition takes appends, and the {@link PartitionLog} makes sure only one
 * thread appends at a time. Reads can run at the same time as an append. A reader takes a
 * snapshot of {@code size} and never reads past it, and {@code size} only moves forward after
 * the bytes are fully written, so a reader never sees half a record.
 */
public final class LogSegment implements Closeable {

    private final long baseOffset;
    private final Path logPath;
    private final FileChannel log;
    private final OffsetIndex index;
    private final int indexIntervalBytes;

    private volatile int size;
    private volatile long nextOffset;
    private volatile long lastModifiedMs;
    private int bytesSinceLastIndexEntry;

    private LogSegment(long baseOffset, Path logPath, FileChannel log, OffsetIndex index, int indexIntervalBytes) {
        this.baseOffset = baseOffset;
        this.logPath = logPath;
        this.log = log;
        this.index = index;
        this.indexIntervalBytes = indexIntervalBytes;
    }

    static Path logFile(Path dir, long baseOffset) {
        return dir.resolve(String.format("%020d.log", baseOffset));
    }

    static Path indexFile(Path dir, long baseOffset) {
        return dir.resolve(String.format("%020d.index", baseOffset));
    }

    /**
     * Opens or creates the segment that starts at baseOffset.
     *
     * With recover set, every record is rescanned and checked, the index is rebuilt, and
     * anything after the last good record is cut off. That is what happens to the newest
     * segment after a crash. Without it, the saved index is trusted if it looks consistent,
     * and only the bytes after its last entry are scanned to find the next offset.
     */
    public static LogSegment open(Path dir, long baseOffset, int indexIntervalBytes, boolean recover) throws IOException {
        Path logPath = logFile(dir, baseOffset);
        FileChannel log = FileChannel.open(logPath,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        OffsetIndex index = OffsetIndex.open(indexFile(dir, baseOffset), baseOffset);
        LogSegment segment = new LogSegment(baseOffset, logPath, log, index, indexIntervalBytes);
        segment.lastModifiedMs = Files.getLastModifiedTime(logPath).toMillis();

        int fileSize = Math.toIntExact(log.size());
        if (recover || !index.isConsistentWith(fileSize) || !segment.loadTail(fileSize)) {
            segment.recover();
        }
        return segment;
    }

    /**
     * Scans from the last index entry to the end of the file to find the next offset.
     * Returns false if anything there is not a clean run of records, so the caller does a full recovery.
     */
    private boolean loadTail(int fileSize) throws IOException {
        int start = index.lastPosition();
        ScanResult scan = scan(start, fileSize, start == 0 ? baseOffset : -1, false);
        if (scan.validEnd != fileSize) {
            return false;
        }
        size = fileSize;
        nextOffset = scan.lastOffset < 0 ? baseOffset : scan.lastOffset + 1;
        bytesSinceLastIndexEntry = fileSize - start;
        return true;
    }

    /**
     * Rescans the whole segment, rebuilds the index, and truncates the file after the last
     * valid record. Returns how many bytes were cut off.
     */
    public int recover() throws IOException {
        int fileSize = Math.toIntExact(log.size());
        index.clear();
        bytesSinceLastIndexEntry = 0;
        ScanResult scan = scan(0, fileSize, baseOffset, true);
        if (scan.validEnd < fileSize) {
            log.truncate(scan.validEnd);
            log.force(true);
        }
        size = scan.validEnd;
        nextOffset = scan.lastOffset < 0 ? baseOffset : scan.lastOffset + 1;
        return fileSize - scan.validEnd;
    }

    private record ScanResult(int validEnd, long lastOffset) {
    }

    /**
     * Walks records from a position, stopping at the first one that is cut short, fails its
     * checksum, or breaks the offset sequence. When expectedFirst is -1 the first offset is not
     * checked, which is used when starting from an index entry in the middle of the file.
     */
    private ScanResult scan(int from, int end, long expectedFirst, boolean rebuildIndex) throws IOException {
        int position = from;
        long expected = expectedFirst;
        long lastOffset = -1;
        ByteBuffer header = ByteBuffer.allocate(LogRecord.HEADER_SIZE);
        while (end - position >= LogRecord.HEADER_SIZE) {
            header.clear();
            readFully(header, position);
            long offset = header.getLong(0);
            int length = header.getInt(8);
            if (length < LogRecord.MIN_BODY_SIZE || length > end - position - LogRecord.HEADER_SIZE) {
                break;
            }
            if (expected >= 0 && offset != expected) {
                break;
            }
            ByteBuffer record = ByteBuffer.allocate(LogRecord.HEADER_SIZE + length);
            readFully(record, position);
            record.flip();
            try {
                LogRecord.readFrom(record);
            } catch (CorruptRecordException e) {
                break;
            }
            if (rebuildIndex) {
                maybeIndex(offset, position, record.capacity());
            }
            lastOffset = offset;
            expected = offset + 1;
            position += record.capacity();
        }
        return new ScanResult(position, lastOffset);
    }

    private void maybeIndex(long offset, int position, int recordSize) throws IOException {
        if (bytesSinceLastIndexEntry >= indexIntervalBytes) {
            index.append(offset, position);
            bytesSinceLastIndexEntry = 0;
        }
        bytesSinceLastIndexEntry += recordSize;
    }

    /**
     * Appends records whose offsets must continue exactly from nextOffset.
     * All records go out in one write so a batch lands together.
     */
    void append(List<LogRecord> records) throws IOException {
        if (records.isEmpty()) {
            return;
        }
        int total = 0;
        long expected = nextOffset;
        for (LogRecord r : records) {
            if (r.offset() != expected) {
                throw new IllegalArgumentException("expected offset " + expected + " but got " + r.offset());
            }
            expected++;
            total = Math.addExact(total, r.sizeInBytes());
        }
        int start = size;
        Math.addExact(start, total); // a segment cannot grow past 2 GB
        ByteBuffer buf = ByteBuffer.allocate(total);
        for (LogRecord r : records) {
            maybeIndex(r.offset(), start + buf.position(), r.sizeInBytes());
            r.writeTo(buf);
        }
        buf.flip();
        long at = start;
        while (buf.hasRemaining()) {
            at += log.write(buf, at);
        }
        // Publish the new size before nextOffset. A reader that sees the new nextOffset
        // and an old size just returns fewer records, which is fine.
        size = start + total;
        nextOffset = expected;
        lastModifiedMs = System.currentTimeMillis();
    }

    /**
     * Reads records starting at startOffset, up to about maxBytes. At least one record comes
     * back if one exists, even if it is bigger than maxBytes, so a large record never blocks a
     * consumer forever. Returns an empty list if startOffset is at or past the end of this segment.
     */
    public List<LogRecord> read(long startOffset, int maxBytes) throws IOException {
        int end = size;
        if (startOffset >= nextOffset) {
            return List.of();
        }
        int position = Math.max(0, index.lookup(startOffset));
        ByteBuffer header = ByteBuffer.allocate(LogRecord.HEADER_SIZE);
        int firstLength = -1;
        while (end - position >= LogRecord.HEADER_SIZE) {
            header.clear();
            readFully(header, position);
            if (header.getLong(0) >= startOffset) {
                firstLength = header.getInt(8);
                break;
            }
            position += LogRecord.HEADER_SIZE + header.getInt(8);
        }
        if (firstLength < 0) {
            return List.of();
        }

        int firstSize = LogRecord.HEADER_SIZE + firstLength;
        int toRead = Math.min(end - position, Math.max(maxBytes, firstSize));
        ByteBuffer buf = ByteBuffer.allocate(toRead);
        readFully(buf, position);
        buf.flip();

        List<LogRecord> out = new ArrayList<>();
        while (buf.remaining() >= LogRecord.HEADER_SIZE) {
            int length = buf.getInt(buf.position() + 8);
            if (buf.remaining() < LogRecord.HEADER_SIZE + length) {
                break;
            }
            out.add(LogRecord.readFrom(buf));
        }
        return out;
    }

    private void readFully(ByteBuffer buf, long position) throws IOException {
        long at = position + buf.position();
        while (buf.hasRemaining()) {
            int n = log.read(buf, at);
            if (n < 0) {
                throw new EOFException("unexpected end of " + logPath + " at " + at);
            }
            at += n;
        }
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long nextOffset() {
        return nextOffset;
    }

    public int size() {
        return size;
    }

    public long lastModifiedMs() {
        return lastModifiedMs;
    }

    int indexEntryCount() {
        return index.entryCount();
    }

    public void flush() throws IOException {
        log.force(false);
        index.flush();
    }

    @Override
    public void close() throws IOException {
        try {
            log.close();
        } finally {
            index.close();
        }
    }

    public void delete() throws IOException {
        close();
        Files.deleteIfExists(logPath);
        index.delete();
    }
}
