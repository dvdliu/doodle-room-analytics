package com.ministream.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Stream;

/**
 * The full log for one topic partition, made of segments ordered by base offset.
 *
 * Appends go to the newest segment and roll to a new one when it fills up. Retention deletes
 * whole segments from the old end, so the earliest offset is always the first segment's base.
 *
 * One lock covers appends, rolls, and retention. Reads do not take it. They look up segments
 * in a concurrent map, and if retention closes a segment in the middle of a read the read
 * just tries again and sees the updated map.
 */
public final class PartitionLog implements Closeable {

    /** Written on a clean close. If it is missing at startup, the newest segment is rescanned. */
    static final String CLEAN_SHUTDOWN_FILE = ".clean_shutdown";

    private final Path dir;
    private final LogConfig config;
    private final Runnable onAppend;
    private final ConcurrentSkipListMap<Long, LogSegment> segments = new ConcurrentSkipListMap<>();
    private final Object appendLock = new Object();
    private volatile LogSegment active;
    private int unflushedMessages;

    private PartitionLog(Path dir, LogConfig config, Runnable onAppend) {
        this.dir = dir;
        this.config = config;
        this.onAppend = onAppend;
    }

    public static PartitionLog open(Path dir, LogConfig config) throws IOException {
        return open(dir, config, () -> { });
    }

    /**
     * Opens the log in dir, creating it if needed. onAppend runs after every append, and the
     * broker uses it to wake up consumers that are long polling.
     */
    public static PartitionLog open(Path dir, LogConfig config, Runnable onAppend) throws IOException {
        Files.createDirectories(dir);
        PartitionLog log = new PartitionLog(dir, config, onAppend);
        Path marker = dir.resolve(CLEAN_SHUTDOWN_FILE);
        boolean clean = Files.exists(marker);
        Files.deleteIfExists(marker);

        List<Long> baseOffsets = new ArrayList<>();
        try (Stream<Path> files = Files.list(dir)) {
            files.map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(".log"))
                    .forEach(name -> baseOffsets.add(Long.parseLong(name.substring(0, name.length() - 4))));
        }
        baseOffsets.sort(null);

        for (int i = 0; i < baseOffsets.size(); i++) {
            boolean newest = i == baseOffsets.size() - 1;
            LogSegment segment = LogSegment.open(dir, baseOffsets.get(i), config.indexIntervalBytes(), newest && !clean);
            log.segments.put(segment.baseOffset(), segment);
        }
        if (log.segments.isEmpty()) {
            log.segments.put(0L, LogSegment.open(dir, 0, config.indexIntervalBytes(), false));
        }
        log.active = log.segments.lastEntry().getValue();
        return log;
    }

    /** Appends a batch and returns the offset given to its first record. */
    public long append(List<NewRecord> batch) throws IOException {
        if (batch.isEmpty()) {
            throw new IllegalArgumentException("cannot append an empty batch");
        }
        long baseOffset;
        synchronized (appendLock) {
            long now = System.currentTimeMillis();
            baseOffset = active.nextOffset();
            List<LogRecord> records = new ArrayList<>(batch.size());
            int bytes = 0;
            long offset = baseOffset;
            for (NewRecord r : batch) {
                LogRecord record = new LogRecord(offset++, r.timestamp() < 0 ? now : r.timestamp(), r.key(), r.value());
                bytes += record.sizeInBytes();
                records.add(record);
            }
            if (active.size() > 0 && (long) active.size() + bytes > config.segmentBytes()) {
                roll(baseOffset);
            }
            active.append(records);
            unflushedMessages += records.size();
            if (config.flushIntervalMessages() > 0 && unflushedMessages >= config.flushIntervalMessages()) {
                active.flush();
                unflushedMessages = 0;
            }
        }
        onAppend.run();
        return baseOffset;
    }

    private void roll(long newBaseOffset) throws IOException {
        active.flush();
        LogSegment next = LogSegment.open(dir, newBaseOffset, config.indexIntervalBytes(), false);
        segments.put(newBaseOffset, next);
        active = next;
    }

    /**
     * Reads records starting at offset, up to about maxBytes. Returns an empty list when offset
     * equals the log end offset, meaning the reader is caught up. Throws
     * OffsetOutOfRangeException when the offset was deleted by retention or is past the end.
     */
    public List<LogRecord> read(long offset, int maxBytes) throws IOException {
        for (int attempt = 0; ; attempt++) {
            long start = logStartOffset();
            long end = logEndOffset();
            if (offset < start || offset > end) {
                throw new OffsetOutOfRangeException("offset " + offset + " is outside [" + start + ", " + end + "] in " + dir);
            }
            if (offset == end) {
                return List.of();
            }
            try {
                Map.Entry<Long, LogSegment> entry = segments.floorEntry(offset);
                while (entry != null) {
                    List<LogRecord> records = entry.getValue().read(offset, maxBytes);
                    if (!records.isEmpty()) {
                        return records;
                    }
                    entry = segments.higherEntry(entry.getKey());
                }
                return List.of();
            } catch (ClosedChannelException e) {
                // Retention deleted the segment under us. Look again.
                if (attempt >= 3) {
                    throw e;
                }
            }
        }
    }

    public long logStartOffset() {
        return segments.firstKey();
    }

    /** The offset the next appended record will get. */
    public long logEndOffset() {
        return active.nextOffset();
    }

    public long sizeInBytes() {
        long total = 0;
        for (LogSegment s : segments.values()) {
            total += s.size();
        }
        return total;
    }

    public int segmentCount() {
        return segments.size();
    }

    /**
     * Deletes old segments that are over the size limit or older than the age limit.
     * The active segment is never deleted. Returns how many segments were removed.
     */
    public int enforceRetention(long nowMs) throws IOException {
        synchronized (appendLock) {
            int deleted = 0;
            long total = sizeInBytes();
            while (segments.size() > 1) {
                LogSegment oldest = segments.firstEntry().getValue();
                // Like Kafka, only delete a segment if the log is still at least retentionBytes without it.
                boolean overSize = config.retentionBytes() >= 0 && total - oldest.size() >= config.retentionBytes();
                boolean tooOld = config.retentionMs() >= 0 && nowMs - oldest.lastModifiedMs() > config.retentionMs();
                if (!overSize && !tooOld) {
                    break;
                }
                segments.remove(oldest.baseOffset());
                total -= oldest.size();
                oldest.delete();
                deleted++;
            }
            return deleted;
        }
    }

    public void flush() throws IOException {
        synchronized (appendLock) {
            active.flush();
            unflushedMessages = 0;
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (appendLock) {
            active.flush();
            for (LogSegment s : segments.values()) {
                s.close();
            }
            Files.write(dir.resolve(CLEAN_SHUTDOWN_FILE), new byte[0]);
        }
    }

    public Path dir() {
        return dir;
    }
}
