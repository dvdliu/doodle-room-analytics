package com.ministream.storage;

/**
 * Settings for one partition log.
 *
 * @param segmentBytes          roll to a new segment once the active one would pass this size
 * @param indexIntervalBytes    write an index entry about every this many bytes of log data
 * @param retentionBytes        delete old segments once the log is bigger than this, or -1 for no limit
 * @param retentionMs           delete segments last written more than this long ago, or -1 for no limit
 * @param flushIntervalMessages fsync after this many appended records, or 0 to leave it to the broker's flush timer
 */
public record LogConfig(
        int segmentBytes,
        int indexIntervalBytes,
        long retentionBytes,
        long retentionMs,
        int flushIntervalMessages) {

    public LogConfig {
        if (segmentBytes <= 0) {
            throw new IllegalArgumentException("segmentBytes must be positive");
        }
        if (indexIntervalBytes <= 0) {
            throw new IllegalArgumentException("indexIntervalBytes must be positive");
        }
        if (flushIntervalMessages < 0) {
            throw new IllegalArgumentException("flushIntervalMessages cannot be negative");
        }
    }

    public static LogConfig defaults() {
        return new LogConfig(64 * 1024 * 1024, 4096, -1, -1, 0);
    }

    /** The same settings with retention turned off, used for internal topics. */
    public LogConfig withoutRetention() {
        return new LogConfig(segmentBytes, indexIntervalBytes, -1, -1, flushIntervalMessages);
    }
}
