package com.ministream.stream.runtime;

/** One data record and its event time, or NO_TIMESTAMP if the source assigned none. */
public record StreamRecord<T>(T value, long timestamp) implements StreamElement {
    public static final long NO_TIMESTAMP = Long.MIN_VALUE;

    public boolean hasTimestamp() {
        return timestamp != NO_TIMESTAMP;
    }
}
