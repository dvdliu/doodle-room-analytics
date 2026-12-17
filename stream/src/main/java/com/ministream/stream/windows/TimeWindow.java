package com.ministream.stream.windows;

/** A window of event time from start, inclusive, to end, exclusive, in epoch milliseconds. */
public record TimeWindow(long start, long end) implements java.io.Serializable {

    public TimeWindow {
        if (end <= start) {
            throw new IllegalArgumentException("a window must end after it starts");
        }
    }

    /** The last timestamp inside the window. It fires when the watermark reaches this. */
    public long maxTimestamp() {
        return end - 1;
    }

    /** True if the windows overlap or touch. Touching session windows count as one session. */
    public boolean intersects(TimeWindow other) {
        return start <= other.end && end >= other.start;
    }

    public TimeWindow cover(TimeWindow other) {
        return new TimeWindow(Math.min(start, other.start), Math.max(end, other.end));
    }
}
