package com.ministream.stream.windows;

import java.time.Duration;
import java.util.Collection;
import java.util.List;

/** Fixed size windows that do not overlap, like every minute on the minute. */
public final class TumblingEventTimeWindows implements WindowAssigner {

    private final long size;
    private final long offset;

    private TumblingEventTimeWindows(long size, long offset) {
        if (size <= 0) {
            throw new IllegalArgumentException("window size must be positive");
        }
        this.size = size;
        this.offset = offset;
    }

    public static TumblingEventTimeWindows of(Duration size) {
        return new TumblingEventTimeWindows(size.toMillis(), 0);
    }

    /** Shifts the window boundaries, for example to start hourly windows at quarter past. */
    public static TumblingEventTimeWindows of(Duration size, Duration offset) {
        return new TumblingEventTimeWindows(size.toMillis(), offset.toMillis());
    }

    @Override
    public Collection<TimeWindow> assignWindows(long timestamp) {
        long start = timestamp - Math.floorMod(timestamp - offset, size);
        return List.of(new TimeWindow(start, start + size));
    }

    @Override
    public String toString() {
        return "Tumbling(" + size + "ms)";
    }
}
