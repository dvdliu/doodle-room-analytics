package com.ministream.stream.windows;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Fixed size windows that start every slide, so they overlap and a record lands in size / slide
 * windows. A 5 minute window every 30 seconds gives a rolling count that updates twice a minute.
 */
public final class SlidingEventTimeWindows implements WindowAssigner {

    private final long size;
    private final long slide;

    private SlidingEventTimeWindows(long size, long slide) {
        if (size <= 0 || slide <= 0) {
            throw new IllegalArgumentException("size and slide must be positive");
        }
        this.size = size;
        this.slide = slide;
    }

    public static SlidingEventTimeWindows of(Duration size, Duration slide) {
        return new SlidingEventTimeWindows(size.toMillis(), slide.toMillis());
    }

    @Override
    public Collection<TimeWindow> assignWindows(long timestamp) {
        List<TimeWindow> windows = new ArrayList<>();
        long lastStart = timestamp - Math.floorMod(timestamp, slide);
        for (long start = lastStart; start > timestamp - size; start -= slide) {
            windows.add(new TimeWindow(start, start + size));
        }
        return windows;
    }

    @Override
    public String toString() {
        return "Sliding(" + size + "ms every " + slide + "ms)";
    }
}
