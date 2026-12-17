package com.ministream.stream.windows;

import java.time.Duration;
import java.util.Collection;
import java.util.List;

/**
 * Windows that last as long as records keep coming. Each record opens a window from its time to
 * its time plus the gap, and windows of the same key that overlap merge into one. A session ends
 * once there is a gap with no records.
 */
public final class EventTimeSessionWindows implements WindowAssigner {

    private final long gap;

    private EventTimeSessionWindows(long gap) {
        if (gap <= 0) {
            throw new IllegalArgumentException("session gap must be positive");
        }
        this.gap = gap;
    }

    public static EventTimeSessionWindows withGap(Duration gap) {
        return new EventTimeSessionWindows(gap.toMillis());
    }

    @Override
    public Collection<TimeWindow> assignWindows(long timestamp) {
        return List.of(new TimeWindow(timestamp, timestamp + gap));
    }

    @Override
    public boolean isMerging() {
        return true;
    }

    @Override
    public String toString() {
        return "Session(gap " + gap + "ms)";
    }
}
