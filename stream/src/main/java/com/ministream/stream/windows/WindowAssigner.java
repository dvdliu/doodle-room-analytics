package com.ministream.stream.windows;

import java.util.Collection;

/** Decides which windows a record with a given event time belongs to. */
public interface WindowAssigner {

    Collection<TimeWindow> assignWindows(long timestamp);

    /** True for session windows, which grow and merge as records arrive. */
    default boolean isMerging() {
        return false;
    }
}
