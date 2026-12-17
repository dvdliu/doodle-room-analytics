package com.ministream.stream.runtime;

import com.ministream.stream.OutputTag;

/** What an operator can see and do while running inside a subtask. */
public interface OperatorContext<OUT> {

    /** Sends a record on the main output. */
    void collect(OUT value, long timestamp);

    /** Sends a record on a side output, like late data from a window. */
    <X> void collect(OutputTag<X> tag, X value, long timestamp);

    /** Sends a watermark to every downstream subtask. */
    void emitWatermark(long watermark);

    /** The watermark this subtask has reached, the minimum over its active input channels. */
    long currentWatermark();

    int subtaskIndex();

    int parallelism();

    /** A named counter shown in the job's metrics, like late records dropped. */
    java.util.concurrent.atomic.AtomicLong counter(String name);
}
