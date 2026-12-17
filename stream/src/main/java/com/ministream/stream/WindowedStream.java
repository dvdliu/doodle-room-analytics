package com.ministream.stream;

import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.windows.WindowAssigner;
import com.ministream.stream.windows.WindowOperator;

import java.time.Duration;

/** A keyed stream cut into event-time windows. Finish it with aggregate. */
public final class WindowedStream<K, T> {

    private final KeyedStream<K, T> input;
    private final WindowAssigner assigner;
    private long allowedLatenessMs;
    private OutputTag<T> lateTag;

    WindowedStream(KeyedStream<K, T> input, WindowAssigner assigner) {
        this.input = input;
        this.assigner = assigner;
    }

    /**
     * Keeps each window's state this long after it fires. Late records in that time update the
     * window, and it fires again. Zero by default.
     */
    public WindowedStream<K, T> allowedLateness(Duration lateness) {
        this.allowedLatenessMs = lateness.toMillis();
        return this;
    }

    /** Sends records that arrive too late for any window to this side output instead of dropping them. */
    public WindowedStream<K, T> sideOutputLateData(OutputTag<T> tag) {
        this.lateTag = tag;
        return this;
    }

    public <ACC, R> DataStream<WindowResult<K, R>> aggregate(AggregateFunction<T, ACC, R> fn) {
        long lateness = allowedLatenessMs;
        OutputTag<T> tag = lateTag;
        return input.then("Window(" + assigner + ")",
                () -> new WindowOperator<>(input.keySelector(), assigner, fn, lateness, tag));
    }
}
