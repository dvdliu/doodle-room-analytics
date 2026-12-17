package com.ministream.stream.connectors;

import java.util.ArrayList;
import java.util.List;

/** Keeps every record in memory so a test can look at the results. Shared by all sink subtasks. */
public final class CollectSink<T> implements Sink<T> {

    private final List<T> values = new ArrayList<>();

    @Override
    public SinkWriter<T> createWriter(int subtask, int parallelism) {
        return (value, timestamp) -> {
            synchronized (values) {
                values.add(value);
            }
        };
    }

    public List<T> values() {
        synchronized (values) {
            return new ArrayList<>(values);
        }
    }
}
