package com.ministream.stream.connectors;

/** Where a job's results go. Each parallel sink subtask gets its own writer. */
public interface Sink<T> {
    SinkWriter<T> createWriter(int subtask, int parallelism) throws Exception;
}
