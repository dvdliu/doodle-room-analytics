package com.ministream.stream.connectors;

/** Writes one sink subtask's records. */
public interface SinkWriter<T> extends AutoCloseable {

    void write(T value, long timestamp) throws Exception;

    /** Makes sure everything written so far has really been delivered. Called when input ends. */
    default void flush() throws Exception {
    }

    @Override
    default void close() throws Exception {
    }
}
