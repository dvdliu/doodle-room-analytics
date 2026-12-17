package com.ministream.stream.connectors;

/** Writes one sink subtask's records. */
public interface SinkWriter<T> extends AutoCloseable {

    void write(T value, long timestamp) throws Exception;

    /** Makes sure everything written so far has really been delivered. Called when input ends. */
    default void flush() throws Exception {
    }

    /**
     * Called about every 50 ms of wall clock time, whether records are arriving or not, for
     * writers that do time based work like committing what is pending.
     */
    default void onProcessingTime(long nowMillis) throws Exception {
    }

    @Override
    default void close() throws Exception {
    }
}
