package com.ministream.stream.state;

/** One value per key. Reads and writes go to the key of the record being processed. */
public interface ValueState<T> {

    /** The value for the current key, or null if there is none or it has expired. */
    T value();

    void update(T value);

    void clear();
}
