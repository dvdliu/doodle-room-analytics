package com.ministream.stream.connectors;

/** Where a source reader sends records, along with the split each came from. */
public interface ReaderOutput<T> {
    void collect(T value, String split) throws InterruptedException;
}
