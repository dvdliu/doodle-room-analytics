package com.ministream.stream.functions;

/** Where a function sends its outputs. */
@FunctionalInterface
public interface Collector<T> {
    void collect(T value);
}
