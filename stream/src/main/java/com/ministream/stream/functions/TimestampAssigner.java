package com.ministream.stream.functions;

/** Reads a record's event time in epoch milliseconds. */
@FunctionalInterface
public interface TimestampAssigner<T> {
    long extractTimestamp(T value);
}
