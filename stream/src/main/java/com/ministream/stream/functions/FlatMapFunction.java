package com.ministream.stream.functions;

/** Turns each input into zero or more outputs. */
@FunctionalInterface
public interface FlatMapFunction<T, R> {
    void flatMap(T value, Collector<R> out) throws Exception;
}
