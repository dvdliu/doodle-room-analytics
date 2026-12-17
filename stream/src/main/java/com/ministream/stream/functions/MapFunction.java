package com.ministream.stream.functions;

/** Turns each input into exactly one output. Must not change its input, since it may be shared. */
@FunctionalInterface
public interface MapFunction<T, R> {
    R map(T value) throws Exception;
}
