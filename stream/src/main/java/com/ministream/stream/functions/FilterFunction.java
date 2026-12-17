package com.ministream.stream.functions;

/** Keeps an input when it returns true. */
@FunctionalInterface
public interface FilterFunction<T> {
    boolean filter(T value) throws Exception;
}
