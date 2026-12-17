package com.ministream.stream.functions;

/** Turns one matched pair from an interval join into zero or more results. */
@FunctionalInterface
public interface ProcessJoinFunction<A, B, OUT> {
    void processElement(A left, B right, Collector<OUT> out) throws Exception;
}
