package com.ministream.stream.functions;

/**
 * Folds the records of a window into an accumulator, one record at a time, so a window never
 * has to keep its records around.
 *
 * merge is needed for session windows, where two windows can grow into each other and their
 * accumulators have to be combined.
 */
public interface AggregateFunction<IN, ACC, OUT> {

    ACC createAccumulator();

    /** Adds one record. May update the accumulator in place and return it. */
    ACC add(IN value, ACC accumulator);

    OUT getResult(ACC accumulator);

    ACC merge(ACC a, ACC b);
}
