package com.ministream.stream;

import com.ministream.stream.functions.KeySelector;
import com.ministream.stream.runtime.Transformation;


/**
 * A stream grouped by key. Whatever operator comes next receives its input hash partitioned on
 * the key, so all records for a key land on the same subtask.
 */
public class KeyedStream<K, T> extends DataStream<T> {

    private final KeySelector<T, K> key;

    KeyedStream(DataStream<T> input, KeySelector<T, K> key) {
        super(input.env, input.transformation, input.tag);
        this.key = key;
    }

    public KeySelector<T, K> keySelector() {
        return key;
    }

    /**
     * Runs a KeyedProcessFunction on each record, with per key state and timers. The supplier is
     * called once per parallel subtask, as in process(MyFunction::new), so no two subtasks share
     * a function instance or its state handles.
     */
    public <R> DataStream<R> process(java.util.function.Supplier<? extends com.ministream.stream.functions.KeyedProcessFunction<K, T, R>> function) {
        return then("KeyedProcess", () -> new com.ministream.stream.operators.KeyedProcessOperator<>(key, function.get()));
    }

    /**
     * Joins this stream with another keyed stream on key and event time. Both keys must be of the
     * same type and equal for records that should match.
     */
    public <B> IntervalJoin<K, T, B> intervalJoin(KeyedStream<K, B> other) {
        return new IntervalJoin<>(this, other);
    }

    /** Cuts each key's records into event-time windows. */
    public WindowedStream<K, T> window(com.ministream.stream.windows.WindowAssigner assigner) {
        return new WindowedStream<>(this, assigner);
    }

    @Override
    Transformation.Exchange exchange() {
        return Transformation.Exchange.HASH;
    }

    @Override
    KeySelector<?, ?> exchangeKey() {
        return key;
    }
}
