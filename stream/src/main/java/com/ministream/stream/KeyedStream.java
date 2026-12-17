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
