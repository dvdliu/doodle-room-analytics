package com.ministream.stream;

import com.ministream.stream.connectors.Sink;
import com.ministream.stream.functions.FilterFunction;
import com.ministream.stream.functions.FlatMapFunction;
import com.ministream.stream.functions.KeySelector;
import com.ministream.stream.functions.MapFunction;
import com.ministream.stream.runtime.Operators;
import com.ministream.stream.runtime.StreamOperator;
import com.ministream.stream.runtime.Transformation;

import java.util.function.Supplier;

/**
 * A stream of records, described but not yet running. Each call adds an operator to the job and
 * returns the stream of its output. Functions passed in must not change their input records,
 * since a record can be shared by more than one downstream operator.
 */
public class DataStream<T> {

    protected final StreamEnvironment env;
    protected final Transformation transformation;
    /** Which output of the transformation this stream is, or null for its main output. */
    protected final OutputTag<?> tag;

    DataStream(StreamEnvironment env, Transformation transformation, OutputTag<?> tag) {
        this.env = env;
        this.transformation = transformation;
        this.tag = tag;
    }

    public <R> DataStream<R> map(MapFunction<T, R> fn) {
        return then("Map", () -> Operators.map(fn));
    }

    public DataStream<T> filter(FilterFunction<T> fn) {
        return then("Filter", () -> Operators.filter(fn));
    }

    public <R> DataStream<R> flatMap(FlatMapFunction<T, R> fn) {
        return then("FlatMap", () -> Operators.flatMap(fn));
    }

    /**
     * Groups the stream by key. Every record with the same key goes to the same parallel
     * subtask of the next operator, so that subtask can keep the key's state.
     */
    public <K> KeyedStream<K, T> keyBy(KeySelector<T, K> key) {
        return new KeyedStream<>(this, key);
    }

    /** Spreads records evenly over the next operator's subtasks, for when the input is lopsided. */
    public DataStream<T> rebalance() {
        return then("Rebalance", () -> Operators.map(v -> v), Transformation.Exchange.REBALANCE, null);
    }

    public DataStreamSink<T> sinkTo(Sink<T> sink) {
        Transformation t = env.addOperator("Sink", () -> Operators.sink(sink),
                new Transformation.Input(transformation, tag, exchange(), exchangeKey()));
        return new DataStreamSink<>(t);
    }

    /**
     * Adds a custom operator. The supplier is called once per parallel subtask, so each subtask
     * gets its own operator instance and its own state.
     */
    public <R> DataStream<R> transform(String name, Supplier<? extends StreamOperator<R>> operator) {
        return then(name, operator::get);
    }

    /** The records this stream's operator sent to a side output, such as late window data. */
    public <X> DataStream<X> getSideOutput(OutputTag<X> sideTag) {
        return new DataStream<>(env, transformation, sideTag);
    }

    /** Sets how many parallel subtasks run the operator that produces this stream. */
    public DataStream<T> setParallelism(int n) {
        if (tag != null) {
            throw new IllegalStateException("set the parallelism on the operator, not on its side output");
        }
        transformation.parallelism = n;
        return this;
    }

    public DataStream<T> name(String name) {
        transformation.name = name;
        return this;
    }

    /** How the next operator's input is partitioned. A keyed stream hashes on its key. */
    Transformation.Exchange exchange() {
        return Transformation.Exchange.FORWARD;
    }

    KeySelector<?, ?> exchangeKey() {
        return null;
    }

    <R> DataStream<R> then(String name, Supplier<StreamOperator<?>> factory) {
        return then(name, factory, exchange(), exchangeKey());
    }

    <R> DataStream<R> then(String name, Supplier<StreamOperator<?>> factory, Transformation.Exchange exchange, KeySelector<?, ?> key) {
        Transformation t = env.addOperator(name, factory, new Transformation.Input(transformation, tag, exchange, key));
        return new DataStream<>(env, t, null);
    }
}
