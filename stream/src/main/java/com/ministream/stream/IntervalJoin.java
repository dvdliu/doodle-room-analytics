package com.ministream.stream;

import com.ministream.stream.functions.ProcessJoinFunction;
import com.ministream.stream.operators.IntervalJoinOperator;
import com.ministream.stream.runtime.Transformation;

import java.time.Duration;

/**
 * Joins two keyed streams on event time.
 *
 * <pre>
 * attempts.keyBy(Attempt::turnId)
 *     .intervalJoin(turnsEnded.keyBy(TurnEnded::turnId))
 *     .between(Duration.ZERO, Duration.ofMinutes(2))
 *     .process((attempt, ended, out) -&gt; out.collect(...));
 * </pre>
 *
 * Each left record at time t is paired with every right record with the same key whose time is
 * between t + lower and t + upper. Bounds can be negative, to match right records before t.
 */
public final class IntervalJoin<K, A, B> {

    private final KeyedStream<K, A> left;
    private final KeyedStream<K, B> right;
    private Long lowerMs;
    private Long upperMs;

    IntervalJoin(KeyedStream<K, A> left, KeyedStream<K, B> right) {
        this.left = left;
        this.right = right;
    }

    public IntervalJoin<K, A, B> between(Duration lower, Duration upper) {
        if (lower.compareTo(upper) > 0) {
            throw new IllegalArgumentException("the lower bound must not be after the upper bound");
        }
        this.lowerMs = lower.toMillis();
        this.upperMs = upper.toMillis();
        return this;
    }

    public <OUT> DataStream<OUT> process(ProcessJoinFunction<A, B, OUT> function) {
        if (lowerMs == null) {
            throw new IllegalStateException("set the time bounds with between first");
        }
        if (left.env != right.env) {
            throw new IllegalArgumentException("both streams must come from the same environment");
        }
        long lower = lowerMs;
        long upper = upperMs;
        Transformation t = left.env.addOperator("IntervalJoin",
                () -> new IntervalJoinOperator<>(left.keySelector(), right.keySelector(), lower, upper, function),
                new Transformation.Input(left.transformation, left.tag, Transformation.Exchange.HASH, left.keySelector()),
                new Transformation.Input(right.transformation, right.tag, Transformation.Exchange.HASH, right.keySelector()));
        return new DataStream<>(left.env, t, null);
    }
}
