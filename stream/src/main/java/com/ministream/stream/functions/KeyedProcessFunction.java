package com.ministream.stream.functions;

import com.ministream.stream.OutputTag;
import com.ministream.stream.state.MapState;
import com.ministream.stream.state.ValueState;

import java.time.Duration;

/**
 * Handles a keyed stream one record at a time, with per key state and event-time timers. This
 * is the general tool for logic that windows do not cover, like remembering which event ids a
 * key has seen.
 *
 * Each parallel subtask gets its own instance, made by the supplier passed to process, so
 * state handles can be kept in fields set up in open.
 *
 * <pre>
 * class Dedupe extends KeyedProcessFunction&lt;String, Event, Event&gt; {
 *     private ValueState&lt;Boolean&gt; seen;
 *
 *     public void open(StateContext state) {
 *         seen = state.valueState("seen", Duration.ofMinutes(10));
 *     }
 *
 *     public void processElement(Event e, Context&lt;String, Event&gt; ctx) {
 *         if (seen.value() == null) {
 *             seen.update(true);
 *             ctx.collect(e);
 *         }
 *     }
 * }
 * </pre>
 */
public abstract class KeyedProcessFunction<K, IN, OUT> {

    /** Creates state handles. Call it from open. */
    public interface StateContext {
        <T> ValueState<T> valueState(String name, Duration ttl);

        <UK, UV> MapState<UK, UV> mapState(String name, Duration ttl);

        default <T> ValueState<T> valueState(String name) {
            return valueState(name, null);
        }

        default <UK, UV> MapState<UK, UV> mapState(String name) {
            return mapState(name, null);
        }
    }

    /** What a function can see and do while it handles a record or a timer. */
    public interface Context<K, OUT> {
        K currentKey();

        /** The event time of the record, or of the timer that fired. */
        long timestamp();

        long currentWatermark();

        /** Calls onTimer for the current key once the watermark reaches time. */
        void registerEventTimeTimer(long time);

        void deleteEventTimeTimer(long time);

        /** Sends a result with the current timestamp. */
        void collect(OUT value);

        <X> void output(OutputTag<X> tag, X value);

        /** A named counter shown in the job's metrics, like duplicates dropped. */
        java.util.concurrent.atomic.AtomicLong counter(String name);
    }

    public void open(StateContext state) throws Exception {
    }

    public abstract void processElement(IN value, Context<K, OUT> ctx) throws Exception;

    public void onTimer(long time, Context<K, OUT> ctx) throws Exception {
    }
}
