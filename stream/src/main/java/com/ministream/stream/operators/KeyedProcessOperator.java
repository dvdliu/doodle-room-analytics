package com.ministream.stream.operators;

import com.ministream.stream.OutputTag;
import com.ministream.stream.functions.KeyedProcessFunction;
import com.ministream.stream.functions.KeySelector;
import com.ministream.stream.runtime.StreamOperator;
import com.ministream.stream.runtime.StreamRecord;
import com.ministream.stream.runtime.TimerService;
import com.ministream.stream.runtime.Triggerable;
import com.ministream.stream.state.KeyedStateBackend;
import com.ministream.stream.state.MapState;
import com.ministream.stream.state.ValueState;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Runs a KeyedProcessFunction. Before each record or timer it sets the state backend's current
 * key, so the function's state handles read and write that key's state. State and timers both go
 * into checkpoints. Expired state is swept about once a second.
 */
public final class KeyedProcessOperator<K, IN, OUT> extends StreamOperator<OUT> implements Triggerable<K, String> {

    private static final String USER_TIMERS = "user";
    private static final long CLEANUP_INTERVAL_MS = 1000;

    private record Snapshot(Serializable state, ArrayList<? extends Serializable> timers) implements Serializable {
    }

    private final KeySelector<IN, K> keySelector;
    private final KeyedProcessFunction<K, IN, OUT> function;
    private final LongSupplier clock;
    private KeyedStateBackend<K> backend;
    private TimerService<K, String> timers;
    private long timestamp;
    private long lastCleanup;
    private AtomicLong expired;
    private AtomicLong keys;

    public KeyedProcessOperator(KeySelector<IN, K> keySelector, KeyedProcessFunction<K, IN, OUT> function) {
        this(keySelector, function, System::currentTimeMillis);
    }

    /** With a clock of your own, so tests can move time forward to expire state. */
    public KeyedProcessOperator(KeySelector<IN, K> keySelector, KeyedProcessFunction<K, IN, OUT> function, LongSupplier clock) {
        this.keySelector = keySelector;
        this.function = function;
        this.clock = clock;
    }

    @Override
    public void open() throws Exception {
        backend = new KeyedStateBackend<>(clock);
        timers = new TimerService<>(this);
        expired = ctx.counter("expiredStateEntries");
        keys = ctx.counter("stateKeys");
        lastCleanup = clock.getAsLong();
        function.open(new KeyedProcessFunction.StateContext() {
            public <T> ValueState<T> valueState(String name, Duration ttl) {
                return backend.valueState(name, ttl);
            }

            public <UK, UV> MapState<UK, UV> mapState(String name, Duration ttl) {
                return backend.mapState(name, ttl);
            }
        });
    }

    private final KeyedProcessFunction.Context<K, OUT> context = new KeyedProcessFunction.Context<>() {
        public K currentKey() {
            return backend.currentKey();
        }

        public long timestamp() {
            return timestamp;
        }

        public long currentWatermark() {
            return ctx.currentWatermark();
        }

        public void registerEventTimeTimer(long time) {
            timers.register(time, backend.currentKey(), USER_TIMERS);
        }

        public void deleteEventTimeTimer(long time) {
            timers.delete(time, backend.currentKey(), USER_TIMERS);
        }

        public void collect(OUT value) {
            ctx.collect(value, timestamp);
        }

        public <X> void output(OutputTag<X> tag, X value) {
            ctx.collect(tag, value, timestamp);
        }

        public AtomicLong counter(String name) {
            return ctx.counter(name);
        }
    };

    @Override
    @SuppressWarnings("unchecked")
    public void processElement(int input, StreamRecord<?> record) throws Exception {
        IN value = (IN) record.value();
        backend.setCurrentKey(keySelector.getKey(value));
        timestamp = record.timestamp();
        function.processElement(value, context);
    }

    @Override
    public void onEventTime(long time, K key, String namespace) throws Exception {
        backend.setCurrentKey(key);
        timestamp = time;
        function.onTimer(time, context);
    }

    @Override
    public void processWatermark(long watermark) throws Exception {
        timers.advanceTo(watermark);
        ctx.emitWatermark(watermark);
    }

    @Override
    public void onProcessingTime(long nowMillis) {
        long now = clock.getAsLong();
        if (now - lastCleanup >= CLEANUP_INTERVAL_MS) {
            lastCleanup = now;
            expired.addAndGet(backend.cleanupExpired());
            keys.set(backend.keyCount());
        }
    }

    /** Runs the expiry sweep right away, for tests. */
    public int cleanupNow() {
        int n = backend.cleanupExpired();
        expired.addAndGet(n);
        return n;
    }

    public int keyCount() {
        return backend.keyCount();
    }

    @Override
    public Object snapshotState(long checkpointId) {
        return new Snapshot(backend.snapshot(), timers.snapshot());
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restoreState(Object saved) {
        Snapshot s = (Snapshot) saved;
        backend.restore(s.state());
        timers.restore((java.util.List<TimerService.Timer<K, String>>) s.timers());
    }
}
