package com.ministream.stream.operators;

import com.ministream.stream.functions.KeySelector;
import com.ministream.stream.functions.ProcessJoinFunction;
import com.ministream.stream.runtime.StreamOperator;
import com.ministream.stream.runtime.StreamRecord;
import com.ministream.stream.runtime.TimerService;
import com.ministream.stream.runtime.Triggerable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Joins two keyed streams on event time. A left record at time t matches every right record with
 * the same key and a time from t + lower to t + upper, both ends included. Each match is handed
 * to the join function once, whichever side arrives first, with the later of the two times.
 *
 * Both sides are buffered per key, sorted by time. A left record can only match right records up
 * to t + upper, so once the watermark reaches that time it is dropped from the buffer. A right
 * record at time s can only match left records up to s - lower, so it is dropped once the
 * watermark reaches that. This keeps the buffers as small as the bounds allow.
 *
 * A record at or before the watermark is late. Its partners may already be gone, so it is
 * dropped and counted instead of joined. Buffers and cleanup timers go into checkpoints.
 */
public final class IntervalJoinOperator<K, A, B, OUT> extends StreamOperator<OUT>
        implements Triggerable<K, IntervalJoinOperator.Cleanup> {

    /** Which buffered time to drop for a key when the timer fires. */
    public record Cleanup(boolean left, long timestamp) implements Serializable {
    }

    private record Snapshot<K, A, B>(HashMap<K, TreeMap<Long, ArrayList<A>>> left,
                                     HashMap<K, TreeMap<Long, ArrayList<B>>> right,
                                     ArrayList<TimerService.Timer<K, Cleanup>> timers) implements Serializable {
    }

    private final KeySelector<A, K> leftKey;
    private final KeySelector<B, K> rightKey;
    private final long lower;
    private final long upper;
    private final ProcessJoinFunction<A, B, OUT> function;

    private HashMap<K, TreeMap<Long, ArrayList<A>>> left = new HashMap<>();
    private HashMap<K, TreeMap<Long, ArrayList<B>>> right = new HashMap<>();
    private TimerService<K, Cleanup> timers;
    private AtomicLong lateDropped;
    private AtomicLong joined;

    public IntervalJoinOperator(KeySelector<A, K> leftKey, KeySelector<B, K> rightKey, long lowerMs, long upperMs,
                                ProcessJoinFunction<A, B, OUT> function) {
        if (lowerMs > upperMs) {
            throw new IllegalArgumentException("the lower bound must not be after the upper bound");
        }
        this.leftKey = leftKey;
        this.rightKey = rightKey;
        this.lower = lowerMs;
        this.upper = upperMs;
        this.function = function;
    }

    @Override
    public void open() {
        timers = new TimerService<>(this);
        lateDropped = ctx.counter("lateRecordsDropped");
        joined = ctx.counter("pairsJoined");
    }

    @Override
    @SuppressWarnings("unchecked")
    public void processElement(int input, StreamRecord<?> record) throws Exception {
        if (!record.hasTimestamp()) {
            throw new IllegalStateException("interval joins need timestamps on both inputs");
        }
        long ts = record.timestamp();
        long watermark = ctx.currentWatermark();
        if (watermark != Long.MIN_VALUE && ts <= watermark) {
            lateDropped.incrementAndGet();
            return;
        }
        if (input == 0) {
            A a = (A) record.value();
            K key = leftKey.getKey(a);
            left.computeIfAbsent(key, k -> new TreeMap<>()).computeIfAbsent(ts, t -> new ArrayList<>()).add(a);
            TreeMap<Long, ArrayList<B>> candidates = right.get(key);
            if (candidates != null) {
                for (Map.Entry<Long, ArrayList<B>> e : candidates.subMap(ts + lower, true, ts + upper, true).entrySet()) {
                    for (B b : e.getValue()) {
                        emit(a, b, Math.max(ts, e.getKey()));
                    }
                }
            }
            timers.register(ts + upper, key, new Cleanup(true, ts));
        } else {
            B b = (B) record.value();
            K key = rightKey.getKey(b);
            right.computeIfAbsent(key, k -> new TreeMap<>()).computeIfAbsent(ts, t -> new ArrayList<>()).add(b);
            TreeMap<Long, ArrayList<A>> candidates = left.get(key);
            if (candidates != null) {
                for (Map.Entry<Long, ArrayList<A>> e : candidates.subMap(ts - upper, true, ts - lower, true).entrySet()) {
                    for (A a : e.getValue()) {
                        emit(a, b, Math.max(ts, e.getKey()));
                    }
                }
            }
            timers.register(ts - lower, key, new Cleanup(false, ts));
        }
    }

    private void emit(A a, B b, long timestamp) throws Exception {
        joined.incrementAndGet();
        function.processElement(a, b, value -> ctx.collect(value, timestamp));
    }

    @Override
    public void onEventTime(long time, K key, Cleanup cleanup) {
        TreeMap<Long, ? extends List<?>> buffer = cleanup.left() ? left.get(key) : right.get(key);
        if (buffer == null) {
            return;
        }
        buffer.remove(cleanup.timestamp());
        if (buffer.isEmpty()) {
            (cleanup.left() ? left : right).remove(key);
        }
    }

    @Override
    public void processWatermark(long watermark) throws Exception {
        timers.advanceTo(watermark);
        ctx.emitWatermark(watermark);
    }

    /** Records waiting in both buffers, for tests and metrics. */
    public int buffered() {
        int n = 0;
        for (TreeMap<Long, ArrayList<A>> m : left.values()) for (List<A> l : m.values()) n += l.size();
        for (TreeMap<Long, ArrayList<B>> m : right.values()) for (List<B> l : m.values()) n += l.size();
        return n;
    }

    @Override
    public Object snapshotState(long checkpointId) {
        return new Snapshot<>(left, right, timers.snapshot());
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restoreState(Object saved) {
        Snapshot<K, A, B> s = (Snapshot<K, A, B>) saved;
        left = s.left();
        right = s.right();
        timers.restore(s.timers());
    }
}
