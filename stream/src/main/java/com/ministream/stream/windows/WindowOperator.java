package com.ministream.stream.windows;

import com.ministream.stream.OutputTag;
import com.ministream.stream.WindowResult;
import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.functions.KeySelector;
import com.ministream.stream.runtime.StreamOperator;
import com.ministream.stream.runtime.StreamRecord;
import com.ministream.stream.runtime.TimerService;
import com.ministream.stream.runtime.Triggerable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Groups records by key and event-time window, folds them with an aggregate function, and emits
 * one result per key and window.
 *
 * Each window has two timers. The first, at the window's last timestamp, fires the result once
 * the watermark passes it. The second, allowedLateness later, deletes the window's state. A
 * record that arrives between the two is late but still counted, and the window fires again with
 * the new total. A record that arrives after the second timer has nowhere to go. It is counted
 * as dropped and sent to the late data side output if one was set.
 *
 * State is a map of key to window to accumulator, kept in memory for now. Milestone 4 makes it
 * part of checkpoints.
 */
public final class WindowOperator<K, IN, ACC, OUT> extends StreamOperator<WindowResult<K, OUT>>
        implements Triggerable<K, TimeWindow> {

    private final KeySelector<IN, K> keySelector;
    private final WindowAssigner assigner;
    private final AggregateFunction<IN, ACC, OUT> aggregate;
    private final long allowedLateness;
    private final OutputTag<IN> lateTag;

    private final Map<K, Map<TimeWindow, ACC>> state = new HashMap<>();
    private TimerService<K, TimeWindow> timers;
    private AtomicLong lateDropped;
    private AtomicLong lateFirings;

    public WindowOperator(KeySelector<IN, K> keySelector, WindowAssigner assigner, AggregateFunction<IN, ACC, OUT> aggregate,
                          long allowedLateness, OutputTag<IN> lateTag) {
        if (allowedLateness < 0) {
            throw new IllegalArgumentException("allowed lateness cannot be negative");
        }
        this.keySelector = keySelector;
        this.assigner = assigner;
        this.aggregate = aggregate;
        this.allowedLateness = allowedLateness;
        this.lateTag = lateTag;
    }

    @Override
    public void open() {
        timers = new TimerService<>(this);
        lateDropped = ctx.counter("lateRecordsDropped");
        lateFirings = ctx.counter("lateFirings");
    }

    @Override
    @SuppressWarnings("unchecked")
    public void processElement(int input, StreamRecord<?> record) throws Exception {
        if (!record.hasTimestamp()) {
            throw new IllegalStateException("event-time windows need timestamps. Give the source a "
                    + "WatermarkStrategy with a timestamp assigner.");
        }
        IN value = (IN) record.value();
        long ts = record.timestamp();
        K key = keySelector.getKey(value);
        long watermark = ctx.currentWatermark();
        Map<TimeWindow, ACC> windows = state.computeIfAbsent(key, k -> new HashMap<>());

        if (assigner.isMerging()) {
            addToSession(key, windows, value, ts, watermark);
        } else {
            boolean accepted = false;
            for (TimeWindow w : assigner.assignWindows(ts)) {
                if (isPastCleanup(w, watermark)) {
                    continue;
                }
                accepted = true;
                ACC acc = windows.get(w);
                acc = aggregate.add(value, acc == null ? aggregate.createAccumulator() : acc);
                windows.put(w, acc);
                registerTimers(key, w, watermark);
                if (w.maxTimestamp() <= watermark) {
                    fire(key, w, acc, true); // this window already fired, so send the update
                }
            }
            if (!accepted) {
                late(value, ts);
            }
        }
        if (windows.isEmpty()) {
            state.remove(key);
        }
    }

    private void addToSession(K key, Map<TimeWindow, ACC> windows, IN value, long ts, long watermark) throws Exception {
        TimeWindow merged = assigner.assignWindows(ts).iterator().next();
        List<TimeWindow> absorbed = new ArrayList<>();
        // Keep covering until nothing else overlaps, since one record can bridge two sessions.
        boolean grew = true;
        while (grew) {
            grew = false;
            for (TimeWindow w : windows.keySet()) {
                if (!absorbed.contains(w) && w.intersects(merged)) {
                    absorbed.add(w);
                    merged = merged.cover(w);
                    grew = true;
                }
            }
        }
        if (isPastCleanup(merged, watermark)) {
            late(value, ts);
            return;
        }
        ACC acc = aggregate.createAccumulator();
        for (TimeWindow w : absorbed) {
            acc = aggregate.merge(acc, windows.remove(w));
            deleteTimers(key, w);
        }
        acc = aggregate.add(value, acc);
        windows.put(merged, acc);
        registerTimers(key, merged, watermark);
        if (merged.maxTimestamp() <= watermark) {
            fire(key, merged, acc, true);
        }
    }

    @Override
    public void onEventTime(long time, K key, TimeWindow window) {
        Map<TimeWindow, ACC> windows = state.get(key);
        ACC acc = windows == null ? null : windows.get(window);
        if (acc == null) {
            return;
        }
        if (time == window.maxTimestamp()) {
            fire(key, window, acc, false);
        }
        if (time == cleanupTime(window)) {
            windows.remove(window);
            if (windows.isEmpty()) {
                state.remove(key);
            }
        }
    }

    /**
     * What a window subtask saves in a checkpoint. The timers are saved too, so a window that
     * already fired is not fired again after a restore.
     */
    private record Snapshot<K, ACC>(HashMap<K, Map<TimeWindow, ACC>> windows, ArrayList<TimerService.Timer<K, TimeWindow>> timers)
            implements java.io.Serializable {
    }

    @Override
    public Object snapshotState(long checkpointId) {
        return new Snapshot<>(new HashMap<>(state), timers.snapshot());
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restoreState(Object saved) {
        Snapshot<K, ACC> s = (Snapshot<K, ACC>) saved;
        state.clear();
        s.windows().forEach((key, windows) -> state.put(key, new HashMap<>(windows)));
        timers.restore(s.timers());
    }

    @Override
    public void processWatermark(long watermark) throws Exception {
        timers.advanceTo(watermark);
        ctx.emitWatermark(watermark);
    }

    private void fire(K key, TimeWindow window, ACC acc, boolean late) {
        if (late) {
            lateFirings.incrementAndGet();
        }
        ctx.collect(new WindowResult<>(key, window.start(), window.end(), aggregate.getResult(acc), late), window.maxTimestamp());
    }

    private void late(IN value, long ts) {
        lateDropped.incrementAndGet();
        if (lateTag != null) {
            ctx.collect(lateTag, value, ts);
        }
    }

    private long cleanupTime(TimeWindow w) {
        return w.maxTimestamp() + allowedLateness;
    }

    /** A window is gone once the watermark reaches its cleanup time. */
    private boolean isPastCleanup(TimeWindow w, long watermark) {
        return cleanupTime(w) <= watermark;
    }

    /**
     * A window that already fired gets no new fire timer, because a timer behind the watermark
     * would go off at the next watermark and fire the window a second time as if on time. Its
     * late updates are sent right away instead.
     */
    private void registerTimers(K key, TimeWindow w, long watermark) {
        if (w.maxTimestamp() > watermark) {
            timers.register(w.maxTimestamp(), key, w);
        }
        if (allowedLateness > 0) {
            timers.register(cleanupTime(w), key, w);
        }
    }

    private void deleteTimers(K key, TimeWindow w) {
        timers.delete(w.maxTimestamp(), key, w);
        timers.delete(cleanupTime(w), key, w);
    }

    /** Number of key and window pairs with live state, for tests and metrics. */
    public int openWindows() {
        return state.values().stream().mapToInt(Map::size).sum();
    }

    @Override
    public String toString() {
        return "Window(" + assigner + ")";
    }
}
