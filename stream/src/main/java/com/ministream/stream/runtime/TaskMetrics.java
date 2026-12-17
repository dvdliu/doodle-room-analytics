package com.ministream.stream.runtime;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Live counters for one subtask. Safe to read from any thread while the job runs. */
public final class TaskMetrics {

    public final String operator;
    public final int subtask;
    final AtomicLong recordsIn = new AtomicLong();
    final AtomicLong recordsOut = new AtomicLong();
    volatile long watermark = Long.MIN_VALUE;
    final Map<String, AtomicLong> counters = new ConcurrentHashMap<>();

    TaskMetrics(String operator, int subtask) {
        this.operator = operator;
        this.subtask = subtask;
    }

    public long recordsIn() {
        return recordsIn.get();
    }

    public long recordsOut() {
        return recordsOut.get();
    }

    public long watermark() {
        return watermark;
    }

    public Map<String, Long> counters() {
        Map<String, Long> out = new TreeMap<>();
        counters.forEach((k, v) -> out.put(k, v.get()));
        return out;
    }

    @Override
    public String toString() {
        String wm = watermark == Long.MIN_VALUE ? "none" : watermark == Long.MAX_VALUE ? "end" : Long.toString(watermark);
        return String.format("%s[%d] in=%d out=%d watermark=%s %s", operator, subtask, recordsIn(), recordsOut(), wm,
                counters.isEmpty() ? "" : counters());
    }
}
