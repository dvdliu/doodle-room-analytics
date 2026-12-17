package com.ministream.stream.runtime;

import com.ministream.stream.OutputTag;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs one operator by hand, without threads or queues, so a test controls exactly when each
 * record and watermark arrives.
 */
public final class OperatorHarness<OUT> {

    private final StreamOperator<OUT> operator;
    public final List<StreamRecord<OUT>> output = new ArrayList<>();
    public final Map<String, List<StreamRecord<?>>> sideOutputs = new HashMap<>();
    public final List<Long> emittedWatermarks = new ArrayList<>();
    public final Map<String, AtomicLong> counters = new HashMap<>();
    private long watermark = Long.MIN_VALUE;

    public OperatorHarness(StreamOperator<OUT> operator) throws Exception {
        this.operator = operator;
        operator.setup(new OperatorContext<>() {
            public void collect(OUT value, long timestamp) {
                output.add(new StreamRecord<>(value, timestamp));
            }

            public <X> void collect(OutputTag<X> tag, X value, long timestamp) {
                sideOutputs.computeIfAbsent(tag.id(), k -> new ArrayList<>()).add(new StreamRecord<>(value, timestamp));
            }

            public void emitWatermark(long wm) {
                emittedWatermarks.add(wm);
            }

            public long currentWatermark() {
                return watermark;
            }

            public int subtaskIndex() {
                return 0;
            }

            public int parallelism() {
                return 1;
            }

            public AtomicLong counter(String name) {
                return counters.computeIfAbsent(name, k -> new AtomicLong());
            }
        });
        operator.open();
    }

    public void element(Object value, long timestamp) throws Exception {
        element(0, value, timestamp);
    }

    /** Sends a record to one input of a two-input operator, 0 for the left and 1 for the right. */
    public void element(int input, Object value, long timestamp) throws Exception {
        operator.processElement(input, new StreamRecord<>(value, timestamp));
    }

    public void watermark(long wm) throws Exception {
        watermark = wm;
        operator.processWatermark(wm);
    }

    public long counter(String name) {
        AtomicLong c = counters.get(name);
        return c == null ? 0 : c.get();
    }

    public List<OUT> values() {
        List<OUT> out = new ArrayList<>();
        for (StreamRecord<OUT> r : output) out.add(r.value());
        return out;
    }

    public void clear() {
        output.clear();
    }
}
