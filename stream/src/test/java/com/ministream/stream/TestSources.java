package com.ministream.stream;

import com.ministream.stream.connectors.ReaderOutput;
import com.ministream.stream.connectors.Sink;
import com.ministream.stream.connectors.SinkWriter;
import com.ministream.stream.connectors.Source;
import com.ministream.stream.connectors.SourceReader;
import com.ministream.stream.runtime.StreamOperator;
import com.ministream.stream.runtime.StreamRecord;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** Sources, sinks, and operators shared by the stream engine tests. */
final class TestSources {

    private TestSources() {
    }

    /** A timestamped event, used where tests need event time. */
    record Event(String key, long time) {
    }

    /**
     * An endless source with one split per entry. Each split emits an event every tick, with its
     * own clock moving forward by step ms per event, until its stop count. A stopped split goes
     * quiet but the source keeps running.
     */
    static final class TickingSource implements Source<Event> {
        private final List<Long> steps;
        private final List<Integer> stopAfter;

        TickingSource(List<Long> steps, List<Integer> stopAfter) {
            this.steps = steps;
            this.stopAfter = stopAfter;
        }

        @Override
        public int maxParallelism() {
            return steps.size();
        }

        @Override
        public SourceReader<Event> createReader(int subtask, int parallelism) {
            List<Integer> mine = new ArrayList<>();
            for (int i = subtask; i < steps.size(); i += parallelism) mine.add(i);
            long[] clock = new long[steps.size()];
            int[] sent = new int[steps.size()];
            return new SourceReader<>() {
                public List<String> splits() {
                    List<String> names = new ArrayList<>();
                    for (int i : mine) names.add("s" + i);
                    return names;
                }

                public boolean pollNext(ReaderOutput<Event> out, long maxWaitMs) throws Exception {
                    Thread.sleep(5);
                    for (int i : mine) {
                        if (sent[i] < stopAfter.get(i)) {
                            clock[i] += steps.get(i);
                            sent[i]++;
                            out.collect(new Event("s" + i, clock[i]), "s" + i);
                        }
                    }
                    return true;
                }
            };
        }
    }

    /** Records each watermark it sees and passes records through. */
    static final class WatermarkRecorder<T> extends StreamOperator<T> {
        static final List<Long> SEEN = new CopyOnWriteArrayList<>();

        @Override
        @SuppressWarnings("unchecked")
        public void processElement(int input, StreamRecord<?> record) {
            ctx.collect((T) record.value(), record.timestamp());
        }

        @Override
        public void processWatermark(long watermark) {
            SEEN.add(watermark);
            ctx.emitWatermark(watermark);
        }

        static long latest() {
            return SEEN.isEmpty() ? Long.MIN_VALUE : SEEN.get(SEEN.size() - 1);
        }
    }

    /**
     * Acts like a transactional sink. Writes are pending until the checkpoint barrier reaches the
     * sink and flushes it, and only then are they kept. Whatever a failed attempt wrote after its
     * last checkpoint is thrown away with its writer, so the final result has to come from the
     * restored state and the replay alone. That makes lost state show up every time, instead of
     * being hidden by results the failed attempt happened to send before it crashed.
     */
    static final class CommittingSink<T> implements Sink<T> {
        final java.util.Set<T> committed = ConcurrentHashMap.newKeySet();

        public SinkWriter<T> createWriter(int subtask, int parallelism) {
            List<T> pending = new ArrayList<>();
            return new SinkWriter<>() {
                public void write(T value, long ts) {
                    pending.add(value);
                }

                public void flush() {
                    committed.addAll(pending);
                    pending.clear();
                }
            };
        }
    }

    /** Remembers which sink subtask saw each value. */
    static final class SubtaskSink<T> implements Sink<T> {
        final Map<T, List<Integer>> seenBy = new ConcurrentHashMap<>();

        public SinkWriter<T> createWriter(int subtask, int parallelism) {
            return (value, ts) -> seenBy.computeIfAbsent(value, k -> Collections.synchronizedList(new ArrayList<>())).add(subtask);
        }
    }
}
