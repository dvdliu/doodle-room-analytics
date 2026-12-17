package com.ministream.stream;

import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.connectors.Sink;
import com.ministream.stream.connectors.SinkWriter;
import com.ministream.stream.functions.KeyedProcessFunction;
import com.ministream.stream.runtime.JobHandle;
import com.ministream.stream.state.ValueState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Keyed state through the whole engine, including a failure and a restore from a checkpoint. */
class KeyedStateJobTest {

    @TempDir
    Path checkpoints;

    static final AtomicBoolean FAILED = new AtomicBoolean();

    record Sale(String store, long amount, int seq) {
    }

    /** A running total per store, sent after every sale. */
    static final class RunningTotal extends KeyedProcessFunction<String, Sale, Map.Entry<String, Long>> {
        private ValueState<Long> total;

        @Override
        public void open(StateContext state) {
            total = state.valueState("total");
        }

        @Override
        public void processElement(Sale s, Context<String, Map.Entry<String, Long>> ctx) {
            if (s.seq() == 3000 && FAILED.compareAndSet(false, true)) {
                throw new IllegalStateException("injected failure");
            }
            long t = (total.value() == null ? 0 : total.value()) + s.amount();
            total.update(t);
            ctx.collect(Map.entry(ctx.currentKey(), t));
        }
    }

    @Test
    void runningTotalsComeOutExactlyRightAfterAFailure() throws Exception {
        Map<String, List<Sale>> splits = new HashMap<>();
        Map<String, Long> expected = new HashMap<>();
        int seq = 0;
        for (int s = 0; s < 2; s++) {
            List<Sale> sales = new ArrayList<>();
            for (int i = 0; i < 2500; i++) {
                Sale sale = new Sale("store" + (i % 7), i % 13 + 1, seq++);
                sales.add(sale);
                expected.merge(sale.store(), sale.amount(), Long::sum);
            }
            splits.put("s" + s, sales);
        }

        // The last total sent for each store is its final total, like an upsert table.
        Map<String, Long> latest = new ConcurrentHashMap<>();
        Sink<Map.Entry<String, Long>> sink = (subtask, parallelism) -> (SinkWriter<Map.Entry<String, Long>>) (e, ts) -> latest.put(e.getKey(), e.getValue());

        StreamEnvironment env = StreamEnvironment.create().setParallelism(2)
                .enableCheckpointing(Duration.ofMillis(100), checkpoints)
                .setRestartStrategy(1, Duration.ofMillis(100));
        env.fromSource(CollectionSource.ofSplits(splits).throttled(25, 10), WatermarkStrategy.noWatermarks(), "sales")
                .keyBy(Sale::store)
                .process(RunningTotal::new)
                .sinkTo(sink).setParallelism(1);
        JobHandle job = env.execute("running totals");
        assertTrue(job.await(Duration.ofSeconds(30)));

        assertTrue(FAILED.get());
        assertEquals(1, job.restarts());
        assertTrue(job.restoredFromCheckpoint() > 0);
        assertEquals(expected, latest, "totals neither lost sales nor counted any twice");
    }
}
