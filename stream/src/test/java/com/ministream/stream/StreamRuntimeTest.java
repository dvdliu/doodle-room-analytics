package com.ministream.stream;

import com.ministream.stream.connectors.CollectSink;
import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.connectors.SinkWriter;
import com.ministream.stream.runtime.JobHandle;
import com.ministream.stream.runtime.TaskMetrics;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamRuntimeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private static List<Integer> numbers(int n) {
        return IntStream.range(0, n).boxed().collect(Collectors.toList());
    }

    @Test
    void mapFilterAndFlatMapRunInOrder() throws Exception {
        StreamEnvironment env = StreamEnvironment.create();
        CollectSink<String> sink = new CollectSink<>();
        env.fromCollection(numbers(10))
                .filter(n -> n % 2 == 0)
                .map(n -> n * 10)
                .flatMap((Integer n, com.ministream.stream.functions.Collector<String> out) -> {
                    out.collect("a" + n);
                    out.collect("b" + n);
                })
                .sinkTo(sink);
        env.executeAndWait("basic", TIMEOUT);
        assertEquals(List.of("a0", "b0", "a20", "b20", "a40", "b40", "a60", "b60", "a80", "b80"), sink.values());
    }

    @Test
    void keyBySendsEachKeyToExactlyOneSubtask() throws Exception {
        StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
        TestSources.SubtaskSink<String> sink = new TestSources.SubtaskSink<>();
        List<String> words = new ArrayList<>();
        for (int i = 0; i < 2000; i++) words.add("word" + (i % 37));
        env.fromCollection(words).keyBy(w -> w).sinkTo(sink);
        env.executeAndWait("keyed", TIMEOUT);

        assertEquals(37, sink.seenBy.size());
        int total = 0;
        for (List<Integer> subtasks : sink.seenBy.values()) {
            assertEquals(1, subtasks.stream().distinct().count(), "a key was split across subtasks");
            total += subtasks.size();
        }
        assertEquals(2000, total);
        long usedSubtasks = sink.seenBy.values().stream().map(l -> l.get(0)).distinct().count();
        assertTrue(usedSubtasks > 1, "keys should spread over more than one subtask");
    }

    @Test
    void rebalanceSpreadsRecordsAcrossSubtasks() throws Exception {
        StreamEnvironment env = StreamEnvironment.create();
        TestSources.SubtaskSink<Integer> sink = new TestSources.SubtaskSink<>();
        env.fromCollection(numbers(300)).map(n -> n).setParallelism(3).sinkTo(sink).setParallelism(3);
        env.executeAndWait("rebalance", TIMEOUT);
        assertEquals(300, sink.seenBy.size());
        assertEquals(3, sink.seenBy.values().stream().map(l -> l.get(0)).distinct().count());
    }

    @Test
    void aSlowSinkHoldsTheSourceBack() throws Exception {
        StreamEnvironment env = StreamEnvironment.create().setBufferCapacity(4);
        env.fromCollection(numbers(400))
                .map(n -> n)
                .sinkTo((subtask, parallelism) -> (SinkWriter<Integer>) (value, ts) -> Thread.sleep(2));
        JobHandle job = env.execute("backpressure");
        long maxGap = 0;
        while (job.isRunning()) {
            List<TaskMetrics> m = job.metrics();
            long produced = m.get(0).recordsOut();
            long consumed = m.get(m.size() - 1).recordsIn();
            maxGap = Math.max(maxGap, produced - consumed);
            Thread.sleep(5);
        }
        assertTrue(job.await(TIMEOUT));
        // Two queues of 4, plus at most one record in hand at each stage.
        assertTrue(maxGap <= 12, "the source ran " + maxGap + " records ahead of the sink");
    }

    @Test
    void aFailingFunctionFailsTheWholeJob() throws Exception {
        StreamEnvironment env = StreamEnvironment.create().setParallelism(2);
        env.fromCollection(numbers(100))
                .map(n -> {
                    if (n == 42) throw new IllegalStateException("bad record " + n);
                    return n;
                })
                .sinkTo(new CollectSink<>());
        JobExecutionException e = assertThrows(JobExecutionException.class, () -> env.executeAndWait("failing", TIMEOUT));
        assertEquals("bad record 42", e.getCause().getMessage());
    }

    @Test
    void cancelStopsAnEndlessJob() throws Exception {
        StreamEnvironment env = StreamEnvironment.create();
        env.fromSource(CollectionSource.of(numbers(5)).continuous(), WatermarkStrategy.noWatermarks(), "endless")
                .sinkTo(new CollectSink<>());
        JobHandle job = env.execute("endless");
        assertFalse(job.await(Duration.ofMillis(200)), "a continuous source keeps running");
        job.cancel();
        assertTrue(job.await(Duration.ofSeconds(2)));
        assertFalse(job.isRunning());
    }

    @Test
    void sideOutputsOfAnOperatorWithNoReadersAreDropped() throws Exception {
        // Only checks that nothing breaks when an operator has outputs nobody reads.
        StreamEnvironment env = StreamEnvironment.create();
        env.fromCollection(numbers(10)).map(n -> n);
        CollectSink<Integer> sink = new CollectSink<>();
        env.fromCollection(numbers(3)).sinkTo(sink);
        env.executeAndWait("dangling", TIMEOUT);
        assertEquals(List.of(0, 1, 2), sink.values());
    }
}
