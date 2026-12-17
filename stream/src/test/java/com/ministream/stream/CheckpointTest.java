package com.ministream.stream;

import com.ministream.stream.TestSources.Event;
import com.ministream.stream.connectors.CollectSink;
import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.connectors.Sink;
import com.ministream.stream.connectors.SinkWriter;
import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.runtime.JobHandle;
import com.ministream.stream.windows.TumblingEventTimeWindows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checkpoints and recovery. The main checks fail a job part way through and compare its final
 * window counts with the counts it should have produced. Exactly right means each record was
 * counted once, neither lost nor counted twice, across the failure.
 */
class CheckpointTest {

    @TempDir
    Path checkpoints;

    /** Fails the first time it sees the poison record, and never again. */
    static final AtomicBoolean FAILED_ONCE = new AtomicBoolean();

    @BeforeEach
    void reset() {
        FAILED_ONCE.set(false);
    }

    static final class Count implements AggregateFunction<Event, Long, Long> {
        public Long createAccumulator() {
            return 0L;
        }

        public Long add(Event value, Long acc) {
            return acc + 1;
        }

        public Long getResult(Long acc) {
            return acc;
        }

        public Long merge(Long a, Long b) {
            return a + b;
        }
    }

    /** Keeps the latest value per key and window, the way a database upsert would. */
    static final class UpsertSink implements Sink<WindowResult<String, Long>> {
        final Map<String, Long> rows = new ConcurrentHashMap<>();

        public SinkWriter<WindowResult<String, Long>> createWriter(int subtask, int parallelism) {
            return (r, ts) -> rows.put(r.key() + "@" + r.windowStart(), r.value());
        }
    }

    /** Two splits of events for 10 keys over 20 seconds of event time, and the counts they should give. */
    private static Map<String, List<Event>> events(Map<String, Long> expected) {
        Map<String, List<Event>> splits = new HashMap<>();
        for (int s = 0; s < 2; s++) {
            List<Event> list = new ArrayList<>();
            for (int i = 0; i < 2000; i++) {
                Event e = new Event("k" + ((i + s) % 10), i * 10L);
                list.add(e);
                expected.merge(e.key() + "@" + (e.time() / 1000) * 1000, 1L, Long::sum);
            }
            splits.put("s" + s, list);
        }
        return splits;
    }

    /** Source, a map that may fail, keyBy, 1 second windows, and two sinks. Takes about 2 seconds to run. */
    private static StreamEnvironment job(StreamEnvironment env, Map<String, List<Event>> splits, int failAt,
                                         UpsertSink upsert, CollectSink<WindowResult<String, Long>> append) {
        DataStream<WindowResult<String, Long>> counts = env
                .fromSource(CollectionSource.ofSplits(splits).throttled(20, 10),
                        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofMillis(50)).withTimestampAssigner(Event::time),
                        "events")
                .map(e -> {
                    if (e.time() == failAt && FAILED_ONCE.compareAndSet(false, true)) {
                        throw new IllegalStateException("injected failure");
                    }
                    return e;
                })
                .keyBy(Event::key)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(1)))
                .aggregate(new Count());
        counts.sinkTo(upsert);
        counts.sinkTo(append);
        return env;
    }

    @Test
    void checkpointsCompleteAndOnlyTheLatestFewAreKept() throws Exception {
        StreamEnvironment env = StreamEnvironment.create().setParallelism(2)
                .enableCheckpointing(Duration.ofMillis(100), checkpoints);
        job(env, events(new HashMap<>()), -1, new UpsertSink(), new CollectSink<>());
        JobHandle job = env.execute("checkpoints");
        assertTrue(job.await(Duration.ofSeconds(20)));

        assertTrue(job.completedCheckpoints() >= 5, "only " + job.completedCheckpoints() + " checkpoints completed");
        List<Path> kept;
        try (Stream<Path> dirs = Files.list(checkpoints)) {
            kept = dirs.filter(d -> d.getFileName().toString().startsWith("chk-")).toList();
        }
        assertEquals(3, kept.size(), "older checkpoints are deleted");
        Path latest = checkpoints.resolve("chk-" + job.lastCheckpointId());
        try (Stream<Path> files = Files.list(latest)) {
            // 2 sources, 2 maps, 2 windows, and 2 subtasks for each of the 2 sinks
            assertEquals(10, files.count());
        }
    }

    @Test
    void aFailedJobRestartsFromItsLastCheckpointAndCountsEveryRecordOnce() throws Exception {
        Map<String, Long> expected = new HashMap<>();
        UpsertSink upsert = new UpsertSink();
        CollectSink<WindowResult<String, Long>> append = new CollectSink<>();
        StreamEnvironment env = StreamEnvironment.create().setParallelism(2)
                .enableCheckpointing(Duration.ofMillis(100), checkpoints)
                .setRestartStrategy(1, Duration.ofMillis(100));
        job(env, events(expected), 12_000, upsert, append);
        JobHandle job = env.execute("recovering");
        assertTrue(job.await(Duration.ofSeconds(30)));

        assertTrue(FAILED_ONCE.get(), "the failure was injected");
        assertEquals(1, job.restarts());
        assertTrue(job.restoredFromCheckpoint() > 0, "the restart used a checkpoint, not the beginning");
        assertEquals(expected, upsert.rows, "every window has exactly the right count");
        // Windows that fired between the checkpoint and the failure, if any did, fire again after
        // the restore. An upsert overwrites them with the same value. An append only sink gets
        // every result at least once and maybe twice, which is why the jobs write with upserts.
        assertTrue(append.values().size() >= upsert.rows.size());
    }

    @Test
    void aStoppedJobResumesFromTheLatestCheckpointWhenStartedAgain() throws Exception {
        Map<String, Long> expected = new HashMap<>();
        Map<String, List<Event>> splits = events(expected);
        UpsertSink upsert = new UpsertSink();

        // First run, stopped part way, like a process that was killed.
        StreamEnvironment first = StreamEnvironment.create().setParallelism(2).enableCheckpointing(Duration.ofMillis(100), checkpoints);
        job(first, splits, -1, upsert, new CollectSink<>());
        JobHandle run1 = first.execute("first run");
        Thread.sleep(900);
        run1.cancel();
        assertTrue(run1.await(Duration.ofSeconds(5)));
        assertTrue(run1.completedCheckpoints() > 0);
        assertFalse(upsert.rows.equals(expected), "the first run should not have finished");

        // Second run picks up from where the checkpoint says, not from the beginning.
        StreamEnvironment second = StreamEnvironment.create().setParallelism(2)
                .enableCheckpointing(Duration.ofMillis(100), checkpoints).restoreFromLatestCheckpoint();
        job(second, splits, -1, upsert, new CollectSink<>());
        JobHandle run2 = second.execute("second run");
        assertEquals(run1.lastCheckpointId(), run2.restoredFromCheckpoint());
        assertTrue(run2.await(Duration.ofSeconds(30)));
        assertEquals(expected, upsert.rows);
    }

    @Test
    void withoutCheckpointsAFailedJobStartsOverOrGivesUp() throws Exception {
        Map<String, Long> expected = new HashMap<>();
        Map<String, List<Event>> splits = events(expected);

        StreamEnvironment noRestarts = StreamEnvironment.create().setParallelism(2);
        job(noRestarts, splits, 5_000, new UpsertSink(), new CollectSink<>());
        assertThrows(JobExecutionException.class, () -> noRestarts.executeAndWait("gives up", Duration.ofSeconds(30)));

        FAILED_ONCE.set(false);
        UpsertSink upsert = new UpsertSink();
        StreamEnvironment restarts = StreamEnvironment.create().setParallelism(2).setRestartStrategy(1, Duration.ofMillis(50));
        job(restarts, splits, 5_000, upsert, new CollectSink<>());
        JobHandle job = restarts.execute("starts over");
        assertTrue(job.await(Duration.ofSeconds(30)));
        assertEquals(1, job.restarts());
        assertEquals(0, job.restoredFromCheckpoint());
        assertEquals(expected, upsert.rows, "starting over from the beginning also ends up right with an upsert sink");
    }

    @Test
    void twoRunningJobsCannotShareACheckpointDirectory() throws Exception {
        StreamEnvironment first = StreamEnvironment.create().setParallelism(2).enableCheckpointing(Duration.ofMillis(100), checkpoints);
        job(first, events(new HashMap<>()), -1, new UpsertSink(), new CollectSink<>());
        JobHandle running = first.execute("first");

        StreamEnvironment second = StreamEnvironment.create().setParallelism(2).enableCheckpointing(Duration.ofMillis(100), checkpoints);
        job(second, events(new HashMap<>()), -1, new UpsertSink(), new CollectSink<>());
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> second.execute("second"));
        assertTrue(e.getMessage().contains("in use by another running job"));

        running.cancel();
        assertTrue(running.await(Duration.ofSeconds(5)));
        // Once the first job is gone, the directory is free again.
        StreamEnvironment third = StreamEnvironment.create().setParallelism(2).enableCheckpointing(Duration.ofMillis(100), checkpoints);
        job(third, events(new HashMap<>()), -1, new UpsertSink(), new CollectSink<>());
        JobHandle again = third.execute("third");
        again.cancel();
        assertTrue(again.await(Duration.ofSeconds(5)));
    }

    @Test
    void restoringWithADifferentParallelismIsRefused() throws Exception {
        StreamEnvironment first = StreamEnvironment.create().setParallelism(2).enableCheckpointing(Duration.ofMillis(100), checkpoints);
        job(first, events(new HashMap<>()), -1, new UpsertSink(), new CollectSink<>());
        JobHandle run = first.execute("first");
        Thread.sleep(500);
        run.cancel();
        run.await(Duration.ofSeconds(5));

        StreamEnvironment second = StreamEnvironment.create().setParallelism(1)
                .enableCheckpointing(Duration.ofMillis(100), checkpoints).restoreFromLatestCheckpoint();
        job(second, events(new HashMap<>()), -1, new UpsertSink(), new CollectSink<>());
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> second.execute("rescaled"));
        assertTrue(e.getMessage().contains("parallelism"));
    }
}
