package com.ministream.stream;

import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.connectors.Sink;
import com.ministream.stream.connectors.SinkWriter;
import com.ministream.stream.runtime.JobHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** An interval join through the whole engine, compared with a brute force join of the same data. */
class IntervalJoinJobTest {

    @TempDir
    Path checkpoints;

    static final AtomicBoolean FAILED = new AtomicBoolean();
    static final AtomicInteger PAIRS = new AtomicInteger();

    /** A guess attempt at some time during a turn, and the moment the turn ended. */
    record Attempt(String turn, String id, long time) implements java.io.Serializable {
    }

    record TurnEnded(String turn, long time) implements java.io.Serializable {
    }

    /** A record type that cannot go into a checkpoint. */
    record Plain(String turn, long time) {
    }

    @Test
    void stateThatCannotBeSerializedFailsWithAClearMessage() throws Exception {
        List<Plain> plain = new ArrayList<>();
        for (int i = 0; i < 400; i++) plain.add(new Plain("t" + (i % 5), i * 100L));
        StreamEnvironment env = StreamEnvironment.create()
                .enableCheckpointing(Duration.ofMillis(50), checkpoints)
                .setRestartStrategy(0, Duration.ZERO);
        DataStream<Plain> a = env.fromSource(CollectionSource.of(plain).throttled(5, 10),
                WatermarkStrategy.<Plain>forMonotonousTimestamps().withTimestampAssigner(Plain::time), "a");
        DataStream<Plain> b = env.fromSource(CollectionSource.of(plain).throttled(5, 10),
                WatermarkStrategy.<Plain>forMonotonousTimestamps().withTimestampAssigner(Plain::time), "b");
        a.keyBy(Plain::turn).intervalJoin(b.keyBy(Plain::turn)).between(Duration.ZERO, Duration.ofHours(1))
                .<String>process((x, y, out) -> out.collect(x.turn()))
                .sinkTo(new com.ministream.stream.connectors.CollectSink<>());
        JobExecutionException e = org.junit.jupiter.api.Assertions.assertThrows(JobExecutionException.class,
                () -> env.executeAndWait("unserializable", Duration.ofSeconds(20)));
        assertTrue(e.getCause().getMessage().contains("must implement java.io.Serializable"), e.getCause().getMessage());
        assertTrue(e.getCause().getMessage().contains("Plain"));
    }

    @Test
    void everyPairInTheIntervalIsFoundOnceEvenAcrossAFailure() throws Exception {
        // 200 turns, each with a few attempts and one end. Some attempts land after their turn
        // ended and some ends come over 30 seconds after an attempt, so the bounds matter.
        Map<String, List<Attempt>> attemptSplits = new HashMap<>();
        Map<String, List<TurnEnded>> endSplits = new HashMap<>();
        List<Attempt> allAttempts = new ArrayList<>();
        List<TurnEnded> allEnds = new ArrayList<>();
        java.util.Random rng = new java.util.Random(4);
        for (int s = 0; s < 2; s++) {
            attemptSplits.put("a" + s, new ArrayList<>());
            endSplits.put("e" + s, new ArrayList<>());
        }
        for (int t = 0; t < 200; t++) {
            long start = t * 1_000L;
            long end = start + 5_000 + rng.nextInt(40_000);
            TurnEnded ended = new TurnEnded("turn" + t, end);
            endSplits.get("e" + (t % 2)).add(ended);
            allEnds.add(ended);
            for (int i = 0; i < 4; i++) {
                Attempt a = new Attempt("turn" + t, "turn" + t + "/" + i, start + rng.nextInt(50_000));
                attemptSplits.get("a" + (t % 2)).add(a);
                allAttempts.add(a);
            }
        }
        // Each split must be in time order to respect its watermark, as a real partition would be.
        attemptSplits.values().forEach(l -> l.sort((x, y) -> Long.compare(x.time(), y.time())));
        endSplits.values().forEach(l -> l.sort((x, y) -> Long.compare(x.time(), y.time())));

        Set<String> expected = new HashSet<>();
        for (Attempt a : allAttempts) {
            for (TurnEnded e : allEnds) {
                if (a.turn().equals(e.turn()) && e.time() >= a.time() && e.time() <= a.time() + 30_000) {
                    expected.add(a.id());
                }
            }
        }

        TestSources.CommittingSink<String> sink = new TestSources.CommittingSink<>();

        StreamEnvironment env = StreamEnvironment.create().setParallelism(2)
                .enableCheckpointing(Duration.ofMillis(100), checkpoints)
                .setRestartStrategy(1, Duration.ofMillis(100));
        DataStream<Attempt> attempts = env.fromSource(CollectionSource.ofSplits(attemptSplits).throttled(8, 10),
                WatermarkStrategy.<Attempt>forMonotonousTimestamps().withTimestampAssigner(Attempt::time), "attempts");
        DataStream<TurnEnded> ends = env.fromSource(CollectionSource.ofSplits(endSplits).throttled(2, 10),
                WatermarkStrategy.<TurnEnded>forMonotonousTimestamps().withTimestampAssigner(TurnEnded::time), "ends");
        attempts.keyBy(Attempt::turn)
                .intervalJoin(ends.keyBy(TurnEnded::turn))
                .between(Duration.ZERO, Duration.ofSeconds(30))
                .<String>process((a, e, out) -> {
                    if (PAIRS.incrementAndGet() >= 150 && FAILED.compareAndSet(false, true)) {
                        throw new IllegalStateException("injected failure");
                    }
                    out.collect(a.id());
                })
                .sinkTo(sink).setParallelism(1);
        JobHandle job = env.execute("join");
        assertTrue(job.await(Duration.ofSeconds(30)));

        assertTrue(expected.size() > 300 && expected.size() < allAttempts.size(), "the bounds should rule some pairs out");
        assertTrue(FAILED.get(), "the failure was injected");
        assertEquals(1, job.restarts());
        assertTrue(job.restoredFromCheckpoint() > 0, "the restart used a checkpoint, buffers included");
        assertEquals(expected, sink.committed, "pairs held in the join's buffers at the checkpoint must not be lost");
    }
}
