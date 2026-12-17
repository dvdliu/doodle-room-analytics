package com.ministream.stream;

import com.ministream.stream.TestSources.Event;
import com.ministream.stream.TestSources.TickingSource;
import com.ministream.stream.TestSources.WatermarkRecorder;
import com.ministream.stream.connectors.CollectSink;
import com.ministream.stream.runtime.JobHandle;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WatermarkTest {

    @BeforeEach
    void reset() {
        WatermarkRecorder.SEEN.clear();
    }

    private static WatermarkStrategy<Event> strategy(long outOfOrdernessMs) {
        return WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofMillis(outOfOrdernessMs))
                .withTimestampAssigner(Event::time)
                .withEmitInterval(Duration.ofMillis(20));
    }

    private static void runFor(StreamEnvironment env, long ms) throws Exception {
        JobHandle job = env.execute("watermarks");
        Thread.sleep(ms);
        job.cancel();
        assertTrue(job.await(Duration.ofSeconds(3)));
    }

    private static boolean nonDecreasing(List<Long> values) {
        for (int i = 1; i < values.size(); i++) {
            if (values.get(i) < values.get(i - 1)) return false;
        }
        return true;
    }

    @Test
    void theSlowestSplitDecidesTheWatermark() throws Exception {
        // Split 0 moves 100 ms of event time per tick, split 1 only 10 ms.
        StreamEnvironment env = StreamEnvironment.create().setParallelism(2);
        env.fromSource(new TickingSource(List.of(100L, 10L), List.of(1000, 1000)), strategy(50), "ticks")
                .transform("record", WatermarkRecorder<Event>::new).setParallelism(1)
                .sinkTo(new CollectSink<>());
        runFor(env, 600);

        long wm = WatermarkRecorder.latest();
        assertTrue(wm > 0, "watermarks should flow");
        assertTrue(nonDecreasing(WatermarkRecorder.SEEN));
        // The slow split has seen about a tenth of the fast one's event time, and wm follows it.
        assertTrue(wm < 10 * 1000 / 4, "watermark " + wm + " ran ahead of the slow split");
    }

    @Test
    void aQuietSplitHoldsTheWatermarkBackUntilItIsIdle() throws Exception {
        // Split 1 sends 3 events and then goes quiet. Without idleness it pins the watermark.
        StreamEnvironment held = StreamEnvironment.create().setParallelism(2);
        held.fromSource(new TickingSource(List.of(100L, 100L), List.of(100000, 3)), strategy(0), "ticks")
                .transform("record", WatermarkRecorder<Event>::new).setParallelism(1)
                .sinkTo(new CollectSink<>());
        runFor(held, 600);
        assertTrue(WatermarkRecorder.latest() <= 300, "quiet split should hold the watermark at its last event");

        WatermarkRecorder.SEEN.clear();
        StreamEnvironment idle = StreamEnvironment.create().setParallelism(2);
        idle.fromSource(new TickingSource(List.of(100L, 100L), List.of(100000, 3)),
                        strategy(0).withIdleness(Duration.ofMillis(100)), "ticks")
                .transform("record", WatermarkRecorder<Event>::new).setParallelism(1)
                .sinkTo(new CollectSink<>());
        runFor(idle, 600);
        assertTrue(WatermarkRecorder.latest() > 2000, "with idleness the busy split should drive the watermark, got "
                + WatermarkRecorder.latest());
        assertTrue(nonDecreasing(WatermarkRecorder.SEEN));
    }

    @Test
    void outOfOrdernessKeepsTheWatermarkBehindTheNewestEvent() throws Exception {
        StreamEnvironment env = StreamEnvironment.create();
        env.fromSource(new TickingSource(List.of(100L), List.of(20)), strategy(500), "ticks")
                .transform("record", WatermarkRecorder<Event>::new)
                .sinkTo(new CollectSink<>());
        runFor(env, 500);
        // 20 events, the newest at 2000 ms. The watermark trails it by 500 ms and one more.
        assertEquals(2000 - 500 - 1, WatermarkRecorder.latest());
    }

    @Test
    void aBoundedSourceEndsWithAMaxWatermark() throws Exception {
        StreamEnvironment env = StreamEnvironment.create();
        env.fromSource(com.ministream.stream.connectors.CollectionSource.of(List.of(new Event("a", 5), new Event("a", 9))),
                        strategy(0), "bounded")
                .transform("record", WatermarkRecorder<Event>::new)
                .sinkTo(new CollectSink<>());
        env.executeAndWait("bounded", Duration.ofSeconds(5));
        assertEquals(Long.MAX_VALUE, WatermarkRecorder.latest());
    }
}
