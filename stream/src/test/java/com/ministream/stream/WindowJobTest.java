package com.ministream.stream;

import com.ministream.stream.TestSources.Event;
import com.ministream.stream.connectors.CollectSink;
import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.windows.TumblingEventTimeWindows;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Windows running through the whole engine, with parallel sources, keyBy, and parallel windows. */
class WindowJobTest {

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

    @Test
    void parallelWindowedCountsMatchAPlainCount() throws Exception {
        // Four splits of events for 20 keys spread over 10 seconds of event time.
        Map<String, List<Event>> splits = new HashMap<>();
        Map<String, Long> expected = new HashMap<>();
        for (int s = 0; s < 4; s++) {
            List<Event> events = new ArrayList<>();
            for (int i = 0; i < 2500; i++) {
                long time = i * 4L;
                Event e = new Event("k" + ((i * 7 + s) % 20), time);
                events.add(e);
                expected.merge(e.key() + "@" + (time / 1000) * 1000, 1L, Long::sum);
            }
            splits.put("p" + s, events);
        }

        StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
        CollectSink<WindowResult<String, Long>> sink = new CollectSink<>();
        env.fromSource(CollectionSource.ofSplits(splits),
                        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofMillis(100)).withTimestampAssigner(Event::time),
                        "events")
                .keyBy(Event::key)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(1)))
                .aggregate(new Count())
                .sinkTo(sink).setParallelism(1);
        env.executeAndWait("windowed counts", Duration.ofSeconds(20));

        Map<String, Long> actual = new HashMap<>();
        for (WindowResult<String, Long> r : sink.values()) {
            actual.merge(r.key() + "@" + r.windowStart(), r.value(), Long::sum);
        }
        assertEquals(expected, actual);
    }

    @Test
    void windowsWithoutEventTimeFailClearly() {
        StreamEnvironment env = StreamEnvironment.create();
        env.fromCollection(List.of(new Event("a", 1)))
                .keyBy(Event::key)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(1)))
                .aggregate(new Count())
                .sinkTo(new CollectSink<>());
        JobExecutionException e = assertThrows(JobExecutionException.class, () -> env.executeAndWait("no time", Duration.ofSeconds(5)));
        assertEquals(IllegalStateException.class, e.getCause().getClass());
    }
}
