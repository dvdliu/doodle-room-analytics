package com.ministream.stream.windows;

import com.ministream.stream.OutputTag;
import com.ministream.stream.WindowResult;
import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.runtime.OperatorHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindowOperatorTest {

    record Click(String user, long time) {
    }

    /** Counts records. Its accumulator is a one element array so add can update it in place. */
    static final class Count implements AggregateFunction<Click, long[], Long> {
        public long[] createAccumulator() {
            return new long[1];
        }

        public long[] add(Click value, long[] acc) {
            acc[0]++;
            return acc;
        }

        public Long getResult(long[] acc) {
            return acc[0];
        }

        public long[] merge(long[] a, long[] b) {
            return new long[]{a[0] + b[0]};
        }
    }

    private static final OutputTag<Click> LATE = new OutputTag<>("late");

    private static OperatorHarness<WindowResult<String, Long>> harness(WindowAssigner assigner, long lateness) throws Exception {
        return new OperatorHarness<>(new WindowOperator<>(Click::user, assigner, new Count(), lateness, LATE));
    }

    private static void send(OperatorHarness<?> h, String user, long time) throws Exception {
        h.element(new Click(user, time), time);
    }

    @Test
    void tumblingWindowsFireOnceTheWatermarkPassesTheirEnd() throws Exception {
        var h = harness(TumblingEventTimeWindows.of(Duration.ofMillis(10)), 0);
        send(h, "a", 1);
        send(h, "a", 9);
        send(h, "b", 5);
        send(h, "a", 10); // next window
        h.watermark(8);
        assertEquals(List.of(), h.values(), "the first window ends at 9");
        h.watermark(9);
        assertEquals(2, h.values().size());
        assertTrue(h.values().contains(new WindowResult<>("a", 0, 10, 2L, false)));
        assertTrue(h.values().contains(new WindowResult<>("b", 0, 10, 1L, false)));
        assertEquals(9, h.output.get(0).timestamp(), "results carry the window's last timestamp");
        h.clear();
        h.watermark(Long.MAX_VALUE);
        assertEquals(List.of(new WindowResult<>("a", 10, 20, 1L, false)), h.values());
        assertEquals(List.of(8L, 9L, Long.MAX_VALUE), h.emittedWatermarks);
    }

    @Test
    void slidingWindowsPutARecordInEveryOverlappingWindow() throws Exception {
        var h = harness(SlidingEventTimeWindows.of(Duration.ofMillis(10), Duration.ofMillis(5)), 0);
        send(h, "a", 7); // in [0,10) and [5,15)
        send(h, "a", 12); // in [5,15) and [10,20)
        h.watermark(Long.MAX_VALUE);
        assertEquals(List.of(
                new WindowResult<>("a", 0, 10, 1L, false),
                new WindowResult<>("a", 5, 15, 2L, false),
                new WindowResult<>("a", 10, 20, 1L, false)), h.values());
    }

    @Test
    void sessionWindowsMergeWhenARecordBridgesTwoSessions() throws Exception {
        var h = harness(EventTimeSessionWindows.withGap(Duration.ofMillis(6)), 0);
        send(h, "a", 0);   // [0,6)
        send(h, "a", 10);  // [10,16), a separate session for now
        send(h, "a", 30);  // [30,36)
        send(h, "b", 3);
        send(h, "a", 5);   // [5,11) touches both, so [0,16)
        h.watermark(Long.MAX_VALUE);
        // Results come out in the order their windows end.
        assertEquals(List.of(
                new WindowResult<>("b", 3, 9, 1L, false),
                new WindowResult<>("a", 0, 16, 3L, false),
                new WindowResult<>("a", 30, 36, 1L, false)), h.values());
    }

    @Test
    void aLateRecordWithinAllowedLatenessFiresTheWindowAgain() throws Exception {
        var h = harness(TumblingEventTimeWindows.of(Duration.ofMillis(10)), 5);
        send(h, "a", 3);
        h.watermark(9);
        assertEquals(List.of(new WindowResult<>("a", 0, 10, 1L, false)), h.values());

        h.clear();
        send(h, "a", 4); // late, but the window is kept until 9 + 5
        assertEquals(List.of(new WindowResult<>("a", 0, 10, 2L, true)), h.values());
        assertEquals(1, h.counter("lateFirings"));

        h.clear();
        h.watermark(14); // cleanup time, the window's state is gone
        send(h, "a", 6);
        assertEquals(List.of(), h.values());
        assertEquals(1, h.counter("lateRecordsDropped"));
        assertEquals(List.of(new Click("a", 6)), h.sideOutputs.get("late").stream().map(r -> r.value()).toList());
    }

    @Test
    void withoutLatenessALateRecordGoesStraightToTheSideOutput() throws Exception {
        var h = harness(TumblingEventTimeWindows.of(Duration.ofMillis(10)), 0);
        send(h, "a", 3);
        h.watermark(20);
        h.clear();
        send(h, "a", 7);
        send(h, "a", 25); // still on time for a later window
        assertEquals(List.of(), h.values());
        assertEquals(1, h.counter("lateRecordsDropped"));
        h.watermark(29);
        assertEquals(List.of(new WindowResult<>("a", 20, 30, 1L, false)), h.values());
    }

    @Test
    void stateIsFreedAfterWindowsAreCleanedUp() throws Exception {
        WindowOperator<String, Click, long[], Long> op = new WindowOperator<>(
                Click::user, TumblingEventTimeWindows.of(Duration.ofMillis(10)), new Count(), 5, null);
        OperatorHarness<WindowResult<String, Long>> h = new OperatorHarness<>(op);
        for (int i = 0; i < 100; i++) {
            h.element(new Click("u" + (i % 10), i), i);
        }
        assertEquals(100, op.openWindows(), "10 users by 10 windows");
        h.watermark(50);
        assertTrue(op.openWindows() < 100);
        h.watermark(Long.MAX_VALUE);
        assertEquals(0, op.openWindows());
    }
}
