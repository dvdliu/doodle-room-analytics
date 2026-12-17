package com.ministream.stream.operators;

import com.ministream.stream.functions.KeyedProcessFunction;
import com.ministream.stream.runtime.OperatorHarness;
import com.ministream.stream.state.MapState;
import com.ministream.stream.state.ValueState;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KeyedProcessOperatorTest {

    record Event(String room, String id) {
    }

    /** Drops events whose id this room has seen in the last 10 seconds. */
    static final class Dedupe extends KeyedProcessFunction<String, Event, Event> {
        private MapState<String, Boolean> seen;

        @Override
        public void open(StateContext state) {
            seen = state.mapState("seen-ids", Duration.ofSeconds(10));
        }

        @Override
        public void processElement(Event e, Context<String, Event> ctx) {
            if (!seen.contains(e.id())) {
                seen.put(e.id(), true);
                ctx.collect(e);
            }
        }
    }

    /** Counts events per key and reports the count 100 ms of event time after the first one. */
    static final class CountThenReport extends KeyedProcessFunction<String, Event, String> {
        private ValueState<Long> count;

        @Override
        public void open(StateContext state) {
            count = state.valueState("count");
        }

        @Override
        public void processElement(Event e, Context<String, String> ctx) {
            Long c = count.value();
            if (c == null) {
                ctx.registerEventTimeTimer(ctx.timestamp() + 100);
                c = 0L;
            }
            count.update(c + 1);
        }

        @Override
        public void onTimer(long time, Context<String, String> ctx) {
            ctx.collect(ctx.currentKey() + "=" + count.value() + "@" + time);
            count.clear();
        }
    }

    @Test
    void stateIsKeptPerKeyAndExpiresAfterItsTimeToLive() throws Exception {
        AtomicLong now = new AtomicLong(1_000_000);
        KeyedProcessOperator<String, Event, Event> op = new KeyedProcessOperator<>(Event::room, new Dedupe(), now::get);
        OperatorHarness<Event> h = new OperatorHarness<>(op);

        h.element(new Event("A", "e1"), 1);
        h.element(new Event("A", "e1"), 2); // duplicate in room A
        h.element(new Event("B", "e1"), 3); // same id, different room, so not a duplicate
        h.element(new Event("A", "e2"), 4);
        assertEquals(List.of(new Event("A", "e1"), new Event("B", "e1"), new Event("A", "e2")), h.values());

        now.addAndGet(9_000);
        h.element(new Event("A", "e1"), 5);
        assertEquals(3, h.values().size(), "still remembered after 9 seconds");

        now.addAndGet(2_000);
        h.element(new Event("A", "e1"), 6);
        assertEquals(4, h.values().size(), "forgotten after 11 seconds, so it passes again");

        now.addAndGet(20_000);
        assertEquals(2, op.keyCount());
        assertEquals(3, op.cleanupNow(), "A's e1, A's e2, and B's e1 have all expired");
        assertEquals(0, op.keyCount());
    }

    @Test
    void timersFireForTheirOwnKey() throws Exception {
        OperatorHarness<String> h = new OperatorHarness<>(new KeyedProcessOperator<>(Event::room, new CountThenReport()));
        h.element(new Event("A", "1"), 1000);
        h.element(new Event("A", "2"), 1050);
        h.element(new Event("B", "3"), 1020);
        h.watermark(1099);
        assertEquals(List.of(), h.values());
        h.watermark(1100);
        assertEquals(List.of("A=2@1100"), h.values());
        h.element(new Event("A", "4"), 1150); // a new count for A
        h.watermark(2000);
        assertEquals(List.of("A=2@1100", "B=1@1120", "A=1@1250"), h.values());
        assertEquals(1100, h.output.get(0).timestamp(), "timer results carry the timer's time");
    }

    @Test
    void stateAndTimersSurviveASnapshotAndRestore() throws Exception {
        KeyedProcessOperator<String, Event, String> before = new KeyedProcessOperator<>(Event::room, new CountThenReport());
        OperatorHarness<String> h1 = new OperatorHarness<>(before);
        h1.element(new Event("A", "1"), 1000);
        h1.element(new Event("A", "2"), 1010);
        Object saved = com.ministream.stream.runtime.StateSerde.fromBytes(
                com.ministream.stream.runtime.StateSerde.toBytes(before.snapshotState(1)));

        KeyedProcessOperator<String, Event, String> after = new KeyedProcessOperator<>(Event::room, new CountThenReport());
        OperatorHarness<String> h2 = new OperatorHarness<>(after);
        after.restoreState(saved);
        h2.element(new Event("A", "3"), 1020);
        h2.watermark(5000);
        assertEquals(List.of("A=3@1100"), h2.values(), "the count and the pending timer both came back");
    }
}
