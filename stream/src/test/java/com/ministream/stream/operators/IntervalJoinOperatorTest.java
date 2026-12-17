package com.ministream.stream.operators;

import com.ministream.stream.runtime.OperatorHarness;
import com.ministream.stream.runtime.StateSerde;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class IntervalJoinOperatorTest {

    record Order(String id, String customer) implements java.io.Serializable {
    }

    record Payment(String id, String customer) implements java.io.Serializable {
    }

    /** Payments from 0 to 10 ms after an order, by customer. */
    private static IntervalJoinOperator<String, Order, Payment, String> op() {
        return new IntervalJoinOperator<>(Order::customer, Payment::customer, 0, 10,
                (o, p, out) -> out.collect(o.id() + "+" + p.id()));
    }

    @Test
    void pairsWithinTheBoundsJoinWhicheverSideArrivesFirst() throws Exception {
        OperatorHarness<String> h = new OperatorHarness<>(op());
        h.element(0, new Order("o1", "ann"), 100);
        h.element(1, new Payment("p1", "ann"), 105);  // 5 ms after o1, joins
        h.element(1, new Payment("p2", "ann"), 111);  // 11 ms after o1, too late for it
        h.element(1, new Payment("p3", "bob"), 102);  // other customer
        h.element(1, new Payment("p4", "ann"), 120);  // arrives before its order
        h.element(0, new Order("o2", "ann"), 110);    // matches p2 (1 ms after) and p4 (10 ms after)
        h.element(1, new Payment("p5", "ann"), 100);  // same time as o1, the lower bound is inclusive
        assertEquals(List.of("o1+p1", "o2+p2", "o2+p4", "o1+p5"), h.values());
        assertEquals(111, h.output.get(1).timestamp(), "a pair gets the later of its two times");
    }

    @Test
    void buffersEmptyOnceTheWatermarkRulesOutMoreMatches() throws Exception {
        IntervalJoinOperator<String, Order, Payment, String> op = op();
        OperatorHarness<String> h = new OperatorHarness<>(op);
        h.element(0, new Order("o1", "ann"), 100);   // can match payments up to 110
        h.element(1, new Payment("p1", "ann"), 105); // can match orders from 95 up to 105
        assertEquals(2, op.buffered());
        h.watermark(105);
        assertEquals(1, op.buffered(), "the payment can no longer match anything");
        h.watermark(110);
        assertEquals(0, op.buffered());
    }

    @Test
    void lateRecordsAreDroppedAndCounted() throws Exception {
        OperatorHarness<String> h = new OperatorHarness<>(op());
        h.element(0, new Order("o1", "ann"), 100);
        h.watermark(104);
        h.element(1, new Payment("p1", "ann"), 104); // at the watermark, so late
        h.element(1, new Payment("p2", "ann"), 105); // just after, still on time
        assertEquals(List.of("o1+p2"), h.values());
        assertEquals(1, h.counter("lateRecordsDropped"));
        assertEquals(1, h.counter("pairsJoined"));
    }

    @Test
    void buffersSurviveASnapshotAndRestore() throws Exception {
        IntervalJoinOperator<String, Order, Payment, String> before = op();
        new OperatorHarness<>(before).element(0, new Order("o1", "ann"), 100);
        Object saved = StateSerde.fromBytes(StateSerde.toBytes(before.snapshotState(1)));

        IntervalJoinOperator<String, Order, Payment, String> after = op();
        OperatorHarness<String> h = new OperatorHarness<>(after);
        after.restoreState(saved);
        h.element(1, new Payment("p1", "ann"), 108);
        assertEquals(List.of("o1+p1"), h.values());
        h.watermark(110);
        assertEquals(0, after.buffered(), "restored cleanup timers still fire");
    }
}
