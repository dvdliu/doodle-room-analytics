package com.ministream.stream;

import com.ministream.stream.runtime.TimerService;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TimerServiceTest {

    @Test
    void timersFireInTimeOrderOnceTheWatermarkPassesThem() throws Exception {
        List<String> fired = new ArrayList<>();
        TimerService<String, String>[] holder = new TimerService[1];
        holder[0] = new TimerService<>((time, key, ns) -> {
            fired.add(time + ":" + key + ":" + ns);
            if (key.equals("chain")) {
                holder[0].register(time + 1, "chained", ns); // registered while firing
            }
        });
        TimerService<String, String> timers = holder[0];
        timers.register(30, "a", "w1");
        timers.register(10, "b", "w1");
        timers.register(10, "b", "w1"); // duplicate, kept once
        timers.register(20, "c", "w2");
        timers.register(25, "gone", "w2");
        timers.delete(25, "gone", "w2");
        timers.register(15, "chain", "w3");

        timers.advanceTo(9);
        assertEquals(List.of(), fired);
        timers.advanceTo(20);
        assertEquals(List.of("10:b:w1", "15:chain:w3", "16:chained:w3", "20:c:w2"), fired);
        timers.advanceTo(Long.MAX_VALUE);
        assertEquals("30:a:w1", fired.get(fired.size() - 1));
        assertEquals(0, timers.size());
    }
}
