package com.ministream.jobs;

import com.ministream.stream.functions.KeyedProcessFunction;
import com.ministream.stream.state.MapState;

import java.time.Duration;

/**
 * Passes each event id through once per key and drops repeats seen within the time to live.
 * Repeats come from publishers retrying a batch the gateway had already stored, and from the
 * broker sink replaying after a restore. Use it keyed by room code, so a room's events stay on
 * one subtask in order.
 */
public final class DropDuplicates extends KeyedProcessFunction<String, GameEvent, GameEvent> {

    public static final Duration REMEMBER_FOR = Duration.ofMinutes(10);

    private MapState<String, Boolean> seen;

    @Override
    public void open(StateContext state) {
        seen = state.mapState("seen-event-ids", REMEMBER_FOR);
    }

    @Override
    public void processElement(GameEvent e, Context<String, GameEvent> ctx) {
        if (seen.contains(e.eventId())) {
            return;
        }
        seen.put(e.eventId(), true);
        ctx.collect(e);
    }
}
