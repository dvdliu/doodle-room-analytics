package com.ministream.ingest;

import java.util.Map;
import java.util.Set;

/** The event sources the pipeline accepts and the event types each one may send. See DESIGN.md. */
public final class EventTypes {

    public static final String DOODLE_ROOM = "doodle-room";
    public static final String AI_PLAYER = "ai-player";

    public static final Map<String, Set<String>> BY_SOURCE = Map.of(
            DOODLE_ROOM, Set.of(
                    "ROOM_CREATED",
                    "PLAYER_JOINED",
                    "PLAYER_LEFT",
                    "GAME_STARTED",
                    "TURN_STARTED",
                    "WORD_CHOSEN",
                    "GUESS",
                    "TURN_ENDED",
                    "GAME_OVER",
                    "STROKE"),
            AI_PLAYER, Set.of(
                    "AI_GUESS_ATTEMPT",
                    "AI_SKETCH_PLANNED",
                    "AI_SKETCH_DRAWN",
                    "AI_ERROR"));

    private EventTypes() {
    }

    public static boolean isKnown(String source, String type) {
        Set<String> types = BY_SOURCE.get(source);
        return types != null && types.contains(type);
    }
}
