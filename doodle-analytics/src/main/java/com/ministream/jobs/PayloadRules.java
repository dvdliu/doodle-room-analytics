package com.ministream.jobs;

import com.google.gson.JsonElement;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The payload fields each event type must have, checked by the cleaning job. The gateway only
 * checks the envelope, so this is where a publisher bug that sends a GUESS without a turn id, or a
 * kind nobody knows, gets caught before it reaches the analytics.
 *
 * Fields that may legitimately be null are not listed. TURN_ENDED has no word when the drawer left
 * before choosing one, and an AI player that joined mid-game does not know the game id.
 */
final class PayloadRules {

    private static final Map<String, List<String>> REQUIRED = Map.ofEntries(
            Map.entry("ROOM_CREATED", List.of("hostId", "hostIsBot")),
            Map.entry("PLAYER_JOINED", List.of("playerId", "isBot", "playerCount")),
            Map.entry("PLAYER_LEFT", List.of("playerId", "isBot", "playerCount")),
            Map.entry("GAME_STARTED", List.of("gameId", "rounds", "drawSeconds", "playerCount", "botCount")),
            Map.entry("TURN_STARTED", List.of("gameId", "turnId", "round", "drawerId", "drawerIsBot")),
            Map.entry("WORD_CHOSEN", List.of("gameId", "turnId", "word", "category")),
            Map.entry("STROKE", List.of("gameId", "turnId", "pointCount")),
            Map.entry("GUESS", List.of("gameId", "turnId", "playerId", "isBot", "kind")),
            Map.entry("TURN_ENDED", List.of("gameId", "turnId", "reason", "correctCount", "guesserCount", "secondsUsed", "strokeCount")),
            Map.entry("GAME_OVER", List.of("gameId", "scores")),
            Map.entry("AI_GUESS_ATTEMPT", List.of("turnId", "playerId", "attemptNumber")),
            Map.entry("AI_SKETCH_PLANNED", List.of("turnId", "playerId", "word", "strokeCount", "usedFallback")),
            Map.entry("AI_SKETCH_DRAWN", List.of("turnId", "playerId", "completed")),
            Map.entry("AI_ERROR", List.of("stage", "errorKind")));

    private static final Set<String> GUESS_KINDS = Set.of("normal", "close", "correct");

    private PayloadRules() {
    }

    /** Why the event's payload is not usable, or null if it is. */
    static String problem(GameEvent e) {
        List<String> required = REQUIRED.get(e.type());
        if (required == null) {
            return "no payload rules for type " + e.type();
        }
        for (String field : required) {
            if (!e.has(field)) {
                return e.type() + " is missing " + field;
            }
        }
        if (e.type().equals("GUESS")) {
            JsonElement kind = e.payload().get("kind");
            if (!kind.isJsonPrimitive() || !GUESS_KINDS.contains(kind.getAsString())) {
                return "GUESS has unknown kind " + kind;
            }
        }
        return null;
    }
}
