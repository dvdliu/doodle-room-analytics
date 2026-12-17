package com.ministream.loadgen;

import com.google.gson.JsonObject;
import com.ministream.ingest.EnvelopeValidator;
import com.ministream.ingest.EventSchema;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SimulatedGameTest {

    private static List<SimulatedGame.Event> play(long seed, double botFraction) {
        SimulatedGame game = new SimulatedGame(new Random(seed), botFraction);
        List<SimulatedGame.Event> events = new ArrayList<>();
        while (!game.isDone()) {
            events.add(game.next());
        }
        return events;
    }

    private static int i(SimulatedGame.Event e, String field) {
        return e.payload().get(field).getAsInt();
    }

    private static String s(SimulatedGame.Event e, String field) {
        return e.payload().get(field).getAsString();
    }

    @Test
    void everyEventPassesTheGatewaysEnvelopeCheck() {
        EnvelopeValidator validator = EnvelopeValidator.withDefaults(EventSchema.doodle(), Clock.systemUTC());
        for (long seed = 0; seed < 50; seed++) {
            for (SimulatedGame.Event e : play(seed, 0.5)) {
                JsonObject envelope = new JsonObject();
                envelope.addProperty("eventId", "e");
                envelope.addProperty("source", e.source());
                envelope.addProperty("type", e.type());
                envelope.addProperty("roomCode", e.roomCode());
                envelope.addProperty("eventTime", System.currentTimeMillis());
                envelope.add("payload", e.payload());
                EnvelopeValidator.Result r = validator.validate(envelope);
                assertTrue(r.isValid(), e.type() + ": " + r.reason());
            }
        }
    }

    @Test
    void gamesAreInternallyConsistent() {
        for (long seed = 0; seed < 200; seed++) {
            List<SimulatedGame.Event> events = play(seed, 0.4);
            assertEquals("ROOM_CREATED", events.get(0).type());
            assertEquals("GAME_STARTED", events.stream().filter(e -> e.source().equals("doodle-room"))
                    .map(SimulatedGame.Event::type).filter(t -> !t.equals("PLAYER_JOINED")).skip(1).findFirst().orElseThrow());
            assertEquals(1, events.stream().filter(e -> e.type().equals("GAME_OVER")).count());
            assertTrue(events.stream().map(SimulatedGame.Event::roomCode).distinct().count() == 1);

            Map<String, Boolean> isBot = new HashMap<>();
            for (SimulatedGame.Event e : events) {
                if (e.type().equals("PLAYER_JOINED")) isBot.put(s(e, "playerId"), e.payload().get("isBot").getAsBoolean());
            }

            String openTurn = null;
            Set<String> correctThisTurn = new HashSet<>();
            Set<String> seenTurns = new HashSet<>();
            SimulatedGame.Event pendingAiAttempt = null;
            for (SimulatedGame.Event e : events) {
                switch (e.type()) {
                    case "TURN_STARTED" -> {
                        assertEquals(null, openTurn, "a turn starts only after the last one ended");
                        openTurn = s(e, "turnId");
                        assertTrue(seenTurns.add(openTurn), "turn ids are unique");
                        correctThisTurn.clear();
                    }
                    case "TURN_ENDED" -> {
                        assertEquals(openTurn, s(e, "turnId"));
                        assertEquals(correctThisTurn.size(), i(e, "correctCount"));
                        assertEquals(i(e, "guesserCount") == i(e, "correctCount"), s(e, "reason").equals("all_guessed"));
                        openTurn = null;
                    }
                    case "GUESS" -> {
                        assertEquals(openTurn, s(e, "turnId"));
                        String player = s(e, "playerId");
                        assertFalse(correctThisTurn.contains(player), "nobody guesses again after getting it");
                        if (s(e, "kind").equals("correct")) {
                            correctThisTurn.add(player);
                            assertEquals(correctThisTurn.size(), i(e, "correctOrder"));
                            assertTrue(i(e, "points") > 0);
                        }
                        if (isBot.get(player)) {
                            assertTrue(pendingAiAttempt != null && s(pendingAiAttempt, "playerId").equals(player),
                                    "every AI guess has a telemetry attempt just before the server's verdict");
                            assertEquals(s(e, "turnId"), s(pendingAiAttempt, "turnId"));
                        }
                        pendingAiAttempt = null;
                    }
                    case "AI_GUESS_ATTEMPT" -> {
                        assertTrue(isBot.get(s(e, "playerId")), "only bots send telemetry");
                        pendingAiAttempt = e;
                    }
                    case "AI_SKETCH_PLANNED", "AI_SKETCH_DRAWN", "STROKE" -> assertEquals(openTurn, s(e, "turnId"));
                    default -> { }
                }
            }
            assertEquals(null, openTurn, "the last turn ended");
        }
    }

    @Test
    void theSameSeedPlaysTheSameGame() {
        List<SimulatedGame.Event> a = play(42, 0.3);
        List<SimulatedGame.Event> b = play(42, 0.3);
        assertEquals(a.size(), b.size());
        for (int i = 0; i < a.size(); i++) {
            assertEquals(a.get(i).type(), b.get(i).type());
            assertEquals(a.get(i).payload(), b.get(i).payload());
        }
    }

    @Test
    void easyWordsAreGuessedMoreOftenThanHardOnes() {
        Map<String, int[]> byCategory = new HashMap<>(); // category -> [correct guesses, turns]
        for (long seed = 0; seed < 400; seed++) {
            String category = null;
            for (SimulatedGame.Event e : play(seed, 0.3)) {
                if (e.type().equals("WORD_CHOSEN")) category = s(e, "category");
                if (e.type().equals("TURN_ENDED")) {
                    int[] c = byCategory.computeIfAbsent(category, k -> new int[2]);
                    c[0] += i(e, "correctCount");
                    c[1] += i(e, "guesserCount");
                }
            }
        }
        double easy = byCategory.get("easy")[0] / (double) byCategory.get("easy")[1];
        double medium = byCategory.get("medium")[0] / (double) byCategory.get("medium")[1];
        double hard = byCategory.get("hard")[0] / (double) byCategory.get("hard")[1];
        assertTrue(easy > medium && medium > hard, "easy " + easy + ", medium " + medium + ", hard " + hard);
    }
}
