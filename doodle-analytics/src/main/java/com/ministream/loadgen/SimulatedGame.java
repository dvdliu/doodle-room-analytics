package com.ministream.loadgen;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/**
 * One simulated Pictionary room that plays a whole game and produces the same events the real
 * Doodle Room publisher and AI player telemetry would.
 *
 * Events come out one at a time from {@link #next()}, and a turn's events are planned when the
 * previous turn's run out. The numbers are made up but shaped like real play so the analytics
 * jobs have something to find.
 * <ul>
 *   <li>Easy words get guessed more often and sooner than hard ones.</li>
 *   <li>Guesses get more likely to be right as more of the drawing is done.</li>
 *   <li>AI players guess a bit worse than humans on hard words, and an AI drawing that fell back
 *       to the placeholder shape is rarely guessed.</li>
 *   <li>Every AI guess attempt is followed by the server's GUESS verdict with the same turn id,
 *       the same way the real bot and server report it.</li>
 * </ul>
 */
final class SimulatedGame {

    /** An event before it gets its envelope id and time. */
    record Event(String source, String type, String roomCode, JsonObject payload) {
    }

    static final String DOODLE = "doodle-room";
    static final String AI = "ai-player";
    static final String MODEL = "claude-sonnet-5";

    private static final String CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

    private static final class Player {
        final String id;
        final boolean bot;
        int score;

        Player(String id, boolean bot) {
            this.id = id;
            this.bot = bot;
        }
    }

    private final Random rng;
    private final String roomCode;
    private final String gameId;
    private final List<Player> players = new ArrayList<>();
    private final int rounds;
    private final int drawSeconds;
    private final Deque<Event> pending = new ArrayDeque<>();
    private int round;
    private int drawerIndex = -1;
    private boolean finished;

    SimulatedGame(Random rng, double botFraction) {
        this.rng = rng;
        this.roomCode = roomCode(rng);
        this.gameId = "g_" + hex8();
        this.rounds = 1 + rng.nextInt(3);
        this.drawSeconds = rng.nextBoolean() ? 60 : 80;
        int count = 2 + rng.nextInt(5);
        for (int i = 0; i < count; i++) {
            players.add(new Player("p_" + hex8(), rng.nextDouble() < botFraction));
        }

        Player host = players.get(0);
        JsonObject created = new JsonObject();
        created.addProperty("hostId", host.id);
        created.addProperty("hostIsBot", host.bot);
        emit(DOODLE, "ROOM_CREATED", created);
        for (int i = 0; i < players.size(); i++) {
            JsonObject joined = playerFields(players.get(i));
            joined.addProperty("playerCount", i + 1);
            emit(DOODLE, "PLAYER_JOINED", joined);
        }
        JsonObject started = new JsonObject();
        started.addProperty("gameId", gameId);
        started.addProperty("rounds", rounds);
        started.addProperty("drawSeconds", drawSeconds);
        JsonArray cats = new JsonArray();
        cats.add("easy");
        cats.add("medium");
        cats.add("hard");
        started.add("categories", cats);
        started.addProperty("customWordCount", 0);
        started.addProperty("playerCount", players.size());
        started.addProperty("botCount", players.stream().filter(p -> p.bot).count());
        emit(DOODLE, "GAME_STARTED", started);
    }

    String roomCode() {
        return roomCode;
    }

    /** The next event, or null once the game is over and every event has been handed out. */
    Event next() {
        while (pending.isEmpty() && !finished) {
            planNextTurn();
        }
        return pending.poll();
    }

    boolean isDone() {
        return finished && pending.isEmpty();
    }

    private void planNextTurn() {
        drawerIndex++;
        if (drawerIndex >= players.size()) {
            drawerIndex = 0;
            round++;
        }
        if (round >= rounds) {
            endGame();
            finished = true;
            return;
        }
        playTurn(players.get(drawerIndex));
    }

    private void playTurn(Player drawer) {
        String turnId = "t_" + hex8();

        JsonObject started = turnFields(turnId);
        started.addProperty("round", round + 1);
        started.addProperty("drawerId", drawer.id);
        started.addProperty("drawerIsBot", drawer.bot);
        emit(DOODLE, "TURN_STARTED", started);

        // The real bot picks the shortest option. People pick anything, and sometimes run out the pick timer.
        List<String> options = WordList.pickOptions(rng);
        String word = drawer.bot
                ? Collections.min(options, (a, b) -> Integer.compare(a.length(), b.length()))
                : options.get(rng.nextInt(options.size()));
        String category = WordList.categoryOf(word);
        JsonObject chosen = turnFields(turnId);
        chosen.addProperty("word", word);
        chosen.addProperty("category", category);
        JsonArray offered = new JsonArray();
        options.forEach(offered::add);
        chosen.add("optionsOffered", offered);
        chosen.addProperty("autoPicked", !drawer.bot && rng.nextDouble() < 0.1);
        chosen.addProperty("drawerIsBot", drawer.bot);
        emit(DOODLE, "WORD_CHOSEN", chosen);

        int plannedStrokes = 4 + rng.nextInt(9);
        double drawerSkill = 0.6 + rng.nextDouble() * 0.4;
        if (drawer.bot) {
            boolean fallback = rng.nextDouble() < 0.08;
            if (fallback) {
                plannedStrokes = 3;
                drawerSkill = 0.15;
            }
            JsonObject planned = aiFields(turnId, drawer);
            planned.addProperty("word", word);
            planned.addProperty("strokeCount", plannedStrokes);
            planned.addProperty("pointCount", plannedStrokes * (6 + rng.nextInt(14)));
            planned.addProperty("latencyMs", 1500 + rng.nextInt(4500));
            planned.addProperty("inputTokens", 280 + rng.nextInt(60));
            planned.addProperty("outputTokens", 350 + rng.nextInt(600));
            planned.addProperty("usedFallback", fallback);
            emit(AI, "AI_SKETCH_PLANNED", planned);
        }

        double difficulty = switch (category) {
            case "easy" -> 1.0;
            case "medium" -> 0.65;
            case "hard" -> 0.3;
            default -> 0.6;
        };

        List<Player> guessers = new ArrayList<>();
        for (Player p : players) if (p != drawer) guessers.add(p);
        Set<Player> guessed = new HashSet<>();
        Map<Player, Integer> attempts = new HashMap<>();
        int correctOrder = 0;
        int strokesSent = 0;
        int pointsSent = 0;
        int secondsLeft = drawSeconds;

        for (int s = 1; s <= plannedStrokes && guessed.size() < guessers.size(); s++) {
            boolean line = rng.nextDouble() < 0.1;
            int points = line ? 2 : 8 + rng.nextInt(50);
            JsonObject stroke = turnFields(turnId);
            stroke.addProperty("drawerIsBot", drawer.bot);
            stroke.addProperty("tool", line ? "line" : "pen");
            stroke.addProperty("pointCount", points);
            stroke.addProperty("brushSize", 2 + rng.nextInt(11));
            stroke.addProperty("clear", false);
            emit(DOODLE, "STROKE", stroke);
            strokesSent++;
            pointsSent += points;

            double progress = s / (double) plannedStrokes;
            secondsLeft = Math.max(1, drawSeconds - (int) (progress * drawSeconds * 0.9));

            List<Player> order = new ArrayList<>(guessers);
            Collections.shuffle(order, rng);
            for (Player g : order) {
                if (guessed.contains(g) || rng.nextDouble() > 0.45) continue;
                double skill = g.bot ? 0.9 - 0.4 * (1 - difficulty) : 1.0;
                boolean correct = rng.nextDouble() < Math.min(0.9, difficulty * drawerSkill * skill * progress * 1.6);
                String kind = correct ? "correct" : rng.nextDouble() < 0.12 ? "close" : "normal";
                int earned = correct ? Math.max(20, 100 - 20 * correctOrder) + Math.min(30, secondsLeft / 2) : 0;

                if (g.bot) {
                    int attempt = attempts.merge(g, 1, Integer::sum);
                    JsonObject ai = aiFields(turnId, g);
                    ai.addProperty("attemptNumber", attempt);
                    ai.addProperty("guess", correct ? word : WordList.randomOther(rng, word));
                    ai.addProperty("sent", true);
                    ai.addProperty("passed", false);
                    ai.addProperty("repeated", false);
                    ai.addProperty("strokesOnCanvas", s);
                    ai.addProperty("pointsOnCanvas", pointsSent);
                    int letters = word.replace(" ", "").length();
                    ai.addProperty("lettersRevealed", (int) (progress * Math.min(5, letters / 2)));
                    ai.addProperty("letterCount", letters);
                    ai.addProperty("secondsLeft", secondsLeft);
                    ai.addProperty("latencyMs", 700 + rng.nextInt(2200));
                    ai.addProperty("inputTokens", 1100 + rng.nextInt(500));
                    ai.addProperty("outputTokens", 2 + rng.nextInt(5));
                    emit(AI, "AI_GUESS_ATTEMPT", ai);
                }

                JsonObject guess = turnFields(turnId);
                guess.addProperty("playerId", g.id);
                guess.addProperty("isBot", g.bot);
                guess.addProperty("kind", kind);
                guess.addProperty("secondsLeft", secondsLeft);
                guess.addProperty("points", earned);
                guess.addProperty("correctOrder", correct ? ++correctOrder : 0);
                emit(DOODLE, "GUESS", guess);
                if (correct) {
                    guessed.add(g);
                    g.score += earned;
                    drawer.score += 10;
                }
            }
        }

        boolean allGuessed = guessed.size() == guessers.size();
        int secondsUsed = allGuessed ? drawSeconds - secondsLeft : drawSeconds;
        if (drawer.bot) {
            JsonObject drawn = aiFields(turnId, drawer);
            drawn.addProperty("word", word);
            drawn.addProperty("completed", strokesSent == plannedStrokes);
            drawn.addProperty("strokesPlanned", plannedStrokes);
            drawn.addProperty("strokesSent", strokesSent);
            drawn.addProperty("pointsSent", pointsSent);
            drawn.addProperty("planWaitMs", rng.nextInt(1500));
            drawn.addProperty("secondsUsed", secondsUsed);
            drawn.addProperty("fractionOfDrawTime", Math.round(1000.0 * secondsUsed / drawSeconds) / 1000.0);
            emit(AI, "AI_SKETCH_DRAWN", drawn);
        }

        JsonObject ended = turnFields(turnId);
        ended.addProperty("word", word);
        ended.addProperty("reason", allGuessed ? "all_guessed" : "timeout");
        ended.addProperty("correctCount", guessed.size());
        ended.addProperty("guesserCount", guessers.size());
        ended.addProperty("secondsUsed", secondsUsed);
        ended.addProperty("strokeCount", strokesSent);
        ended.addProperty("drawerIsBot", drawer.bot);
        emit(DOODLE, "TURN_ENDED", ended);
    }

    private void endGame() {
        List<Player> ranked = new ArrayList<>(players);
        ranked.sort((a, b) -> b.score - a.score);
        JsonObject over = new JsonObject();
        over.addProperty("gameId", gameId);
        over.addProperty("roundsPlayed", rounds);
        JsonArray scores = new JsonArray();
        for (int i = 0; i < ranked.size(); i++) {
            JsonObject s = playerFields(ranked.get(i));
            s.addProperty("score", ranked.get(i).score);
            s.addProperty("rank", i + 1);
            scores.add(s);
        }
        over.add("scores", scores);
        emit(DOODLE, "GAME_OVER", over);
        for (int i = 0; i < players.size(); i++) {
            JsonObject left = playerFields(players.get(i));
            left.addProperty("playerCount", players.size() - i - 1);
            left.addProperty("phase", "GAME_OVER");
            emit(DOODLE, "PLAYER_LEFT", left);
        }
    }

    private JsonObject turnFields(String turnId) {
        JsonObject o = new JsonObject();
        o.addProperty("gameId", gameId);
        o.addProperty("turnId", turnId);
        return o;
    }

    private JsonObject aiFields(String turnId, Player bot) {
        JsonObject o = turnFields(turnId);
        o.addProperty("playerId", bot.id);
        o.addProperty("mode", "claude");
        o.addProperty("model", MODEL);
        return o;
    }

    private static JsonObject playerFields(Player p) {
        JsonObject o = new JsonObject();
        o.addProperty("playerId", p.id);
        o.addProperty("isBot", p.bot);
        return o;
    }

    private void emit(String source, String type, JsonObject payload) {
        pending.add(new Event(source, type, roomCode, payload));
    }

    private String hex8() {
        return String.format("%08x", rng.nextInt());
    }

    private static String roomCode(Random rng) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 5; i++) sb.append(CODE_CHARS.charAt(rng.nextInt(CODE_CHARS.length())));
        return sb.toString();
    }
}
