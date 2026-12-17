package com.ministream.jobs;

import com.ministream.stream.DataStream;
import com.ministream.stream.StreamEnvironment;
import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.WindowResult;
import com.ministream.stream.connectors.BrokerSource;
import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.windows.SlidingEventTimeWindows;
import com.ministream.stream.windows.TumblingEventTimeWindows;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

/**
 * Every analysis the dashboard shows, as one job over the clean topics, writing to SQLite.
 *
 * <pre>
 * game-events ─▶ drop repeats ─┬─▶ TURN_ENDED by word ─────────▶ word_stats
 *                              ├─▶ GUESS by AI or human ───────▶ guessing_stats
 *                              ├─▶ TURN_ENDED by drawer type ──▶ drawing_stats
 *                              ├─▶ every event, sliding ───────▶ active_rooms
 *                              └─▶ TURN_ENDED by turn ─┐
 *                                                      ├─ interval join ─┬─▶ by word ─▶ ai_guess_quality
 * ai-events ───▶ drop repeats ─▶ AI_GUESS_ATTEMPT ─────┘                 └─▶ overall ─▶ ai_stats
 * </pre>
 *
 * Every table is keyed by its group and window start, and written as upserts, so late firings and
 * replays after a restore overwrite rows instead of adding them.
 */
public final class AnalyticsJob {

    /** Window sizes, configurable so a short demo run still fills several windows. */
    public record Windows(Duration tumbling, Duration activeSize, Duration activeSlide) implements Serializable {
        public static Windows defaults() {
            return new Windows(Duration.ofMinutes(1), Duration.ofMinutes(5), Duration.ofSeconds(30));
        }
    }

    private static final Duration LATENESS = Duration.ofSeconds(30);

    static final String GUESSING_STATS_TABLE = """
            CREATE TABLE IF NOT EXISTS guessing_stats (player_type TEXT, window_start INTEGER, window_end INTEGER,
                                  guesses INTEGER, correct INTEGER, close INTEGER, correct_rate REAL, avg_seconds_left_when_correct REAL,
                                  PRIMARY KEY (player_type, window_start))""";

    static final String DRAWING_STATS_TABLE = """
            CREATE TABLE IF NOT EXISTS drawing_stats (drawer_type TEXT, window_start INTEGER, window_end INTEGER,
                                  turns INTEGER, guessers INTEGER, correct_guesses INTEGER, correct_rate REAL, all_guessed_turns INTEGER,
                                  avg_strokes REAL, avg_seconds_used REAL, PRIMARY KEY (drawer_type, window_start))""";

    static final String ACTIVE_ROOMS_TABLE = """
            CREATE TABLE IF NOT EXISTS active_rooms (window_start INTEGER PRIMARY KEY, window_end INTEGER,
                                  rooms INTEGER, players INTEGER, bots INTEGER, events INTEGER)""";

    static final String AI_GUESS_QUALITY_TABLE = """
            CREATE TABLE IF NOT EXISTS ai_guess_quality (word TEXT, window_start INTEGER, window_end INTEGER,
                                  attempts INTEGER, correct INTEGER, correct_rate REAL, avg_strokes_when_correct REAL,
                                  PRIMARY KEY (word, window_start))""";

    static final String AI_STATS_TABLE = """
            CREATE TABLE IF NOT EXISTS ai_stats (window_start INTEGER PRIMARY KEY, window_end INTEGER,
                                  attempts INTEGER, correct INTEGER, correct_rate REAL, p50_latency_ms INTEGER, p95_latency_ms INTEGER,
                                  input_tokens INTEGER, output_tokens INTEGER, tokens_per_correct REAL)""";


    private AnalyticsJob() {
    }

    /** Reads a clean topic with event time and drops repeats, which a restore of the cleaning job can cause. */
    public static DataStream<GameEvent> cleanTopic(StreamEnvironment env, String bootstrap, String topic, boolean bounded) {
        BrokerSource.Builder<GameEvent> source = BrokerSource.<GameEvent>builder()
                .bootstrap(bootstrap).topic(topic).deserializer(GameEvent::parse);
        if (bounded) {
            source.bounded();
        }
        return env.fromSource(source.build(),
                        WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner(GameEvent::eventTime)
                                .withIdleness(Duration.ofSeconds(10)),
                        topic)
                .keyBy(GameEvent::roomCode)
                .process(DropDuplicates::new)
                .name("DropDuplicates(" + topic + ")");
    }

    /** Wires every analysis from the two clean streams into SQLite tables in dbPath. */
    public static void build(DataStream<GameEvent> game, DataStream<GameEvent> ai, Windows w, String dbPath) throws java.sql.SQLException {
        Sqlite.prepare(dbPath, WordStats.TABLE, GUESSING_STATS_TABLE, DRAWING_STATS_TABLE, ACTIVE_ROOMS_TABLE,
                AI_GUESS_QUALITY_TABLE, AI_STATS_TABLE);
        TumblingEventTimeWindows tumbling = TumblingEventTimeWindows.of(w.tumbling());

        DataStream<GameEvent> turnsEnded = game.filter(e -> e.type().equals("TURN_ENDED")).name("TurnEnded");

        // How hard each word is.
        turnsEnded.filter(e -> e.has("word"))
                .keyBy(e -> e.string("word"))
                .window(tumbling).allowedLateness(LATENESS)
                .aggregate(new WordStats.Aggregate())
                .sinkTo(WordStats.sqliteSink(dbPath)).setParallelism(1).name("word_stats");

        // AI and human guessers.
        game.filter(e -> e.type().equals("GUESS"))
                .keyBy(e -> e.payload().get("isBot").getAsBoolean() ? "ai" : "human")
                .window(tumbling).allowedLateness(LATENESS)
                .aggregate(new GuessingAggregate())
                .sinkTo(Sqlite.<WindowResult<String, Guessing>>table(dbPath, GUESSING_STATS_TABLE,
                        "guessing_stats",
                        new String[]{"player_type", "window_start", "window_end", "guesses", "correct", "close", "correct_rate",
                                "avg_seconds_left_when_correct"},
                        new String[]{"player_type", "window_start"},
                        r -> new Object[]{r.key(), r.windowStart(), r.windowEnd(), r.value().guesses(), r.value().correct(),
                                r.value().close(), r.value().correctRate(), r.value().avgSecondsLeftWhenCorrect()}))
                .setParallelism(1).name("guessing_stats");

        // AI and human drawers, and how much drawing a guessed turn takes.
        turnsEnded.keyBy(e -> e.payload().get("drawerIsBot").getAsBoolean() ? "ai" : "human")
                .window(tumbling).allowedLateness(LATENESS)
                .aggregate(new DrawingAggregate())
                .sinkTo(Sqlite.<WindowResult<String, Drawing>>table(dbPath, DRAWING_STATS_TABLE,
                        "drawing_stats",
                        new String[]{"drawer_type", "window_start", "window_end", "turns", "guessers", "correct_guesses", "correct_rate",
                                "all_guessed_turns", "avg_strokes", "avg_seconds_used"},
                        new String[]{"drawer_type", "window_start"},
                        r -> new Object[]{r.key(), r.windowStart(), r.windowEnd(), r.value().turns(), r.value().guessers(),
                                r.value().correctGuesses(), r.value().correctRate(), r.value().allGuessedTurns(),
                                r.value().avgStrokes(), r.value().avgSecondsUsed()}))
                .setParallelism(1).name("drawing_stats");

        // Rooms and players active recently, as a rolling window.
        game.map(ActivityEvent::of).name("Activity")
                .keyBy(a -> "all")
                .window(SlidingEventTimeWindows.of(w.activeSize(), w.activeSlide())).allowedLateness(LATENESS)
                .aggregate(new ActivityAggregate())
                .sinkTo(Sqlite.<WindowResult<String, Activity>>table(dbPath, ACTIVE_ROOMS_TABLE,
                        "active_rooms",
                        new String[]{"window_start", "window_end", "rooms", "players", "bots", "events"},
                        new String[]{"window_start"},
                        r -> new Object[]{r.windowStart(), r.windowEnd(), r.value().rooms(), r.value().players(),
                                r.value().bots(), r.value().events()}))
                .setParallelism(1).name("active_rooms");

        // Each AI guess attempt, scored against the word its turn turned out to be.
        DataStream<Attempt> attempts = ai.filter(e -> e.type().equals("AI_GUESS_ATTEMPT") && e.has("guess"))
                .map(Attempt::of).name("Attempt");
        DataStream<TurnEnd> ends = turnsEnded.filter(e -> e.has("word")).map(TurnEnd::of).name("TurnEnd");
        DataStream<Scored> scored = attempts.keyBy(Attempt::turnId)
                .intervalJoin(ends.keyBy(TurnEnd::turnId))
                .between(Duration.ZERO, Duration.ofMinutes(10)) // the turn ends after the attempt, within 10 minutes
                .<Scored>process((a, t, out) -> out.collect(Scored.of(a, t)));

        scored.keyBy(Scored::word)
                .window(tumbling).allowedLateness(LATENESS)
                .aggregate(new AiAggregate())
                .sinkTo(Sqlite.<WindowResult<String, Ai>>table(dbPath, AI_GUESS_QUALITY_TABLE,
                        "ai_guess_quality",
                        new String[]{"word", "window_start", "window_end", "attempts", "correct", "correct_rate", "avg_strokes_when_correct"},
                        new String[]{"word", "window_start"},
                        r -> new Object[]{r.key(), r.windowStart(), r.windowEnd(), r.value().attempts(), r.value().correct(),
                                r.value().correctRate(), r.value().avgStrokesWhenCorrect()}))
                .setParallelism(1).name("ai_guess_quality");

        scored.keyBy(s -> "all")
                .window(tumbling).allowedLateness(LATENESS)
                .aggregate(new AiAggregate())
                .sinkTo(Sqlite.<WindowResult<String, Ai>>table(dbPath, AI_STATS_TABLE,
                        "ai_stats",
                        new String[]{"window_start", "window_end", "attempts", "correct", "correct_rate", "p50_latency_ms",
                                "p95_latency_ms", "input_tokens", "output_tokens", "tokens_per_correct"},
                        new String[]{"window_start"},
                        r -> new Object[]{r.windowStart(), r.windowEnd(), r.value().attempts(), r.value().correct(),
                                r.value().correctRate(), r.value().p50LatencyMs(), r.value().p95LatencyMs(),
                                r.value().inputTokens(), r.value().outputTokens(), r.value().tokensPerCorrect()}))
                .setParallelism(1).name("ai_stats");
    }

    // ── Small serializable records. Join buffers and window state go into checkpoints, and
    //    GameEvent's JSON payload is not serializable, so only the needed fields are kept. ──

    record Attempt(String turnId, String guess, int strokesOnCanvas, long latencyMs, long tokensIn, long tokensOut)
            implements Serializable {
        static Attempt of(GameEvent e) {
            return new Attempt(e.string("turnId"), e.string("guess"), e.has("strokesOnCanvas") ? e.integer("strokesOnCanvas") : 0,
                    e.has("latencyMs") ? e.integer("latencyMs") : 0,
                    e.has("inputTokens") ? e.integer("inputTokens") : 0, e.has("outputTokens") ? e.integer("outputTokens") : 0);
        }
    }

    record TurnEnd(String turnId, String word) implements Serializable {
        static TurnEnd of(GameEvent e) {
            return new TurnEnd(e.string("turnId"), e.string("word"));
        }
    }

    record Scored(String word, boolean correct, int strokesOnCanvas, long latencyMs, long tokensIn, long tokensOut)
            implements Serializable {
        static Scored of(Attempt a, TurnEnd t) {
            return new Scored(t.word(), a.guess().equals(t.word()), a.strokesOnCanvas(), a.latencyMs(), a.tokensIn(), a.tokensOut());
        }
    }

    record ActivityEvent(String room, String player, boolean bot) implements Serializable {
        static ActivityEvent of(GameEvent e) {
            String player = e.has("playerId") ? e.string("playerId") : e.has("drawerId") ? e.string("drawerId") : null;
            boolean bot = e.has("isBot") ? e.payload().get("isBot").getAsBoolean()
                    : e.has("drawerIsBot") && e.payload().get("drawerIsBot").getAsBoolean();
            return new ActivityEvent(e.roomCode(), player, bot);
        }
    }

    // ── Aggregates. Each keeps its totals in a Serializable accumulator and nothing in fields. ──

    public record Guessing(long guesses, long correct, long close, long secondsLeftWhenCorrect) {
        public double correctRate() {
            return guesses == 0 ? 0 : (double) correct / guesses;
        }

        public double avgSecondsLeftWhenCorrect() {
            return correct == 0 ? 0 : (double) secondsLeftWhenCorrect / correct;
        }
    }

    static final class GuessingAggregate implements AggregateFunction<GameEvent, long[], Guessing> {
        public long[] createAccumulator() {
            return new long[4];
        }

        public long[] add(GameEvent e, long[] acc) {
            String kind = e.string("kind");
            acc[0]++;
            if (kind.equals("correct")) {
                acc[1]++;
                acc[3] += e.integer("secondsLeft");
            } else if (kind.equals("close")) {
                acc[2]++;
            }
            return acc;
        }

        public Guessing getResult(long[] acc) {
            return new Guessing(acc[0], acc[1], acc[2], acc[3]);
        }

        public long[] merge(long[] a, long[] b) {
            long[] out = new long[4];
            for (int i = 0; i < 4; i++) out[i] = a[i] + b[i];
            return out;
        }
    }

    public record Drawing(long turns, long guessers, long correctGuesses, long allGuessedTurns, long strokes, long secondsUsed) {
        public double correctRate() {
            return guessers == 0 ? 0 : (double) correctGuesses / guessers;
        }

        public double avgStrokes() {
            return turns == 0 ? 0 : (double) strokes / turns;
        }

        public double avgSecondsUsed() {
            return turns == 0 ? 0 : (double) secondsUsed / turns;
        }
    }

    static final class DrawingAggregate implements AggregateFunction<GameEvent, long[], Drawing> {
        public long[] createAccumulator() {
            return new long[6];
        }

        public long[] add(GameEvent e, long[] acc) {
            acc[0]++;
            acc[1] += e.integer("guesserCount");
            acc[2] += e.integer("correctCount");
            if (e.string("reason").equals("all_guessed")) acc[3]++;
            acc[4] += e.integer("strokeCount");
            acc[5] += e.integer("secondsUsed");
            return acc;
        }

        public Drawing getResult(long[] acc) {
            return new Drawing(acc[0], acc[1], acc[2], acc[3], acc[4], acc[5]);
        }

        public long[] merge(long[] a, long[] b) {
            long[] out = new long[6];
            for (int i = 0; i < 6; i++) out[i] = a[i] + b[i];
            return out;
        }
    }

    public record Activity(int rooms, int players, int bots, long events) {
    }

    /** Distinct rooms and players. Sets are fine here since a window holds minutes of a modest number of rooms. */
    static final class ActivitySets implements Serializable {
        final HashSet<String> rooms = new HashSet<>();
        final HashSet<String> players = new HashSet<>();
        final HashSet<String> bots = new HashSet<>();
        long events;
    }

    static final class ActivityAggregate implements AggregateFunction<ActivityEvent, ActivitySets, Activity> {
        public ActivitySets createAccumulator() {
            return new ActivitySets();
        }

        public ActivitySets add(ActivityEvent a, ActivitySets acc) {
            acc.rooms.add(a.room());
            if (a.player() != null) {
                acc.players.add(a.player());
                if (a.bot()) acc.bots.add(a.player());
            }
            acc.events++;
            return acc;
        }

        public Activity getResult(ActivitySets acc) {
            return new Activity(acc.rooms.size(), acc.players.size(), acc.bots.size(), acc.events);
        }

        public ActivitySets merge(ActivitySets a, ActivitySets b) {
            ActivitySets out = new ActivitySets();
            out.rooms.addAll(a.rooms);
            out.rooms.addAll(b.rooms);
            out.players.addAll(a.players);
            out.players.addAll(b.players);
            out.bots.addAll(a.bots);
            out.bots.addAll(b.bots);
            out.events = a.events + b.events;
            return out;
        }
    }

    public record Ai(long attempts, long correct, long strokesWhenCorrect, long p50LatencyMs, long p95LatencyMs,
                     long inputTokens, long outputTokens) {
        public double correctRate() {
            return attempts == 0 ? 0 : (double) correct / attempts;
        }

        public double avgStrokesWhenCorrect() {
            return correct == 0 ? 0 : (double) strokesWhenCorrect / correct;
        }

        /** Tokens spent per correct guess, counting the wrong attempts that came before it. */
        public double tokensPerCorrect() {
            return correct == 0 ? 0 : (double) (inputTokens + outputTokens) / correct;
        }
    }

    static final class AiTotals implements Serializable {
        long attempts;
        long correct;
        long strokesWhenCorrect;
        long tokensIn;
        long tokensOut;
        final ArrayList<Long> latencies = new ArrayList<>();
    }

    static final class AiAggregate implements AggregateFunction<Scored, AiTotals, Ai> {
        public AiTotals createAccumulator() {
            return new AiTotals();
        }

        public AiTotals add(Scored s, AiTotals acc) {
            acc.attempts++;
            if (s.correct()) {
                acc.correct++;
                acc.strokesWhenCorrect += s.strokesOnCanvas();
            }
            acc.tokensIn += s.tokensIn();
            acc.tokensOut += s.tokensOut();
            acc.latencies.add(s.latencyMs());
            return acc;
        }

        public Ai getResult(AiTotals acc) {
            List<Long> sorted = new ArrayList<>(acc.latencies);
            Collections.sort(sorted);
            return new Ai(acc.attempts, acc.correct, acc.strokesWhenCorrect, percentile(sorted, 0.5), percentile(sorted, 0.95),
                    acc.tokensIn, acc.tokensOut);
        }

        public AiTotals merge(AiTotals a, AiTotals b) {
            AiTotals out = new AiTotals();
            out.attempts = a.attempts + b.attempts;
            out.correct = a.correct + b.correct;
            out.strokesWhenCorrect = a.strokesWhenCorrect + b.strokesWhenCorrect;
            out.tokensIn = a.tokensIn + b.tokensIn;
            out.tokensOut = a.tokensOut + b.tokensOut;
            out.latencies.addAll(a.latencies);
            out.latencies.addAll(b.latencies);
            return out;
        }

        private static long percentile(List<Long> sorted, double p) {
            return sorted.isEmpty() ? 0 : sorted.get(Math.min(sorted.size() - 1, (int) Math.ceil(p * sorted.size()) - 1));
        }
    }

    public static void main(String[] args) throws Exception {
        JobOptions opts = JobOptions.parse(args);
        String db = null;
        Windows w = Windows.defaults();
        for (int i = 0; i < opts.extras.size(); i++) {
            switch (opts.extras.get(i)) {
                case "--sqlite" -> db = opts.extras.get(++i);
                case "--window-seconds" -> w = new Windows(Duration.ofSeconds(Long.parseLong(opts.extras.get(++i))), w.activeSize(), w.activeSlide());
                case "--active-window-seconds" -> w = new Windows(w.tumbling(), Duration.ofSeconds(Long.parseLong(opts.extras.get(++i))), w.activeSlide());
                case "--active-slide-seconds" -> w = new Windows(w.tumbling(), w.activeSize(), Duration.ofSeconds(Long.parseLong(opts.extras.get(++i))));
                default -> {
                    db = null;
                    i = opts.extras.size(); // an unknown flag, so stop and print the usage
                }
            }
        }
        if (db == null) {
            System.err.println("usage: AnalyticsJob --sqlite PATH " + JobOptions.USAGE
                    + "\n                    [--window-seconds N] [--active-window-seconds N] [--active-slide-seconds N]");
            System.exit(2);
        }
        StreamEnvironment env = opts.environment();
        build(cleanTopic(env, opts.bootstrap, "game-events", opts.bounded),
                cleanTopic(env, opts.bootstrap, "ai-events", opts.bounded), w, db);
        JobOptions.runAndReport(env, "analytics");
    }
}
