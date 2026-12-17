package com.ministream.jobs;

import com.google.gson.JsonObject;
import com.ministream.stream.WindowResult;
import com.ministream.stream.functions.AggregateFunction;

/** How one word did over a window of turns. */
public record WordStats(String word, long turns, long guessers, long correctGuesses, long secondsUsed) {

    /** Share of guessers who got it, from 0 to 1. */
    public double correctRate() {
        return guessers == 0 ? 0 : (double) correctGuesses / guessers;
    }

    public double averageSecondsUsed() {
        return turns == 0 ? 0 : (double) secondsUsed / turns;
    }

    public static String toJson(WindowResult<String, WordStats> r) {
        JsonObject o = new JsonObject();
        o.addProperty("word", r.key());
        o.addProperty("windowStart", r.windowStart());
        o.addProperty("windowEnd", r.windowEnd());
        o.addProperty("turns", r.value().turns());
        o.addProperty("guessers", r.value().guessers());
        o.addProperty("correctGuesses", r.value().correctGuesses());
        o.addProperty("correctRate", Math.round(r.value().correctRate() * 1000) / 1000.0);
        o.addProperty("averageSecondsUsed", Math.round(r.value().averageSecondsUsed() * 10) / 10.0);
        o.addProperty("lateFiring", r.lateFiring());
        return o.toString();
    }

    static final String TABLE = """
                        CREATE TABLE IF NOT EXISTS word_stats (
                            word TEXT NOT NULL,
                            window_start INTEGER NOT NULL,
                            window_end INTEGER NOT NULL,
                            turns INTEGER NOT NULL,
                            guessers INTEGER NOT NULL,
                            correct_guesses INTEGER NOT NULL,
                            correct_rate REAL NOT NULL,
                            average_seconds_used REAL NOT NULL,
                            late_firing INTEGER NOT NULL,
                            PRIMARY KEY (word, window_start))""";

    /**
     * Upserts results into a word_stats table keyed by word and window start, so a window that
     * fires again, late or after a restore, overwrites its row.
     */
    public static com.ministream.stream.connectors.JdbcUpsertSink<WindowResult<String, WordStats>> sqliteSink(String dbPath) {
        return com.ministream.stream.connectors.JdbcUpsertSink.<WindowResult<String, WordStats>>builder()
                .url("jdbc:sqlite:" + dbPath)
                .setupSql("PRAGMA busy_timeout=10000") // first, so the statements after it wait instead of failing
                .setupSql("PRAGMA journal_mode=WAL") // lets the dashboard read while the job writes
                .createTable(TABLE)
                .table("word_stats")
                .columns("word", "window_start", "window_end", "turns", "guessers", "correct_guesses",
                        "correct_rate", "average_seconds_used", "late_firing")
                .keyColumns("word", "window_start")
                .values(r -> new Object[]{r.key(), r.windowStart(), r.windowEnd(), r.value().turns(), r.value().guessers(),
                        r.value().correctGuesses(), r.value().correctRate(), r.value().averageSecondsUsed(), r.lateFiring() ? 1 : 0})
                .build();
    }

    /** Running totals for one word in one window. */
    public static final class Totals implements java.io.Serializable {
        String word;
        long turns;
        long guessers;
        long correct;
        long seconds;
    }

    /**
     * Adds up TURN_ENDED events for one word. One instance is shared by every key and subtask, so
     * everything, including the word itself, lives in the accumulator and never in a field here.
     */
    public static final class Aggregate implements AggregateFunction<GameEvent, Totals, WordStats> {

        @Override
        public Totals createAccumulator() {
            return new Totals();
        }

        @Override
        public Totals add(GameEvent e, Totals acc) {
            acc.word = e.string("word");
            acc.turns++;
            acc.guessers += e.integer("guesserCount");
            acc.correct += e.integer("correctCount");
            acc.seconds += e.integer("secondsUsed");
            return acc;
        }

        @Override
        public WordStats getResult(Totals acc) {
            return new WordStats(acc.word, acc.turns, acc.guessers, acc.correct, acc.seconds);
        }

        @Override
        public Totals merge(Totals a, Totals b) {
            Totals out = new Totals();
            out.word = a.word != null ? a.word : b.word;
            out.turns = a.turns + b.turns;
            out.guessers = a.guessers + b.guessers;
            out.correct = a.correct + b.correct;
            out.seconds = a.seconds + b.seconds;
            return out;
        }
    }
}
