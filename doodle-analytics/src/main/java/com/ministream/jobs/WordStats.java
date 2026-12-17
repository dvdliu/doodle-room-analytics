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
