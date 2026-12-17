package com.ministream.dashboard;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import org.sqlite.SQLiteConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Reads everything the dashboard shows from the analytics SQLite file, as one JSON object.
 *
 * The file is opened read only, and only once it exists. A reader that creates the file at the
 * same moment as a job's sink can make SQLite treat the sink's file as moved and refuse its
 * writes, so the dashboard never creates it. Until the analytics job has made it, the answer
 * says so instead.
 */
public final class DashboardData {

    private final Path dbPath;
    private final int minTurns;

    public DashboardData(Path dbPath, int minTurns) {
        this.dbPath = dbPath;
        this.minTurns = minTurns;
    }

    public JsonObject load() throws SQLException {
        JsonObject out = new JsonObject();
        if (!Files.exists(dbPath)) {
            out.addProperty("status", "waiting");
            out.addProperty("message", "No analytics yet. Start the analytics job with --sqlite " + dbPath + ".");
            return out;
        }
        SQLiteConfig config = new SQLiteConfig();
        config.setReadOnly(true);
        config.setBusyTimeout(5000);
        try (Connection c = config.createConnection("jdbc:sqlite:" + dbPath)) {
            out.addProperty("status", "ok");
            out.addProperty("updatedAt", scalar(c, """
                    SELECT MAX(t) FROM (SELECT MAX(window_end) t FROM word_stats UNION ALL SELECT MAX(window_end) FROM active_rooms
                                        UNION ALL SELECT MAX(window_end) FROM ai_stats)"""));
            out.add("activity", rows(c, """
                    SELECT window_start, window_end, rooms, players, bots, events FROM
                      (SELECT * FROM active_rooms ORDER BY window_start DESC LIMIT 120) ORDER BY window_start"""));
            out.add("guessing", rows(c, """
                    SELECT player_type, SUM(guesses) guesses, SUM(correct) correct,
                           1.0 * SUM(correct) / MAX(SUM(guesses), 1) correct_rate,
                           SUM(avg_seconds_left_when_correct * correct) / MAX(SUM(correct), 1) avg_seconds_left_when_correct
                    FROM guessing_stats GROUP BY player_type ORDER BY player_type"""));
            out.add("drawing", rows(c, """
                    SELECT drawer_type, SUM(turns) turns, SUM(guessers) guessers, SUM(correct_guesses) correct_guesses,
                           1.0 * SUM(correct_guesses) / MAX(SUM(guessers), 1) guessed_rate,
                           SUM(avg_strokes * turns) / MAX(SUM(turns), 1) avg_strokes
                    FROM drawing_stats GROUP BY drawer_type ORDER BY drawer_type"""));
            String words = """
                    SELECT word, SUM(turns) turns, 1.0 * SUM(correct_guesses) / MAX(SUM(guessers), 1) correct_rate,
                           SUM(average_seconds_used * turns) / MAX(SUM(turns), 1) avg_seconds_used
                    FROM word_stats GROUP BY word HAVING SUM(turns) >= ? ORDER BY correct_rate %s, turns DESC LIMIT 8""";
            out.add("hardestWords", rows(c, words.formatted("ASC"), minTurns));
            out.add("easiestWords", rows(c, words.formatted("DESC"), minTurns));
            out.add("aiMisses", rows(c, """
                    SELECT w.word, w.correct_rate players_rate, a.correct_rate ai_rate, a.attempts ai_attempts,
                           w.correct_rate - a.correct_rate gap
                    FROM (SELECT word, 1.0 * SUM(correct_guesses) / MAX(SUM(guessers), 1) correct_rate FROM word_stats
                          GROUP BY word HAVING SUM(turns) >= ?) w
                    JOIN (SELECT word, SUM(attempts) attempts, 1.0 * SUM(correct) / SUM(attempts) correct_rate FROM ai_guess_quality
                          GROUP BY word HAVING SUM(attempts) >= 5) a ON a.word = w.word
                    ORDER BY gap DESC LIMIT 8""", minTurns));
            out.add("ai", rows(c, """
                    SELECT SUM(attempts) attempts, SUM(correct) correct, 1.0 * SUM(correct) / MAX(SUM(attempts), 1) correct_rate,
                           1.0 * SUM(input_tokens + output_tokens) / MAX(SUM(correct), 1) tokens_per_correct,
                           (SELECT p50_latency_ms FROM ai_stats ORDER BY window_start DESC LIMIT 1) p50_latency_ms,
                           (SELECT p95_latency_ms FROM ai_stats ORDER BY window_start DESC LIMIT 1) p95_latency_ms
                    FROM ai_stats""").get(0).getAsJsonObject());
            out.addProperty("minTurns", minTurns);
        } catch (SQLException e) {
            if (e.getMessage() != null && e.getMessage().contains("no such table")) {
                out = new JsonObject();
                out.addProperty("status", "waiting");
                out.addProperty("message", "The analytics job is still creating its tables.");
                return out;
            }
            throw e;
        }
        return out;
    }

    private static Long scalar(Connection c, String sql) throws SQLException {
        try (ResultSet rs = c.createStatement().executeQuery(sql)) {
            return rs.next() && rs.getObject(1) != null ? rs.getLong(1) : null;
        }
    }

    private static JsonArray rows(Connection c, String sql, Object... params) throws SQLException {
        JsonArray out = new JsonArray();
        try (PreparedStatement st = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                st.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = st.executeQuery()) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    JsonObject row = new JsonObject();
                    for (int i = 1; i <= n; i++) {
                        Object v = rs.getObject(i);
                        String name = rs.getMetaData().getColumnLabel(i);
                        if (v instanceof Number num) {
                            row.addProperty(name, num);
                        } else {
                            row.addProperty(name, v == null ? null : v.toString());
                        }
                    }
                    out.add(row);
                }
            }
        }
        return out;
    }
}
