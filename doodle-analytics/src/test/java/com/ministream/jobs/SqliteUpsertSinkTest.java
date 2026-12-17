package com.ministream.jobs;

import com.ministream.stream.connectors.JdbcUpsertSink;
import com.ministream.stream.connectors.SinkWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The JDBC upsert sink against a real SQLite file. */
class SqliteUpsertSinkTest {

    @TempDir
    Path dir;

    record Score(String player, long window, int points) {
    }

    private JdbcUpsertSink<Score> sink(String db) {
        return JdbcUpsertSink.<Score>builder()
                .url("jdbc:sqlite:" + db)
                .createTable("CREATE TABLE IF NOT EXISTS scores (player TEXT, window INTEGER, points INTEGER, PRIMARY KEY (player, window))")
                .table("scores")
                .columns("player", "window", "points")
                .keyColumns("player", "window")
                .values(s -> new Object[]{s.player(), s.window(), s.points()})
                .commitInterval(java.time.Duration.ofHours(1)) // only commit when flushed, to test transactions
                .build();
    }

    private static Map<String, Integer> rows(String db) throws Exception {
        Map<String, Integer> out = new TreeMap<>();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db);
             ResultSet rs = c.createStatement().executeQuery("SELECT player, window, points FROM scores")) {
            while (rs.next()) {
                out.put(rs.getString(1) + "@" + rs.getLong(2), rs.getInt(3));
            }
        }
        return out;
    }

    @Test
    void writingTheSameKeyAgainUpdatesTheRowInsteadOfAddingOne() throws Exception {
        String db = dir.resolve("a.db").toString();
        SinkWriter<Score> w = sink(db).createWriter(0, 1);
        w.write(new Score("ann", 0, 5), 0);
        w.write(new Score("bob", 0, 3), 0);
        w.write(new Score("ann", 0, 7), 0);  // a later result for the same window
        w.write(new Score("ann", 60, 1), 0); // a different window
        w.flush();
        w.close();
        assertEquals(Map.of("ann@0", 7, "bob@0", 3, "ann@60", 1), rows(db));
    }

    @Test
    void rowsNotFlushedByACheckpointAreRolledBack() throws Exception {
        String db = dir.resolve("b.db").toString();
        SinkWriter<Score> w = sink(db).createWriter(0, 1);
        w.write(new Score("ann", 0, 5), 0);
        w.flush(); // a checkpoint barrier reached the sink
        w.write(new Score("ann", 0, 9), 0);
        w.write(new Score("bob", 0, 2), 0);
        w.close(); // the attempt failed before the next checkpoint
        assertEquals(Map.of("ann@0", 5), rows(db), "only what was flushed survives");

        SinkWriter<Score> retry = sink(db).createWriter(0, 1);
        retry.write(new Score("ann", 0, 9), 0); // the replay after the restore
        retry.write(new Score("bob", 0, 2), 0);
        retry.flush();
        retry.close();
        assertEquals(Map.of("ann@0", 9, "bob@0", 2), rows(db));
    }

    @Test
    void keyColumnsMustBeAmongTheColumns() {
        assertThrows(IllegalStateException.class, () -> JdbcUpsertSink.<Score>builder().url("x").table("t")
                .columns("a").keyColumns("b").values(s -> new Object[0]).build());
    }
}
