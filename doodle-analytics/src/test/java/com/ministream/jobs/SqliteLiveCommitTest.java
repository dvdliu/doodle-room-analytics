package com.ministream.jobs;

import com.ministream.stream.StreamEnvironment;
import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.connectors.JdbcUpsertSink;
import com.ministream.stream.runtime.JobHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A live job without checkpoints whose input goes quiet. The last results must still be committed
 * by the commit interval, not left in an open transaction that is rolled back when the job stops.
 */
class SqliteLiveCommitTest {

    @TempDir
    Path dir;

    /**
     * Reads the row count without ever creating the database. If this test created the file at
     * the same moment as the sink, SQLite could decide the sink's file had been swapped out from
     * under it and refuse to write, so the test only opens a file the sink has already made.
     */
    private static long count(String db) throws Exception {
        if (!java.nio.file.Files.exists(Path.of(db))) {
            return 0;
        }
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db);
             ResultSet rs = c.createStatement().executeQuery("SELECT count(*) FROM items")) {
            return rs.next() ? rs.getLong(1) : 0;
        } catch (java.sql.SQLException e) {
            if (e.getMessage().contains("no such table")) {
                return 0; // the sink has not created it yet
            }
            throw e;
        }
    }

    @Test
    void aBurstFollowedBySilenceIsStillCommitted() throws Exception {
        String db = dir.resolve("live.db").toString();
        List<Integer> burst = new ArrayList<>();
        for (int i = 0; i < 50; i++) burst.add(i);

        StreamEnvironment env = StreamEnvironment.create();
        env.fromSource(CollectionSource.of(burst).continuous(), WatermarkStrategy.noWatermarks(), "burst")
                .sinkTo(JdbcUpsertSink.<Integer>builder()
                        .url("jdbc:sqlite:" + db)
                        .createTable("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)")
                        .table("items").columns("id").keyColumns("id")
                        .values(i -> new Object[]{i})
                        .commitInterval(Duration.ofMillis(200))
                        .build());
        JobHandle job = env.execute("live");

        long deadline = System.currentTimeMillis() + 3000;
        while (count(db) < 50 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        String why = "";
        if (count(db) < 50 && !job.isRunning()) {
            try {
                job.await(Duration.ofMillis(10));
            } catch (Exception e) {
                why = ", the job failed with " + e.getCause();
            }
        }
        assertEquals(50, count(db), "the whole burst should be committed while the job is still running" + why);
        assertTrue(job.isRunning());
        job.cancel();
        assertTrue(job.await(Duration.ofSeconds(5)));
        assertEquals(50, count(db), "and stopping the job must not roll it back");
    }
}
