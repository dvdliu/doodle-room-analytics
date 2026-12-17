package com.ministream.jobs;

/** Lets tests in other packages create the analytics tables with the job's real definitions. */
public final class TestTables {
    private TestTables() {
    }

    public static void create(String dbPath) throws java.sql.SQLException {
        Sqlite.prepare(dbPath, WordStats.TABLE, AnalyticsJob.GUESSING_STATS_TABLE, AnalyticsJob.DRAWING_STATS_TABLE,
                AnalyticsJob.ACTIVE_ROOMS_TABLE, AnalyticsJob.AI_GUESS_QUALITY_TABLE, AnalyticsJob.AI_STATS_TABLE);
    }
}
