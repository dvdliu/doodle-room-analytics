package com.ministream.jobs;

import com.ministream.stream.connectors.JdbcUpsertSink;

import java.util.function.Function;

/** Upsert sinks for the analytics tables, all in one SQLite file. */
final class Sqlite {

    private Sqlite() {
    }

    /**
     * Creates the database in WAL mode with every table, from one connection, before any sink
     * opens it. Switching to WAL needs the file to itself, which it no longer has once several
     * sinks are connected, and the setting is stored in the file, so it only has to happen once.
     */
    static void prepare(String dbPath, String... createTables) throws java.sql.SQLException {
        try (java.sql.Connection c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + dbPath);
             java.sql.Statement st = c.createStatement()) {
            st.execute("PRAGMA busy_timeout=10000");
            st.execute("PRAGMA journal_mode=WAL");
            for (String sql : createTables) {
                st.execute(sql);
            }
        }
    }

    /**
     * A sink that upserts rows into a table, creating it if needed. WAL mode lets the dashboard
     * read while jobs write, and the busy timeout lets several sinks share the file, since SQLite
     * takes one writer at a time and makes the others wait.
     */
    static <T> JdbcUpsertSink<T> table(String dbPath, String createSql, String table, String[] columns, String[] keys,
                                       Function<T, Object[]> values) {
        return JdbcUpsertSink.<T>builder()
                .url("jdbc:sqlite:" + dbPath)
                .setupSql("PRAGMA busy_timeout=10000") // first, so the statements after it wait instead of failing
                .setupSql("PRAGMA journal_mode=WAL")
                .createTable(createSql)
                .table(table)
                .columns(columns)
                .keyColumns(keys)
                .values(values)
                .build();
    }
}
