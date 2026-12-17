package com.ministream.stream.connectors;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * Writes results to a database table as upserts. Each record becomes
 * {@code INSERT ... ON CONFLICT (key columns) DO UPDATE}, so writing the same result twice leaves
 * the same row. That is what makes a job's output exactly once. After a restore from a checkpoint,
 * results that are replayed just overwrite their rows with the same values.
 *
 * Writes go into one transaction that is committed when the checkpoint barrier reaches the sink,
 * when the input ends, and at least every commit interval so a live job's results show up
 * without waiting for a checkpoint. The interval is checked on a timer, not only when a record
 * arrives, so the last results before the input goes quiet are committed too. If the job fails,
 * the open transaction is rolled back with the failed attempt.
 *
 * Only java.sql is used here, so the engine has no database dependency. The application adds the
 * JDBC driver it needs. The upsert syntax works on SQLite and PostgreSQL.
 *
 * <pre>
 * JdbcUpsertSink.&lt;WindowResult&lt;String, WordStats&gt;&gt;builder()
 *     .url("jdbc:sqlite:analytics.db")
 *     .table("word_stats")
 *     .columns("word", "window_start", "turns")
 *     .keyColumns("word", "window_start")
 *     .values(r -&gt; new Object[]{r.key(), r.windowStart(), r.value().turns()})
 *     .createTable("CREATE TABLE IF NOT EXISTS word_stats (...)")
 *     .build();
 * </pre>
 */
public final class JdbcUpsertSink<T> implements Sink<T> {

    private final String url;
    private final String table;
    private final List<String> columns;
    private final List<String> keyColumns;
    private final Function<T, Object[]> values;
    private final List<String> setupSql;
    private final long commitIntervalMs;

    private JdbcUpsertSink(Builder<T> b) {
        this.url = b.url;
        this.table = b.table;
        this.columns = b.columns;
        this.keyColumns = b.keyColumns;
        this.values = b.values;
        this.setupSql = b.setupSql;
        this.commitIntervalMs = b.commitIntervalMs;
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /** The upsert statement, with one placeholder per column. */
    String upsertSql() {
        StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" (")
                .append(String.join(", ", columns)).append(") VALUES (")
                .append(String.join(", ", java.util.Collections.nCopies(columns.size(), "?")))
                .append(") ON CONFLICT (").append(String.join(", ", keyColumns)).append(")");
        List<String> updates = new ArrayList<>();
        for (String c : columns) {
            if (!keyColumns.contains(c)) {
                updates.add(c + " = excluded." + c);
            }
        }
        // With only key columns there is nothing to update, and the row already being there is enough.
        return updates.isEmpty() ? sql.append(" DO NOTHING").toString()
                : sql.append(" DO UPDATE SET ").append(String.join(", ", updates)).toString();
    }

    @Override
    public SinkWriter<T> createWriter(int subtask, int parallelism) throws Exception {
        Connection conn = DriverManager.getConnection(url);
        try (Statement st = conn.createStatement()) {
            for (String sql : setupSql) {
                st.execute(sql);
            }
        }
        conn.setAutoCommit(false);
        PreparedStatement upsert = conn.prepareStatement(upsertSql());

        return new SinkWriter<>() {
            private int pending;
            private long lastCommit = System.currentTimeMillis();

            @Override
            public void write(T record, long timestamp) throws SQLException {
                Object[] row = values.apply(record);
                if (row.length != columns.size()) {
                    throw new IllegalArgumentException("expected " + columns.size() + " values but got " + row.length);
                }
                for (int i = 0; i < row.length; i++) {
                    upsert.setObject(i + 1, row[i]);
                }
                upsert.addBatch();
                pending++;
                if (System.currentTimeMillis() - lastCommit >= commitIntervalMs) {
                    flush();
                }
            }

            /** Commits what is pending once the interval has passed, even if no more records come. */
            @Override
            public void onProcessingTime(long nowMillis) throws SQLException {
                if (pending > 0 && nowMillis - lastCommit >= commitIntervalMs) {
                    flush();
                }
            }

            /** Called at every checkpoint barrier and at the end of input. */
            @Override
            public void flush() throws SQLException {
                if (pending > 0) {
                    upsert.executeBatch();
                    pending = 0;
                }
                conn.commit();
                lastCommit = System.currentTimeMillis();
            }

            /** Anything not flushed belongs to a failed or cancelled attempt, so it is rolled back. */
            @Override
            public void close() throws SQLException {
                try {
                    conn.rollback();
                } finally {
                    conn.close();
                }
            }
        };
    }

    public static final class Builder<T> {
        private String url;
        private String table;
        private List<String> columns;
        private List<String> keyColumns;
        private Function<T, Object[]> values;
        private final List<String> setupSql = new ArrayList<>();
        private long commitIntervalMs = 1000;

        public Builder<T> url(String jdbcUrl) {
            this.url = jdbcUrl;
            return this;
        }

        public Builder<T> table(String name) {
            this.table = name;
            return this;
        }

        public Builder<T> columns(String... names) {
            this.columns = List.of(names);
            return this;
        }

        /** The columns that identify a row, which must have a unique index such as a primary key. */
        public Builder<T> keyColumns(String... names) {
            this.keyColumns = List.of(names);
            return this;
        }

        /** The column values for a record, in the same order as columns. */
        public Builder<T> values(Function<T, Object[]> fn) {
            this.values = fn;
            return this;
        }

        /** Runs once per sink subtask when it connects, like CREATE TABLE IF NOT EXISTS or a PRAGMA. */
        public Builder<T> createTable(String sql) {
            this.setupSql.add(sql);
            return this;
        }

        /** Same as createTable, for any other setup statement. */
        public Builder<T> setupSql(String sql) {
            this.setupSql.add(sql);
            return this;
        }

        /** Commits at least this often while records arrive. One second by default. */
        public Builder<T> commitInterval(java.time.Duration interval) {
            this.commitIntervalMs = interval.toMillis();
            return this;
        }

        public JdbcUpsertSink<T> build() {
            if (url == null || table == null || columns == null || keyColumns == null || values == null) {
                throw new IllegalStateException("url, table, columns, keyColumns, and values are required");
            }
            if (!columns.containsAll(keyColumns)) {
                throw new IllegalStateException("every key column must also be listed in columns");
            }
            return new JdbcUpsertSink<>(this);
        }
    }
}
