package com.ministream.jobs;

import com.ministream.broker.Broker;
import com.ministream.broker.BrokerConfig;
import com.ministream.broker.BrokerServer;
import com.ministream.client.Consumer;
import com.ministream.client.ConsumerRecord;
import com.ministream.ingest.EventSchema;
import com.ministream.ingest.IngestGateway;
import com.ministream.loadgen.LoadGenerator;
import com.ministream.stream.StreamEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The whole pipeline. Load generator with repeats, gateway, broker, cleaning job, then the
 * analytics job into SQLite. Every table is checked against an answer worked out by brute force
 * from the clean topics.
 */
class AnalyticsJobTest {

    @TempDir
    Path dir;

    private Broker broker;
    private BrokerServer server;
    private IngestGateway gateway;
    private String bootstrap;

    @BeforeEach
    void start() throws IOException {
        broker = Broker.open(BrokerConfig.defaults(dir.resolve("broker")).withPort(0));
        server = BrokerServer.start(broker, 0);
        bootstrap = "localhost:" + server.port();
        gateway = IngestGateway.start(IngestGateway.Config.defaults(bootstrap, EventSchema.doodle()).withPort(0), Clock.systemUTC());
    }

    @AfterEach
    void stop() throws IOException {
        gateway.close();
        server.close();
        broker.close();
    }

    /** Every distinct event in a topic. The topics can hold repeats, so they are dropped by id here too. */
    private List<GameEvent> distinct(String topic) throws IOException {
        Map<String, GameEvent> byId = new HashMap<>();
        try (Consumer c = new Consumer(bootstrap, Consumer.Config.of(null))) {
            c.subscribe(topic);
            int quiet = 0;
            while (quiet < 3) {
                List<ConsumerRecord> got = c.poll(Duration.ofMillis(200));
                quiet = got.isEmpty() ? quiet + 1 : 0;
                for (ConsumerRecord r : got) {
                    GameEvent e = GameEvent.parse(r);
                    byId.putIfAbsent(e.eventId(), e);
                }
            }
        }
        return new ArrayList<>(byId.values());
    }

    /** Sums of each column per group, from one table. */
    private static Map<String, long[]> sums(String db, String sql) throws Exception {
        Map<String, long[]> out = new TreeMap<>();
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db); ResultSet rs = c.createStatement().executeQuery(sql)) {
            int cols = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                long[] v = new long[cols - 1];
                for (int i = 0; i < v.length; i++) v[i] = rs.getLong(i + 2);
                out.put(rs.getString(1), v);
            }
        }
        return out;
    }

    private static String fmt(Map<String, long[]> m) {
        StringBuilder sb = new StringBuilder();
        m.forEach((k, v) -> sb.append(k).append("=").append(java.util.Arrays.toString(v)).append(" "));
        return sb.toString().trim();
    }

    private static boolean bot(GameEvent e, String field) {
        return e.payload().get(field).getAsBoolean();
    }

    @Test
    void everyTableMatchesABruteForceAnswer() throws Exception {
        LoadGenerator.Report report = new LoadGenerator(new LoadGenerator.Config(
                "http://localhost:" + gateway.port() + "/v1/events", 1500, Duration.ofSeconds(3), 30, 0.4,
                0, 0.05, 0, Duration.ZERO, 100, 3, 23L)).run(null);
        assertEquals(0, report.lostEvents());

        StreamEnvironment cleaning = StreamEnvironment.create().setParallelism(4);
        CleaningJob.writeToTopics(CleaningJob.clean(CleaningJob.rawEvents(cleaning, bootstrap, true)), bootstrap);
        cleaning.executeAndWait("cleaning", Duration.ofSeconds(30));

        List<GameEvent> game = distinct("game-events");
        List<GameEvent> ai = distinct("ai-events");

        String db = dir.resolve("analytics.db").toString();
        AnalyticsJob.Windows windows = new AnalyticsJob.Windows(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(1));
        StreamEnvironment env = StreamEnvironment.create().setParallelism(2);
        AnalyticsJob.build(AnalyticsJob.cleanTopic(env, bootstrap, "game-events", true),
                AnalyticsJob.cleanTopic(env, bootstrap, "ai-events", true), windows, db);
        env.executeAndWait("analytics", Duration.ofSeconds(60));

        // word_stats and drawing_stats, from TURN_ENDED.
        Map<String, long[]> words = new TreeMap<>();
        Map<String, long[]> drawing = new TreeMap<>();
        Map<String, String> wordOfTurn = new HashMap<>();
        for (GameEvent e : game) {
            if (!e.type().equals("TURN_ENDED")) continue;
            String drawer = bot(e, "drawerIsBot") ? "ai" : "human";
            long[] d = drawing.computeIfAbsent(drawer, k -> new long[4]);
            d[0]++;
            d[1] += e.integer("guesserCount");
            d[2] += e.integer("correctCount");
            d[3] += e.integer("strokeCount");
            if (e.has("word")) {
                long[] w = words.computeIfAbsent(e.string("word"), k -> new long[2]);
                w[0]++;
                w[1] += e.integer("correctCount");
                wordOfTurn.put(e.string("turnId"), e.string("word"));
            }
        }
        assertEquals(fmt(words), fmt(sums(db, "SELECT word, SUM(turns), SUM(correct_guesses) FROM word_stats GROUP BY word")));
        assertEquals(fmt(drawing), fmt(sums(db,
                "SELECT drawer_type, SUM(turns), SUM(guessers), SUM(correct_guesses), CAST(ROUND(SUM(avg_strokes * turns)) AS INTEGER) "
                        + "FROM drawing_stats GROUP BY drawer_type")));

        // guessing_stats, from GUESS.
        Map<String, long[]> guessing = new TreeMap<>();
        for (GameEvent e : game) {
            if (!e.type().equals("GUESS")) continue;
            long[] g = guessing.computeIfAbsent(bot(e, "isBot") ? "ai" : "human", k -> new long[3]);
            g[0]++;
            if (e.string("kind").equals("correct")) g[1]++;
            if (e.string("kind").equals("close")) g[2]++;
        }
        assertEquals(fmt(guessing), fmt(sums(db,
                "SELECT player_type, SUM(guesses), SUM(correct), SUM(close) FROM guessing_stats GROUP BY player_type")));

        // active_rooms, 2 second windows every second: distinct rooms with any game event in the window.
        Map<String, long[]> active = new TreeMap<>();
        Map<Long, Set<String>> roomsByWindow = new HashMap<>();
        for (GameEvent e : game) {
            long last = e.eventTime() - Math.floorMod(e.eventTime(), 1000);
            for (long start = last; start > e.eventTime() - 2000; start -= 1000) {
                roomsByWindow.computeIfAbsent(start, k -> new HashSet<>()).add(e.roomCode());
            }
        }
        roomsByWindow.forEach((start, rooms) -> active.put(Long.toString(start), new long[]{rooms.size()}));
        assertEquals(fmt(active), fmt(sums(db, "SELECT CAST(window_start AS TEXT), rooms FROM active_rooms")));

        // ai_guess_quality and ai_stats, from each AI guess attempt matched to the word of its turn.
        Map<String, long[]> quality = new TreeMap<>();
        long attempts = 0;
        long correct = 0;
        long tokens = 0;
        for (GameEvent e : ai) {
            if (!e.type().equals("AI_GUESS_ATTEMPT") || !e.has("guess")) continue;
            String word = wordOfTurn.get(e.string("turnId"));
            if (word == null) continue; // its turn has not ended in this data
            boolean right = e.string("guess").equals(word);
            long[] q = quality.computeIfAbsent(word, k -> new long[2]);
            q[0]++;
            if (right) q[1]++;
            attempts++;
            if (right) correct++;
            tokens += e.integer("inputTokens") + e.integer("outputTokens");
        }
        assertTrue(attempts > 20 && correct > 0, "the run should include scored AI guesses");
        assertEquals(fmt(quality), fmt(sums(db, "SELECT word, SUM(attempts), SUM(correct) FROM ai_guess_quality GROUP BY word")));
        assertEquals("all=[" + attempts + ", " + correct + ", " + tokens + "]", fmt(sums(db,
                "SELECT 'all', SUM(attempts), SUM(correct), SUM(input_tokens + output_tokens) FROM ai_stats")));
    }
}
