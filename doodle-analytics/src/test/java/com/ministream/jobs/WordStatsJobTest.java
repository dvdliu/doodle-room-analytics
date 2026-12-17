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
import com.ministream.stream.WindowResult;
import com.ministream.stream.connectors.CollectSink;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The whole path. Load generator, gateway, broker, then the word stats job reading raw-events. */
class WordStatsJobTest {

    @TempDir
    Path dataDir;

    private Broker broker;
    private BrokerServer brokerServer;
    private IngestGateway gateway;
    private String bootstrap;

    @BeforeEach
    void start() throws IOException {
        broker = Broker.open(BrokerConfig.defaults(dataDir).withPort(0));
        brokerServer = BrokerServer.start(broker, 0);
        bootstrap = "localhost:" + brokerServer.port();
        gateway = IngestGateway.start(IngestGateway.Config.defaults(bootstrap, EventSchema.doodle()).withPort(0), Clock.systemUTC());
    }

    @AfterEach
    void stop() throws IOException {
        gateway.close();
        brokerServer.close();
        broker.close();
    }

    @Test
    void wordStatsAddUpToTheTurnsThatWereSent() throws Exception {
        // No duplicates or bad events, so every TURN_ENDED in the topic is a real, distinct turn.
        LoadGenerator.Report report = new LoadGenerator(new LoadGenerator.Config(
                "http://localhost:" + gateway.port() + "/v1/events", 1500, Duration.ofSeconds(2), 30, 0.3,
                0, 0, 0, Duration.ZERO, 100, 3, 11L)).run(null);
        assertEquals(0, report.lostEvents());

        // Count TURN_ENDED events per word straight from the topic, as the expected answer.
        Map<String, Long> expectedTurns = new HashMap<>();
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe("raw-events");
            long seen = 0;
            long deadline = System.currentTimeMillis() + 10_000;
            while (seen < report.accepted() && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord r : consumer.poll(Duration.ofMillis(200))) {
                    seen++;
                    GameEvent e = GameEvent.parse(r);
                    if (e.is("doodle-room", "TURN_ENDED")) {
                        expectedTurns.merge(e.string("word"), 1L, Long::sum);
                    }
                }
            }
        }
        assertTrue(expectedTurns.size() > 5, "the load run should have played some turns");

        StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
        CollectSink<WindowResult<String, WordStats>> sink = new CollectSink<>();
        String db = dataDir.resolve("analytics.db").toString();
        var results = WordStatsJob.build(env, bootstrap, true, Duration.ofSeconds(1));
        results.sinkTo(sink).setParallelism(1);
        results.sinkTo(WordStats.sqliteSink(db)).setParallelism(1);
        env.executeAndWait("word stats", Duration.ofSeconds(30));

        Map<String, Long> actualTurns = new HashMap<>();
        for (WindowResult<String, WordStats> r : sink.values()) {
            assertEquals(r.key(), r.value().word());
            assertTrue(r.value().correctRate() >= 0 && r.value().correctRate() <= 1);
            assertTrue(r.windowEnd() - r.windowStart() == 1000);
            actualTurns.merge(r.key(), r.value().turns(), Long::sum);
        }
        assertEquals(expectedTurns, actualTurns);

        // The same totals landed in SQLite, one row per word and window.
        Map<String, Long> tableTurns = new HashMap<>();
        long rows = 0;
        try (java.sql.Connection c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + db);
             java.sql.ResultSet rs = c.createStatement().executeQuery("SELECT word, turns FROM word_stats")) {
            while (rs.next()) {
                rows++;
                tableTurns.merge(rs.getString(1), rs.getLong(2), Long::sum);
            }
        }
        assertEquals(expectedTurns, tableTurns);
        assertEquals(sink.values().stream().map(r -> r.key() + "@" + r.windowStart()).distinct().count(), rows);
    }
}
