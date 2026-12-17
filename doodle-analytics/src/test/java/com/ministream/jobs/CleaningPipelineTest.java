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
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Load generator with duplicates, through the gateway and broker, then the cleaning job into its topics. */
class CleaningPipelineTest {

    @TempDir
    Path dataDir;

    private Broker broker;
    private BrokerServer server;
    private IngestGateway gateway;
    private String bootstrap;

    @BeforeEach
    void start() throws IOException {
        broker = Broker.open(BrokerConfig.defaults(dataDir).withPort(0));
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

    private List<GameEvent> read(String topic, long atLeast) throws IOException {
        List<GameEvent> out = new ArrayList<>();
        try (Consumer c = new Consumer(bootstrap, Consumer.Config.of(null))) {
            c.subscribe(topic);
            long deadline = System.currentTimeMillis() + 10_000;
            while (out.size() < atLeast && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord r : c.poll(Duration.ofMillis(200))) out.add(GameEvent.parse(r));
            }
            for (ConsumerRecord r : c.poll(Duration.ofMillis(300))) out.add(GameEvent.parse(r));
        }
        return out;
    }

    @Test
    void everyDistinctEventLandsOnceInTheRightTopic() throws Exception {
        LoadGenerator.Report report = new LoadGenerator(new LoadGenerator.Config(
                "http://localhost:" + gateway.port() + "/v1/events", 1500, Duration.ofSeconds(2), 30, 0.4,
                0, 0.08, 0.03, Duration.ofMillis(500), 100, 3, 17L)).run(null);
        assertEquals(0, report.lostEvents());
        assertTrue(report.duplicates() > 50, "the run should include repeats to drop");

        // The expected answer, straight from raw-events: distinct event ids by the topic they belong in.
        Map<String, Set<String>> expected = new HashMap<>(Map.of("game-events", new HashSet<>(), "strokes", new HashSet<>(), "ai-events", new HashSet<>()));
        for (GameEvent e : read("raw-events", report.accepted())) {
            String topic = e.type().equals("STROKE") ? "strokes" : e.source().equals("ai-player") ? "ai-events" : "game-events";
            expected.get(topic).add(e.eventId());
        }

        StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
        CleaningJob.writeToTopics(CleaningJob.clean(CleaningJob.rawEvents(env, bootstrap, true)), bootstrap);
        env.executeAndWait("cleaning", Duration.ofSeconds(30));

        long total = 0;
        for (String topic : List.of("game-events", "strokes", "ai-events")) {
            List<GameEvent> got = read(topic, expected.get(topic).size());
            Set<String> ids = new HashSet<>();
            for (GameEvent e : got) {
                assertTrue(ids.add(e.eventId()), "event " + e.eventId() + " appears twice in " + topic);
                assertTrue(e.has("ingestLagMs"));
            }
            assertEquals(expected.get(topic), ids, topic);
            total += ids.size();
        }
        assertEquals(report.accepted() - report.duplicates(), total, "every repeat was dropped and nothing else");
    }
}
