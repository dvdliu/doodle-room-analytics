package com.ministream.loadgen;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.ministream.broker.Broker;
import com.ministream.broker.BrokerConfig;
import com.ministream.broker.BrokerServer;
import com.ministream.client.Consumer;
import com.ministream.client.ConsumerRecord;
import com.ministream.ingest.EventSchema;
import com.ministream.ingest.IngestGateway;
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
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs the generator against a real gateway and broker and checks the counts against the topics. */
class LoadGeneratorTest {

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
        gateway = IngestGateway.start(IngestGateway.Config.defaults(bootstrap, EventSchema.doodle()).withPort(0),
                Clock.systemUTC());
    }

    @AfterEach
    void stop() throws IOException {
        gateway.close();
        brokerServer.close();
        broker.close();
    }

    private List<ConsumerRecord> readAll(String topic, long expected) throws IOException {
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe(topic);
            List<ConsumerRecord> out = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (out.size() < expected && System.nanoTime() < deadline) {
                out.addAll(consumer.poll(Duration.ofMillis(200)));
            }
            out.addAll(consumer.poll(Duration.ofMillis(200)));
            return out;
        }
    }

    @Test
    void everyEventLandsWhereItShouldAndTheTroubleIsVisible() throws Exception {
        LoadGenerator.Config config = new LoadGenerator.Config(
                "http://localhost:" + gateway.port() + "/v1/events",
                500, Duration.ofSeconds(2), 10, 0.4,
                0.05, 0.05, 0.05, Duration.ofMillis(800),
                50, 3, 7L);
        LoadGenerator.Report report = new LoadGenerator(config).run(null);

        // Pacing is close to the target.
        assertTrue(report.gameEvents() > 800 && report.gameEvents() < 1200, report.toString());
        assertTrue(report.badEvents() > 0 && report.duplicates() > 0 && report.lateEvents() > 0, report.toString());

        // Nothing was lost, and the gateway rejected exactly the bad events.
        assertEquals(0, report.failedBatches(), report.toString());
        assertEquals(report.gameEvents() + report.duplicates() + report.badEvents(), report.sent());
        assertEquals(report.badEvents(), report.rejected());
        assertEquals(report.gameEvents() + report.duplicates(), report.accepted());

        List<ConsumerRecord> raw = readAll("raw-events", report.accepted());
        assertEquals(report.accepted(), raw.size());
        assertEquals(report.badEvents(), readAll("dead-letters", report.badEvents()).size());

        // Duplicates share an event id, and late events arrive after newer ones in their partition.
        Map<String, Integer> idCounts = new HashMap<>();
        Map<Integer, Long> newestPerPartition = new HashMap<>();
        int outOfOrder = 0;
        for (ConsumerRecord r : raw) {
            JsonObject e = JsonParser.parseString(r.valueString()).getAsJsonObject();
            idCounts.merge(e.get("eventId").getAsString(), 1, Integer::sum);
            long time = e.get("eventTime").getAsLong();
            long newest = newestPerPartition.getOrDefault(r.partition(), Long.MIN_VALUE);
            if (time < newest) outOfOrder++;
            newestPerPartition.put(r.partition(), Math.max(newest, time));
        }
        assertEquals(report.duplicates(), idCounts.values().stream().filter(c -> c == 2).count());
        assertTrue(outOfOrder > 0, "late events should show up out of event time order");
    }
}
