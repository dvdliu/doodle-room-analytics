package com.ministream.stream;

import com.ministream.broker.Broker;
import com.ministream.broker.BrokerConfig;
import com.ministream.broker.BrokerServer;
import com.ministream.client.AdminClient;
import com.ministream.client.Consumer;
import com.ministream.client.ConsumerRecord;
import com.ministream.client.Producer;
import com.ministream.stream.connectors.BrokerSink;
import com.ministream.stream.connectors.BrokerSource;
import com.ministream.stream.connectors.CollectSink;
import com.ministream.stream.functions.AggregateFunction;
import com.ministream.stream.runtime.JobHandle;
import com.ministream.stream.windows.TumblingEventTimeWindows;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Jobs that read from and write to a real broker. */
class BrokerConnectorTest {

    @TempDir
    Path dataDir;

    private Broker broker;
    private BrokerServer server;
    private String bootstrap;

    @BeforeEach
    void start() throws IOException {
        broker = Broker.open(BrokerConfig.defaults(dataDir).withPort(0));
        server = BrokerServer.start(broker, 0);
        bootstrap = "localhost:" + server.port();
    }

    @AfterEach
    void stop() throws IOException {
        server.close();
        broker.close();
    }

    /** "key,timeMillis" */
    record Click(String key, long time) {
        static Click parse(ConsumerRecord r) {
            String[] parts = r.valueString().split(",");
            return new Click(parts[0], Long.parseLong(parts[1]));
        }
    }

    static final class Count implements AggregateFunction<Click, Long, Long> {
        public Long createAccumulator() {
            return 0L;
        }

        public Long add(Click value, Long acc) {
            return acc + 1;
        }

        public Long getResult(Long acc) {
            return acc;
        }

        public Long merge(Long a, Long b) {
            return a + b;
        }
    }

    private Map<String, Long> produceClicks(String topic, int count) throws Exception {
        Map<String, Long> expected = new HashMap<>();
        try (Producer producer = new Producer(bootstrap)) {
            for (int i = 0; i < count; i++) {
                String key = "user" + (i % 13);
                long time = i * 10L;
                producer.send(topic, key, key + "," + time);
                expected.merge(key + "@" + (time / 1000) * 1000, 1L, Long::sum);
            }
            producer.flush();
        }
        return expected;
    }

    @Test
    void aBoundedJobReadsATopicWindowsItAndWritesTheResultsBack() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("clicks", 4);
        }
        Map<String, Long> expected = produceClicks("clicks", 3000);

        StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
        env.fromSource(BrokerSource.<Click>builder().bootstrap(bootstrap).topic("clicks").deserializer(Click::parse).bounded().build(),
                        WatermarkStrategy.<Click>forBoundedOutOfOrderness(Duration.ofSeconds(1)).withTimestampAssigner(Click::time),
                        "clicks")
                .keyBy(Click::key)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(1)))
                .aggregate(new Count())
                .sinkTo(BrokerSink.<WindowResult<String, Long>>builder()
                        .bootstrap(bootstrap).topic("click-counts").partitions(2)
                        .key(WindowResult::key)
                        .value(r -> r.key() + "@" + r.windowStart() + "=" + r.value())
                        .build());
        env.executeAndWait("click counts", Duration.ofSeconds(30));

        Map<String, Long> actual = new HashMap<>();
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe("click-counts");
            long deadline = System.currentTimeMillis() + 5000;
            while (actual.size() < expected.size() && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord r : consumer.poll(Duration.ofMillis(200))) {
                    String[] parts = r.valueString().split("=");
                    actual.merge(parts[0], Long.parseLong(parts[1]), Long::sum);
                }
            }
        }
        assertEquals(expected, actual);
    }

    @Test
    void anEndlessJobPicksUpRecordsAsTheyArrive() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("live", 2);
        }
        produceClicks("live", 5); // already there before the job starts, skipped with LATEST

        StreamEnvironment env = StreamEnvironment.create().setParallelism(2);
        CollectSink<String> sink = new CollectSink<>();
        env.fromSource(BrokerSource.<Click>builder().bootstrap(bootstrap).topic("live").deserializer(Click::parse)
                                .startingFrom(BrokerSource.StartingOffsets.LATEST).build(),
                        WatermarkStrategy.noWatermarks(), "live")
                .map(Click::key)
                .sinkTo(sink);
        JobHandle job = env.execute("live");
        Thread.sleep(500); // let the readers find their starting offsets
        produceClicks("live", 40);

        long deadline = System.currentTimeMillis() + 5000;
        while (sink.values().size() < 40 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        job.cancel();
        assertTrue(job.await(Duration.ofSeconds(3)));
        assertEquals(40, sink.values().size());
    }

    @Test
    void readingAMissingTopicFailsAtStartup() {
        StreamEnvironment env = StreamEnvironment.create();
        env.fromSource(BrokerSource.<Click>builder().bootstrap(bootstrap).topic("nope").deserializer(Click::parse).build(),
                WatermarkStrategy.noWatermarks(), "missing").sinkTo(new CollectSink<>());
        IllegalStateException e = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () -> env.execute("missing"));
        assertTrue(e.getMessage().contains("nope"));
    }
}
