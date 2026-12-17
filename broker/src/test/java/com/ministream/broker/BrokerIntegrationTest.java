package com.ministream.broker;

import com.ministream.client.AdminClient;
import com.ministream.client.Consumer;
import com.ministream.client.ConsumerRecord;
import com.ministream.client.Producer;
import com.ministream.client.TopicPartition;
import com.ministream.protocol.ErrorCode;
import com.ministream.protocol.MiniStreamException;
import com.ministream.storage.LogConfig;
import com.ministream.storage.PartitionLog;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs a real broker on a free port and talks to it with the real client over TCP. */
class BrokerIntegrationTest {

    @TempDir
    Path dataDir;

    private Broker broker;
    private BrokerServer server;
    private String bootstrap;

    @BeforeEach
    void start() throws IOException {
        startBroker();
    }

    @AfterEach
    void stop() throws IOException {
        stopBroker();
    }

    private void startBroker() throws IOException {
        BrokerConfig config = BrokerConfig.defaults(dataDir)
                .withPort(0)
                .withLog(new LogConfig(16 * 1024, 512, -1, 3_600_000, 0));
        broker = Broker.open(config);
        server = BrokerServer.start(broker, 0);
        bootstrap = "localhost:" + server.port();
    }

    private void stopBroker() throws IOException {
        if (server != null) {
            server.close();
            broker.close();
            server = null;
        }
    }

    /** Polls until count records arrive or the time runs out. */
    private static List<ConsumerRecord> pollUntil(Consumer consumer, int count, Duration limit) throws IOException {
        List<ConsumerRecord> out = new ArrayList<>();
        long deadline = System.nanoTime() + limit.toNanos();
        while (out.size() < count && System.nanoTime() < deadline) {
            out.addAll(consumer.poll(Duration.ofMillis(200)));
        }
        return out;
    }

    @Test
    void keyedRecordsStayInOrderWithinTheirPartition() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("game-events", 4);
            assertEquals(4, admin.listTopics().get("game-events"));
        }

        int rooms = 12;
        int perRoom = 200;
        try (Producer producer = new Producer(bootstrap)) {
            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < perRoom; i++) {
                for (int room = 0; room < rooms; room++) {
                    futures.add(producer.send("game-events", "room-" + room, "room-" + room + ":" + i));
                }
            }
            producer.flush();
            for (CompletableFuture<Long> f : futures) {
                assertTrue(f.isDone() && !f.isCompletedExceptionally());
            }
        }

        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe("game-events");
            List<ConsumerRecord> got = pollUntil(consumer, rooms * perRoom, Duration.ofSeconds(10));
            assertEquals(rooms * perRoom, got.size());

            Map<String, Integer> nextSeq = new HashMap<>();
            Map<String, Integer> partitionOfKey = new HashMap<>();
            for (ConsumerRecord r : got) {
                String key = r.keyString();
                int seq = Integer.parseInt(r.valueString().split(":")[1]);
                assertEquals(nextSeq.getOrDefault(key, 0), seq, "records for " + key + " arrived out of order");
                nextSeq.put(key, seq + 1);
                Integer previous = partitionOfKey.putIfAbsent(key, r.partition());
                assertTrue(previous == null || previous == r.partition(), key + " showed up in two partitions");
            }
        }
    }

    @Test
    void groupResumesFromItsCommittedOffset() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("events", 2);
        }
        try (Producer producer = new Producer(bootstrap)) {
            for (int i = 0; i < 100; i++) {
                producer.send("events", null, "e" + i);
            }
            producer.flush();
        }

        try (Consumer first = new Consumer(bootstrap, Consumer.Config.of("dashboard"))) {
            first.subscribe("events");
            assertEquals(0, first.beginningOffset(new TopicPartition("events", 0)));
            assertEquals(50, first.endOffset(new TopicPartition("events", 0)));
            assertEquals(100, pollUntil(first, 100, Duration.ofSeconds(5)).size());
            first.commitSync();
            assertEquals(50, first.committed(new TopicPartition("events", 0)));
        }

        try (Producer producer = new Producer(bootstrap)) {
            for (int i = 100; i < 110; i++) {
                producer.send("events", null, "e" + i);
            }
            producer.flush();
        }

        try (Consumer second = new Consumer(bootstrap, Consumer.Config.of("dashboard"))) {
            second.subscribe("events");
            List<ConsumerRecord> got = pollUntil(second, 10, Duration.ofSeconds(5));
            assertEquals(10, got.size(), "only records after the commit should be read again");
        }
    }

    @Test
    void committedOffsetsAndDataSurviveARestart() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("events", 1);
        }
        try (Producer producer = new Producer(bootstrap)) {
            for (int i = 0; i < 30; i++) {
                producer.send("events", "k", "e" + i);
            }
            producer.flush();
        }
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of("g"))) {
            consumer.subscribe("events");
            assertEquals(30, pollUntil(consumer, 30, Duration.ofSeconds(5)).size());
            consumer.seek(new TopicPartition("events", 0), 20);
            consumer.commitSync();
        }

        stopBroker();
        startBroker();

        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of("g"))) {
            consumer.subscribe("events");
            List<ConsumerRecord> got = pollUntil(consumer, 10, Duration.ofSeconds(5));
            assertEquals(10, got.size());
            assertEquals("e20", got.get(0).valueString());
        }
    }

    @Test
    void clientReconnectsAfterTheServerRestarts() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("events", 1);
        }
        try (Producer producer = new Producer(bootstrap)) {
            assertEquals(0L, producer.send("events", "k", "before").get(5, TimeUnit.SECONDS));

            int port = server.port();
            server.close();
            CompletableFuture<Long> lost = producer.send("events", "k", "lost");
            assertThrows(ExecutionException.class, () -> lost.get(5, TimeUnit.SECONDS));

            server = BrokerServer.start(broker, port);
            assertEquals(1L, producer.send("events", "k", "after").get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void aConsumerRidesOutABriefConnectionLoss() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("events", 1);
        }
        try (Producer producer = new Producer(bootstrap)) {
            for (int i = 0; i < 10; i++) producer.send("events", "k", "e" + i);
            producer.flush();
        }
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe("events");
            assertEquals(10, pollUntil(consumer, 10, Duration.ofSeconds(5)).size());

            // Drop every connection and bring the server back shortly after. A fetch is safe to
            // repeat, so the next poll retries on a new connection instead of failing.
            int port = server.port();
            server.close();
            ExecutorService restarter = Executors.newSingleThreadExecutor();
            restarter.submit(() -> {
                Thread.sleep(60);
                server = BrokerServer.start(broker, port);
                return null;
            });
            Thread.sleep(150); // the server is back by now
            try (Producer late = new Producer(bootstrap)) {
                late.send("events", "k", "after").get(5, TimeUnit.SECONDS);
            }
            List<ConsumerRecord> got = pollUntil(consumer, 1, Duration.ofSeconds(5));
            assertEquals("after", got.get(0).valueString());
            restarter.shutdown();
        }
    }

    @Test
    void longPollReturnsAsSoonAsDataArrives() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("quiet", 1);
        }
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null));
             Producer producer = new Producer(bootstrap)) {
            consumer.subscribe("quiet");
            consumer.position(new TopicPartition("quiet", 0));

            long started = System.nanoTime();
            Future<List<ConsumerRecord>> polled = pool.submit(() -> consumer.poll(Duration.ofSeconds(10)));
            Thread.sleep(300);
            producer.send("quiet", null, "wake up");
            producer.flush();

            List<ConsumerRecord> got = polled.get(5, TimeUnit.SECONDS);
            long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertEquals(1, got.size());
            assertTrue(tookMs >= 250 && tookMs < 5000, "poll should wait for data, then return early, took " + tookMs + "ms");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void emptyPollWaitsForItsTimeout() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("quiet", 1);
        }
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe("quiet");
            long started = System.nanoTime();
            assertEquals(List.of(), consumer.poll(Duration.ofMillis(400)));
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) >= 350);
        }
    }

    @Test
    void errorsComeBackAsCodes() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("dupe", 1);
            MiniStreamException dupe = assertThrows(MiniStreamException.class, () -> admin.createTopic("dupe", 1));
            assertEquals(ErrorCode.TOPIC_ALREADY_EXISTS, dupe.code());
            assertEquals(false, admin.createTopicIfMissing("dupe", 1));

            MiniStreamException reserved = assertThrows(MiniStreamException.class, () -> admin.createTopic("__secret", 1));
            assertEquals(ErrorCode.INVALID_TOPIC, reserved.code());
            MiniStreamException badName = assertThrows(MiniStreamException.class, () -> admin.createTopic("no spaces", 1));
            assertEquals(ErrorCode.INVALID_TOPIC, badName.code());
        }
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.assign(List.of(new TopicPartition("missing", 0)));
            consumer.seek(new TopicPartition("missing", 0), 0);
            MiniStreamException missing = assertThrows(MiniStreamException.class, () -> consumer.poll(Duration.ZERO));
            assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, missing.code());
        }
    }

    @Test
    void consumerJumpsForwardWhenRetentionDeletedItsPosition() throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopic("short", 1);
        }
        try (Producer producer = new Producer(bootstrap)) {
            for (int i = 0; i < 2000; i++) {
                producer.send("short", null, "event-number-" + i);
            }
            producer.flush();
        }
        // Run age retention as if two hours passed, so only the active segment is left.
        PartitionLog log = broker.topics().partition("short", 0);
        assertTrue(log.enforceRetention(System.currentTimeMillis() + 7_200_000) > 0);
        assertTrue(log.logStartOffset() > 0);

        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe("short");
            TopicPartition tp = new TopicPartition("short", 0);
            consumer.seek(tp, 0);
            assertEquals(List.of(), consumer.poll(Duration.ofSeconds(1)), "first poll only learns its position is gone");
            assertEquals(log.logStartOffset(), consumer.position(tp));
            List<ConsumerRecord> got = consumer.poll(Duration.ofSeconds(1));
            assertEquals(log.logStartOffset(), got.get(0).offset());
        }
    }
}
