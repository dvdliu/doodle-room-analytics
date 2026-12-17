package com.ministream.ingest;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.ministream.broker.Broker;
import com.ministream.broker.BrokerConfig;
import com.ministream.broker.BrokerServer;
import com.ministream.client.Consumer;
import com.ministream.client.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs a real broker and a real gateway, sends HTTP requests, and reads back what landed in the topics. */
class IngestGatewayTest {

    @TempDir
    Path dataDir;

    private Broker broker;
    private BrokerServer brokerServer;
    private IngestGateway gateway;
    private String bootstrap;
    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void start() throws IOException {
        broker = Broker.open(BrokerConfig.defaults(dataDir).withPort(0));
        brokerServer = BrokerServer.start(broker, 0);
        bootstrap = "localhost:" + brokerServer.port();
        gateway = IngestGateway.start(
                IngestGateway.Config.defaults(bootstrap, EventSchema.doodle()).withPort(0).withProduceTimeout(Duration.ofSeconds(2)),
                Clock.systemUTC());
    }

    @AfterEach
    void stop() throws IOException {
        gateway.close();
        brokerServer.close();
        broker.close();
    }

    private static JsonObject event(String id, String room, String type) {
        JsonObject e = new JsonObject();
        e.addProperty("eventId", id);
        e.addProperty("source", "doodle-room");
        e.addProperty("type", type);
        e.addProperty("roomCode", room);
        e.addProperty("eventTime", System.currentTimeMillis() - 500);
        e.add("payload", new JsonObject());
        return e;
    }

    private HttpResponse<String> post(String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + gateway.port() + "/v1/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + gateway.port() + path)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private List<ConsumerRecord> readTopic(String topic, int expected) throws IOException {
        try (Consumer consumer = new Consumer(bootstrap, Consumer.Config.of(null))) {
            consumer.subscribe(topic);
            List<ConsumerRecord> out = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (out.size() < expected && System.nanoTime() < deadline) {
                out.addAll(consumer.poll(Duration.ofMillis(200)));
            }
            // One more short poll to catch anything extra that should not be there.
            out.addAll(consumer.poll(Duration.ofMillis(100)));
            return out;
        }
    }

    @Test
    void goodEventsGoToRawAndBadOnesToDeadLetters() throws Exception {
        JsonArray batch = new JsonArray();
        batch.add(event("e1", "ROOMA", "TURN_STARTED"));
        JsonObject badType = event("e2", "ROOMA", "DANCE");
        batch.add(badType);
        batch.add(event("e3", "ROOMB", "GUESS"));
        batch.add(JsonParser.parseString("\"not an event\""));
        batch.add(event("e4", "ROOMA", "TURN_ENDED"));

        HttpResponse<String> response = post(batch.toString());
        assertEquals(200, response.statusCode(), response.body());
        JsonObject body = JsonParser.parseString(response.body()).getAsJsonObject();
        assertEquals(3, body.get("accepted").getAsInt());
        assertEquals(2, body.get("rejected").getAsInt());
        JsonArray errors = body.getAsJsonArray("errors");
        assertEquals(1, errors.get(0).getAsJsonObject().get("index").getAsInt());
        assertEquals(3, errors.get(1).getAsJsonObject().get("index").getAsInt());

        List<ConsumerRecord> raw = readTopic("raw-events", 3);
        assertEquals(3, raw.size());
        int roomAPartition = -1;
        for (ConsumerRecord r : raw) {
            JsonObject stored = JsonParser.parseString(r.valueString()).getAsJsonObject();
            assertEquals(stored.get("roomCode").getAsString(), r.keyString(), "records are keyed by room code");
            assertEquals(stored.get("eventTime").getAsLong(), r.timestamp(), "record timestamp is the event time");
            assertTrue(stored.has("ingestTime"));
            if (r.keyString().equals("ROOMA")) {
                assertTrue(roomAPartition < 0 || roomAPartition == r.partition(), "one room stays on one partition");
                roomAPartition = r.partition();
            }
        }

        List<ConsumerRecord> dead = readTopic("dead-letters", 2);
        assertEquals(2, dead.size());
        JsonObject first = JsonParser.parseString(dead.get(0).valueString()).getAsJsonObject();
        assertEquals("unknown type \"DANCE\" for source doodle-room", first.get("reason").getAsString());
        assertEquals(badType, first.getAsJsonObject("event"));
        assertEquals("ROOMA", dead.get(0).keyString());
        JsonObject second = JsonParser.parseString(dead.get(1).valueString()).getAsJsonObject();
        assertEquals("event is not a JSON object", second.get("reason").getAsString());
    }

    @Test
    void unreadableBodyIsDeadLetteredAndRejected() throws Exception {
        HttpResponse<String> notJson = post("{this is not json");
        assertEquals(400, notJson.statusCode());
        HttpResponse<String> notArray = post("{\"eventId\": \"e1\"}");
        assertEquals(400, notArray.statusCode());

        List<ConsumerRecord> dead = readTopic("dead-letters", 2);
        assertEquals(2, dead.size());
        JsonObject first = JsonParser.parseString(dead.get(0).valueString()).getAsJsonObject();
        assertEquals("body is not valid JSON", first.get("reason").getAsString());
        assertEquals("{this is not json", first.get("rawBody").getAsString());
        assertEquals(0, readTopic("raw-events", 0).size());
    }

    @Test
    void oversizedRequestsAreRefused() throws Exception {
        JsonArray big = new JsonArray();
        for (int i = 0; i < 1001; i++) {
            big.add(event("e" + i, "ROOMA", "STROKE"));
        }
        assertEquals(413, post(big.toString()).statusCode());

        String hugeBody = "[\"" + "x".repeat(1024 * 1024) + "\"]";
        assertEquals(413, post(hugeBody).statusCode());
        assertEquals(0, readTopic("raw-events", 0).size(), "nothing from a refused batch is stored");
    }

    @Test
    void wrongMethodHealthAndStats() throws Exception {
        assertEquals(405, get("/v1/events").statusCode());
        assertEquals(200, get("/health").statusCode());

        JsonArray batch = new JsonArray();
        batch.add(event("e1", "ROOMA", "GUESS"));
        batch.add(event("e2", "ROOMA", "NOPE"));
        post(batch.toString());

        JsonObject stats = JsonParser.parseString(get("/v1/stats").body()).getAsJsonObject();
        assertEquals(2, stats.get("received").getAsLong());
        assertEquals(1, stats.get("accepted").getAsLong());
        assertEquals(1, stats.get("rejected").getAsLong());
    }

    @Test
    void brokerOutageReturns503AndRecoversAfterRestart() throws Exception {
        JsonArray batch = new JsonArray();
        batch.add(event("e1", "ROOMA", "GUESS"));
        assertEquals(200, post(batch.toString()).statusCode());

        int port = brokerServer.port();
        brokerServer.close();
        HttpResponse<String> down = post(batch.toString());
        assertEquals(503, down.statusCode(), down.body());

        brokerServer = BrokerServer.start(broker, port);
        JsonArray retry = new JsonArray();
        retry.add(event("e2", "ROOMA", "GUESS"));
        assertEquals(200, post(retry.toString()).statusCode());

        assertEquals(2, readTopic("raw-events", 2).size());
        JsonObject stats = JsonParser.parseString(get("/v1/stats").body()).getAsJsonObject();
        assertEquals(1, stats.get("failedBatches").getAsLong());
    }
}
