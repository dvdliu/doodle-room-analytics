package com.ministream.ingest;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.ministream.client.AdminClient;
import com.ministream.client.Producer;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The HTTP front door of the pipeline.
 *
 * Senders POST a JSON array of events to {@code /v1/events}. Each event's envelope is checked.
 * Good events go to the raw topic keyed by room code, and bad ones go to the dead letter topic
 * with the reason attached. The gateway answers only after the broker has stored every event in
 * the batch. If the broker cannot be reached it answers 503 and the sender should retry the
 * whole batch. A retry can repeat events that did get stored, and the cleaning job drops those
 * by event id.
 *
 * The gateway keeps no state between requests, so it does no deduplication, ordering, or
 * windowing. That is the stream engine's job.
 */
public final class IngestGateway implements Closeable {

    private static final System.Logger LOG = System.getLogger(IngestGateway.class.getName());

    /** Largest piece of an unparseable body kept in a dead letter. */
    private static final int MAX_DEAD_LETTER_BODY_CHARS = 16 * 1024;

    /**
     * @param port              HTTP port, or 0 to pick a free one
     * @param bootstrap         broker address as host:port
     * @param rawTopic          topic for events that pass the envelope check
     * @param rawPartitions     partitions to create the raw topic with if it does not exist
     * @param deadLetterTopic   topic for rejected events
     * @param maxBodyBytes      larger request bodies get a 413
     * @param maxEventsPerBatch larger batches get a 413
     * @param produceTimeout    how long to wait for the broker before answering 503
     * @param schema            the sources and event types to accept
     */
    public record Config(
            int port,
            String bootstrap,
            String rawTopic,
            int rawPartitions,
            String deadLetterTopic,
            int maxBodyBytes,
            int maxEventsPerBatch,
            Duration produceTimeout,
            EventSchema schema) {

        public static Config defaults(String bootstrap, EventSchema schema) {
            return new Config(8090, bootstrap, "raw-events", 4, "dead-letters", 1024 * 1024, 1000,
                    Duration.ofSeconds(10), schema);
        }

        public Config withPort(int newPort) {
            return new Config(newPort, bootstrap, rawTopic, rawPartitions, deadLetterTopic,
                    maxBodyBytes, maxEventsPerBatch, produceTimeout, schema);
        }

        public Config withRawPartitions(int partitions) {
            return new Config(port, bootstrap, rawTopic, partitions, deadLetterTopic,
                    maxBodyBytes, maxEventsPerBatch, produceTimeout, schema);
        }

        public Config withProduceTimeout(Duration timeout) {
            return new Config(port, bootstrap, rawTopic, rawPartitions, deadLetterTopic,
                    maxBodyBytes, maxEventsPerBatch, timeout, schema);
        }
    }

    private final Config config;
    private final Clock clock;
    private final EnvelopeValidator validator;
    private final Producer producer;
    private final HttpServer server;
    private final ExecutorService handlers;

    private final AtomicLong received = new AtomicLong();
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong failedBatches = new AtomicLong();

    private IngestGateway(Config config, Clock clock, Producer producer, HttpServer server) {
        this.config = config;
        this.clock = clock;
        this.validator = EnvelopeValidator.withDefaults(config.schema(), clock);
        this.producer = producer;
        this.server = server;
        AtomicInteger counter = new AtomicInteger();
        this.handlers = Executors.newFixedThreadPool(8, r -> {
            Thread t = new Thread(r, "ingest-http-" + counter.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    /** Creates the topics if needed, connects to the broker, and starts serving. */
    public static IngestGateway start(Config config, Clock clock) throws IOException {
        try (AdminClient admin = new AdminClient(config.bootstrap())) {
            admin.createTopicIfMissing(config.rawTopic(), config.rawPartitions());
            admin.createTopicIfMissing(config.deadLetterTopic(), 1);
        }
        // A short linger, since a request is already a batch and the sender is waiting on us.
        Producer producer = new Producer(config.bootstrap(), new Producer.Config(500, 2));
        HttpServer server = HttpServer.create(new InetSocketAddress(config.port()), 0);
        IngestGateway gateway = new IngestGateway(config, clock, producer, server);
        server.setExecutor(gateway.handlers);
        server.createContext("/v1/events", gateway::handleEvents);
        server.createContext("/v1/stats", gateway::handleStats);
        server.createContext("/health", ex -> gateway.respond(ex, 200, json("status", "ok")));
        server.start();
        return gateway;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handleEvents(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                ex.getResponseHeaders().set("Allow", "POST");
                respond(ex, 405, json("error", "use POST"));
                return;
            }
            byte[] body;
            try (InputStream in = ex.getRequestBody()) {
                body = in.readNBytes(config.maxBodyBytes() + 1);
            }
            if (body.length > config.maxBodyBytes()) {
                respond(ex, 413, json("error", "body is larger than " + config.maxBodyBytes() + " bytes"));
                return;
            }

            String text = new String(body, StandardCharsets.UTF_8);
            JsonElement parsed;
            try {
                parsed = JsonParser.parseString(text);
            } catch (JsonParseException e) {
                rejectWholeBody(ex, text, "body is not valid JSON");
                return;
            }
            if (!parsed.isJsonArray()) {
                rejectWholeBody(ex, text, "body must be a JSON array of events");
                return;
            }
            JsonArray events = parsed.getAsJsonArray();
            if (events.size() > config.maxEventsPerBatch()) {
                respond(ex, 413, json("error", "batch has more than " + config.maxEventsPerBatch() + " events"));
                return;
            }
            ingestBatch(ex, events);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.ERROR, "unexpected error handling a batch", e);
            respond(ex, 500, json("error", "internal error"));
        } finally {
            ex.close();
        }
    }

    private void ingestBatch(HttpExchange ex, JsonArray events) throws IOException {
        List<CompletableFuture<Long>> writes = new ArrayList<>(events.size());
        JsonArray errors = new JsonArray();
        int good = 0;
        try {
            for (int i = 0; i < events.size(); i++) {
                JsonElement element = events.get(i);
                EnvelopeValidator.Result result = validator.validate(element);
                if (result.isValid()) {
                    good++;
                    writes.add(producer.send(config.rawTopic(), utf8(result.roomCode()),
                            utf8(result.event().toString()), result.eventTime()));
                } else {
                    JsonObject error = new JsonObject();
                    error.addProperty("index", i);
                    error.addProperty("reason", result.reason());
                    errors.add(error);
                    writes.add(deadLetter(roomCodeOf(element), result.reason(), element, null));
                }
            }
            awaitAll(writes);
        } catch (IOException | RuntimeException e) {
            failedBatches.incrementAndGet();
            LOG.log(System.Logger.Level.WARNING, "could not store a batch of " + events.size() + " events, " + e);
            respond(ex, 503, json("error", "broker unavailable, retry the batch"));
            return;
        }

        received.addAndGet(events.size());
        accepted.addAndGet(good);
        rejected.addAndGet(errors.size());
        JsonObject response = new JsonObject();
        response.addProperty("accepted", good);
        response.addProperty("rejected", errors.size());
        response.add("errors", errors);
        respond(ex, 200, response);
    }

    /** Dead letters a body that could not be read as a batch at all, then answers 400. */
    private void rejectWholeBody(HttpExchange ex, String body, String reason) throws IOException {
        String kept = body.length() > MAX_DEAD_LETTER_BODY_CHARS ? body.substring(0, MAX_DEAD_LETTER_BODY_CHARS) : body;
        try {
            awaitAll(List.of(deadLetter(null, reason, null, kept)));
        } catch (IOException | RuntimeException e) {
            failedBatches.incrementAndGet();
            respond(ex, 503, json("error", "broker unavailable, retry the batch"));
            return;
        }
        rejected.incrementAndGet();
        respond(ex, 400, json("error", reason));
    }

    /** A dead letter holds the reason, when it arrived, and either the bad event or the raw body. */
    private CompletableFuture<Long> deadLetter(String roomCode, String reason, JsonElement event, String rawBody) {
        JsonObject letter = new JsonObject();
        letter.addProperty("reason", reason);
        letter.addProperty("receivedAt", clock.millis());
        if (event != null) {
            letter.add("event", event);
        }
        if (rawBody != null) {
            letter.addProperty("rawBody", rawBody);
        }
        return producer.send(config.deadLetterTopic(), utf8(roomCode), utf8(letter.toString()), -1);
    }

    private void awaitAll(List<CompletableFuture<Long>> writes) throws IOException {
        try {
            CompletableFuture.allOf(writes.toArray(new CompletableFuture[0]))
                    .get(config.produceTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new IOException("broker write failed", e.getCause());
        } catch (TimeoutException e) {
            throw new IOException("broker write timed out", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while waiting for the broker", e);
        }
    }

    private void handleStats(HttpExchange ex) throws IOException {
        JsonObject stats = new JsonObject();
        stats.addProperty("received", received.get());
        stats.addProperty("accepted", accepted.get());
        stats.addProperty("rejected", rejected.get());
        stats.addProperty("failedBatches", failedBatches.get());
        respond(ex, 200, stats);
    }

    private void respond(HttpExchange ex, int status, JsonObject body) throws IOException {
        byte[] bytes = utf8(body.toString());
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String roomCodeOf(JsonElement element) {
        if (element != null && element.isJsonObject()) {
            JsonElement code = element.getAsJsonObject().get("roomCode");
            if (code != null && code.isJsonPrimitive() && code.getAsJsonPrimitive().isString()) {
                return code.getAsString();
            }
        }
        return null;
    }

    private static JsonObject json(String key, String value) {
        JsonObject o = new JsonObject();
        o.addProperty(key, value);
        return o;
    }

    private static byte[] utf8(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        server.stop(0);
        handlers.shutdown();
        producer.close();
    }
}
