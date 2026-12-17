package com.ministream.loadgen;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Plays many simulated Doodle Room games at once and sends their events to the ingest gateway
 * at a target rate.
 *
 * One thread runs the games and paces them. It hands batches to a few sender threads that POST
 * them, so a slow gateway pushes back on the generator through a bounded queue and the report
 * shows the rate that was actually reached.
 *
 * Three kinds of trouble can be mixed in, each as a fraction of events.
 * <ul>
 *   <li>Bad events are extra malformed events with a new id. The gateway should send exactly
 *       these to its dead letter topic.</li>
 *   <li>Duplicates resend an event a little later with the same id, like a publisher retrying
 *       after a timeout. The cleaning job should drop them.</li>
 *   <li>Late events keep their original event time but are held back before sending, so they
 *       reach the broker after newer events. That is what watermarks have to handle.</li>
 * </ul>
 * With the same seed, the games and the trouble are the same on every run. Only the times differ.
 */
public final class LoadGenerator {

    /**
     * @param gatewayUrl        the gateway's /v1/events URL
     * @param eventsPerSecond   target rate of game events, not counting bad events and duplicates
     * @param duration          how long to run
     * @param concurrentRooms   how many games run at once. A finished game is replaced by a new one
     * @param botFraction       chance each simulated player is an AI
     * @param badFraction       extra malformed events per game event
     * @param duplicateFraction game events that are sent twice
     * @param lateFraction      game events that are held back before sending
     * @param maxLateness       longest hold for a late event
     * @param batchSize         most events per POST
     * @param senders           threads POSTing at once
     * @param seed              makes a run repeatable
     */
    public record Config(
            String gatewayUrl,
            double eventsPerSecond,
            Duration duration,
            int concurrentRooms,
            double botFraction,
            double badFraction,
            double duplicateFraction,
            double lateFraction,
            Duration maxLateness,
            int batchSize,
            int senders,
            long seed) {

        public static Config defaults(String gatewayUrl) {
            return new Config(gatewayUrl, 200, Duration.ofSeconds(30), 20, 0.3, 0.01, 0.01, 0.02,
                    Duration.ofSeconds(10), 100, 4, System.nanoTime());
        }
    }

    /** What happened during a run. Sent counts every event POSTed, including bad events and duplicates. */
    public record Report(
            long gameEvents,
            long badEvents,
            long duplicates,
            long lateEvents,
            long sent,
            long accepted,
            long rejected,
            long failedBatches,
            long lostEvents,
            long gamesFinished,
            double seconds,
            long p50LatencyMs,
            long p99LatencyMs) {

        public double achievedRate() {
            return seconds > 0 ? gameEvents / seconds : 0;
        }

        @Override
        public String toString() {
            return String.format(
                    "game events %d (%.0f/s), bad %d, duplicates %d, late %d%n"
                            + "sent %d, accepted %d, rejected %d, failed batches %d (%d events lost)%n"
                            + "games finished %d, POST latency p50 %d ms, p99 %d ms",
                    gameEvents, achievedRate(), badEvents, duplicates, lateEvents,
                    sent, accepted, rejected, failedBatches, lostEvents,
                    gamesFinished, p50LatencyMs, p99LatencyMs);
        }
    }

    private record Delayed(long releaseAtNanos, JsonObject event) {
    }

    private static final JsonArray STOP = new JsonArray();
    private static final int MAX_ATTEMPTS = 5;

    private final Config config;
    private final Random rng;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final BlockingQueue<JsonArray> outbox;
    private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong failedBatches = new AtomicLong();
    private final AtomicLong lostEvents = new AtomicLong();

    private long gameEvents;
    private long badEvents;
    private long duplicates;
    private long lateEvents;
    private long gamesFinished;

    public LoadGenerator(Config config) {
        this.config = config;
        this.rng = new Random(config.seed());
        this.outbox = new ArrayBlockingQueue<>(Math.max(4, config.senders() * 4));
    }

    /** Runs for the configured duration and returns what happened. Progress lines go to the given consumer. */
    public Report run(Consumer<String> progress) throws InterruptedException {
        List<Thread> senderThreads = new ArrayList<>();
        for (int i = 0; i < config.senders(); i++) {
            Thread t = new Thread(this::sendLoop, "loadgen-sender-" + i);
            t.setDaemon(true);
            t.start();
            senderThreads.add(t);
        }

        List<SimulatedGame> games = new ArrayList<>();
        for (int i = 0; i < config.concurrentRooms(); i++) {
            games.add(new SimulatedGame(new Random(rng.nextLong()), config.botFraction()));
        }
        PriorityQueue<Delayed> held = new PriorityQueue<>((a, b) -> Long.compare(a.releaseAtNanos(), b.releaseAtNanos()));
        JsonArray batch = new JsonArray();

        long start = System.nanoTime();
        long end = start + config.duration().toNanos();
        long lastFlush = start;
        long lastProgress = start;
        int next = 0;

        while (System.nanoTime() < end) {
            long now = System.nanoTime();
            long due = (long) ((now - start) / 1e9 * config.eventsPerSecond()) - gameEvents;
            for (long i = 0; i < due; i++) {
                SimulatedGame game = games.get(next);
                SimulatedGame.Event e = game.next();
                if (game.isDone()) {
                    gamesFinished++;
                    games.set(next, new SimulatedGame(new Random(rng.nextLong()), config.botFraction()));
                }
                next = (next + 1) % games.size();
                if (e == null) {
                    continue;
                }
                gameEvents++;
                JsonObject envelope = envelope(e);

                if (rng.nextDouble() < config.lateFraction()) {
                    lateEvents++;
                    held.add(new Delayed(now + randomNanos(config.maxLateness()), envelope));
                } else {
                    batch.add(envelope);
                }
                if (rng.nextDouble() < config.duplicateFraction()) {
                    duplicates++;
                    held.add(new Delayed(now + randomNanos(Duration.ofSeconds(2)), envelope.deepCopy()));
                }
                if (rng.nextDouble() < config.badFraction()) {
                    badEvents++;
                    batch.add(corrupt(envelope));
                }
                if (batch.size() >= config.batchSize()) {
                    batch = flush(batch);
                    lastFlush = now;
                }
            }
            while (!held.isEmpty() && held.peek().releaseAtNanos() <= now) {
                batch.add(held.poll().event());
                if (batch.size() >= config.batchSize()) {
                    batch = flush(batch);
                    lastFlush = now;
                }
            }
            if (batch.size() > 0 && now - lastFlush > TimeUnit.MILLISECONDS.toNanos(100)) {
                batch = flush(batch);
                lastFlush = now;
            }
            if (progress != null && now - lastProgress > TimeUnit.SECONDS.toNanos(5)) {
                progress.accept(String.format("%.0fs: %d game events, %d accepted, %d rejected",
                        (now - start) / 1e9, gameEvents, accepted.get(), rejected.get()));
                lastProgress = now;
            }
            Thread.sleep(5);
        }

        // Send whatever is still held back, then stop the senders.
        while (!held.isEmpty()) {
            batch.add(held.poll().event());
            if (batch.size() >= config.batchSize()) {
                batch = flush(batch);
            }
        }
        if (batch.size() > 0) {
            flush(batch);
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        for (int i = 0; i < senderThreads.size(); i++) {
            outbox.put(STOP);
        }
        for (Thread t : senderThreads) {
            t.join();
        }

        List<Long> sorted = new ArrayList<>(latencies);
        Collections.sort(sorted);
        return new Report(gameEvents, badEvents, duplicates, lateEvents, sent.get(), accepted.get(),
                rejected.get(), failedBatches.get(), lostEvents.get(), gamesFinished, seconds,
                percentile(sorted, 0.50), percentile(sorted, 0.99));
    }

    private JsonArray flush(JsonArray batch) throws InterruptedException {
        outbox.put(batch); // blocks when the senders fall behind, which slows the generator down
        return new JsonArray();
    }

    private JsonObject envelope(SimulatedGame.Event e) {
        JsonObject o = new JsonObject();
        o.addProperty("eventId", new UUID(rng.nextLong(), rng.nextLong()).toString());
        o.addProperty("source", e.source());
        o.addProperty("type", e.type());
        o.addProperty("roomCode", e.roomCode());
        o.addProperty("eventTime", System.currentTimeMillis());
        o.add("payload", e.payload());
        return o;
    }

    /** A copy of a good event, with a new id, broken in one of the ways the gateway checks for. */
    private JsonObject corrupt(JsonObject good) {
        JsonObject bad = good.deepCopy();
        bad.addProperty("eventId", new UUID(rng.nextLong(), rng.nextLong()).toString());
        switch (rng.nextInt(4)) {
            case 0 -> bad.remove("roomCode");
            case 1 -> bad.addProperty("type", "NOT_A_REAL_TYPE");
            case 2 -> bad.addProperty("eventTime", "yesterday");
            default -> bad.add("payload", new JsonArray());
        }
        return bad;
    }

    private void sendLoop() {
        while (true) {
            JsonArray batch;
            try {
                batch = outbox.take();
            } catch (InterruptedException e) {
                return;
            }
            if (batch == STOP) {
                return;
            }
            post(batch);
        }
    }

    /** POSTs a batch, retrying a few times with backoff if the gateway is down or busy. */
    private void post(JsonArray batch) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(config.gatewayUrl()))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(batch.toString()))
                .build();
        long backoffMs = 200;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            long started = System.nanoTime();
            try {
                HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200) {
                    latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
                    JsonObject result = JsonParser.parseString(response.body()).getAsJsonObject();
                    sent.addAndGet(batch.size());
                    accepted.addAndGet(result.get("accepted").getAsLong());
                    rejected.addAndGet(result.get("rejected").getAsLong());
                    return;
                }
                if (response.statusCode() < 500) {
                    break; // the gateway will refuse this batch every time
                }
            } catch (IOException e) {
                // fall through to retry
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            backoffMs *= 2;
        }
        failedBatches.incrementAndGet();
        lostEvents.addAndGet(batch.size());
    }

    private long randomNanos(Duration max) {
        return (long) (rng.nextDouble() * max.toNanos());
    }

    private static long percentile(List<Long> sorted, double p) {
        if (sorted.isEmpty()) return 0;
        return sorted.get(Math.min(sorted.size() - 1, (int) Math.floor(p * sorted.size())));
    }
}
