package com.ministream.jobs;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.ministream.stream.DataStream;
import com.ministream.stream.OutputTag;
import com.ministream.stream.StreamEnvironment;
import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.BrokerSink;
import com.ministream.stream.connectors.BrokerSource;
import com.ministream.stream.functions.KeyedProcessFunction;
import com.ministream.stream.state.MapState;

import java.time.Duration;
import java.util.Locale;

/**
 * The transform step of the pipeline. Reads raw-events and writes clean, deduplicated, checked
 * events to one topic per kind.
 *
 * <pre>
 * raw-events ──▶ key by room ──▶ clean ──┬──▶ game-events
 *                                        ├──▶ strokes        (side output)
 *                                        ├──▶ ai-events      (side output)
 *                                        └──▶ dead-letters   (side output, with the reason)
 * </pre>
 *
 * For each event it
 * <ol>
 *   <li>drops it if the room has seen its event id in the last 10 minutes,</li>
 *   <li>sends it to dead-letters if its payload is missing a required field,</li>
 *   <li>uppercases the room code, trims and lowercases words and guesses, and adds ingestLagMs,
 *       the time between the event happening and the gateway receiving it,</li>
 *   <li>and routes it by kind.</li>
 * </ol>
 *
 * Keying by room keeps each room's events on one subtask in order, so the clean topics are in
 * order per room just like raw-events. The output topics are keyed by room code as well.
 */
public final class CleaningJob {

    public static final OutputTag<GameEvent> STROKES = new OutputTag<>("strokes");
    public static final OutputTag<GameEvent> AI_EVENTS = new OutputTag<>("ai-events");
    public static final OutputTag<Rejected> REJECTED = new OutputTag<>("rejected");

    /** An event the cleaning job refused, and why. */
    public record Rejected(GameEvent event, String reason) {
        public String toJson() {
            JsonObject o = new JsonObject();
            o.addProperty("reason", reason);
            o.addProperty("stage", "cleaning");
            o.addProperty("receivedAt", System.currentTimeMillis());
            o.add("event", com.google.gson.JsonParser.parseString(event.toJson()));
            return o.toString();
        }
    }

    /** The four streams the job produces. */
    public record Outputs(DataStream<GameEvent> gameEvents, DataStream<GameEvent> strokes,
                          DataStream<GameEvent> aiEvents, DataStream<Rejected> rejected) {
    }

    private CleaningJob() {
    }

    /** Cleans a stream of raw events. Used by main with the broker and by tests with in-memory data. */
    public static Outputs clean(DataStream<GameEvent> raw) {
        DataStream<GameEvent> game = raw
                .keyBy(e -> e.roomCode().toUpperCase(Locale.ROOT))
                .process(Clean::new)
                .name("Clean");
        return new Outputs(game, game.getSideOutput(STROKES), game.getSideOutput(AI_EVENTS), game.getSideOutput(REJECTED));
    }

    static final class Clean extends KeyedProcessFunction<String, GameEvent, GameEvent> {
        private MapState<String, Boolean> seen;

        @Override
        public void open(StateContext state) {
            seen = state.mapState("seen-event-ids", DropDuplicates.REMEMBER_FOR);
        }

        @Override
        public void processElement(GameEvent e, Context<String, GameEvent> ctx) {
            if (seen.contains(e.eventId())) {
                ctx.counter("duplicatesDropped").incrementAndGet();
                return;
            }
            seen.put(e.eventId(), true);

            String problem = PayloadRules.problem(e);
            if (problem != null) {
                ctx.counter("invalidPayloads").incrementAndGet();
                ctx.output(REJECTED, new Rejected(e, problem));
                return;
            }

            GameEvent clean = normalize(e);
            if (clean.type().equals("STROKE")) {
                ctx.output(STROKES, clean);
            } else if (clean.source().equals("ai-player")) {
                ctx.output(AI_EVENTS, clean);
            } else {
                ctx.collect(clean);
            }
        }
    }

    static GameEvent normalize(GameEvent e) {
        JsonObject payload = e.payload().deepCopy();
        for (String field : new String[]{"word", "guess"}) {
            JsonElement v = payload.get(field);
            if (v != null && v.isJsonPrimitive() && v.getAsJsonPrimitive().isString()) {
                payload.addProperty(field, normalizeText(v.getAsString()));
            }
        }
        if (e.ingestTime() >= 0) {
            payload.addProperty("ingestLagMs", e.ingestTime() - e.eventTime());
        }
        return new GameEvent(e.eventId(), e.source(), e.type(), e.roomCode().toUpperCase(Locale.ROOT),
                e.eventTime(), e.ingestTime(), payload);
    }

    static String normalizeText(String s) {
        return s.trim().toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
    }

    /** Reads raw-events with event time, for main and the end to end test. */
    public static DataStream<GameEvent> rawEvents(StreamEnvironment env, String bootstrap, boolean bounded) {
        BrokerSource.Builder<GameEvent> source = BrokerSource.<GameEvent>builder()
                .bootstrap(bootstrap).topic("raw-events").deserializer(GameEvent::parse);
        if (bounded) {
            source.bounded();
        }
        return env.fromSource(source.build(),
                WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner(GameEvent::eventTime)
                        .withIdleness(Duration.ofSeconds(10)),
                "raw-events");
    }

    /** Writes the four outputs to their topics, each keyed by room code. */
    public static void writeToTopics(Outputs out, String bootstrap) {
        out.gameEvents().sinkTo(topic(bootstrap, "game-events", 4)).name("game-events");
        out.strokes().sinkTo(topic(bootstrap, "strokes", 4)).name("strokes");
        out.aiEvents().sinkTo(topic(bootstrap, "ai-events", 4)).name("ai-events");
        out.rejected().sinkTo(BrokerSink.<Rejected>builder().bootstrap(bootstrap).topic("dead-letters").partitions(1)
                .key(r -> r.event().roomCode()).value(Rejected::toJson).build()).name("dead-letters");
    }

    private static BrokerSink<GameEvent> topic(String bootstrap, String name, int partitions) {
        return BrokerSink.<GameEvent>builder().bootstrap(bootstrap).topic(name).partitions(partitions)
                .key(GameEvent::roomCode).value(GameEvent::toJson).build();
    }

    public static void main(String[] args) throws Exception {
        JobOptions opts = JobOptions.parse(args);
        if (!opts.extras.isEmpty()) {
            System.err.println("usage: CleaningJob " + JobOptions.USAGE);
            System.exit(2);
        }
        StreamEnvironment env = opts.environment();
        writeToTopics(clean(rawEvents(env, opts.bootstrap, opts.bounded)), opts.bootstrap);
        JobOptions.runAndReport(env, "cleaning");
    }
}
