package com.ministream.jobs;

import com.ministream.stream.DataStream;
import com.ministream.stream.OutputTag;
import com.ministream.stream.StreamEnvironment;
import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.WindowResult;
import com.ministream.stream.connectors.BrokerSink;
import com.ministream.stream.connectors.BrokerSource;
import com.ministream.stream.connectors.PrintSink;
import com.ministream.stream.windows.TumblingEventTimeWindows;

import java.time.Duration;

/**
 * How hard each word is. For every word and every window of event time, counts the turns it was
 * drawn in, what share of guessers got it, and how long the turns took.
 *
 * <pre>
 * raw-events ──▶ keep TURN_ENDED ──▶ key by word ──▶ tumbling window ──▶ word-stats
 *                                                        │
 *                                                        └─ too late ──▶ printed and counted
 * </pre>
 *
 * This is the first job on the engine, so it reads raw-events directly. Duplicate events are not
 * removed yet. That is the cleaning job's work in milestone 5.
 */
public final class WordStatsJob {

    public static final OutputTag<GameEvent> LATE = new OutputTag<>("late-turns");

    private WordStatsJob() {
    }

    /** Builds the job up to its results, so tests can attach their own sink. */
    public static DataStream<WindowResult<String, WordStats>> build(StreamEnvironment env, String bootstrap,
                                                                     boolean bounded, Duration window) {
        BrokerSource.Builder<GameEvent> source = BrokerSource.<GameEvent>builder()
                .bootstrap(bootstrap).topic("raw-events").deserializer(GameEvent::parse);
        if (bounded) {
            source.bounded();
        }
        WatermarkStrategy<GameEvent> watermarks = WatermarkStrategy.<GameEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner(GameEvent::eventTime)
                .withIdleness(Duration.ofSeconds(10));

        return env.fromSource(source.build(), watermarks, "raw-events")
                .filter(e -> e.is("doodle-room", "TURN_ENDED") && !e.payload().get("word").isJsonNull())
                .name("TurnEnded")
                .keyBy(e -> e.string("word"))
                .window(TumblingEventTimeWindows.of(window))
                .allowedLateness(Duration.ofSeconds(30))
                .sideOutputLateData(LATE)
                .aggregate(new WordStats.Aggregate());
    }

    public static void main(String[] args) throws Exception {
        JobOptions opts = JobOptions.parse(args);
        long windowSeconds = 60;
        String outputTopic = "word-stats";
        String sqlitePath = null;
        for (int i = 0; i < opts.extras.size(); i++) {
            switch (opts.extras.get(i)) {
                case "--window-seconds" -> windowSeconds = Long.parseLong(opts.extras.get(++i));
                case "--output-topic" -> outputTopic = opts.extras.get(++i);
                case "--sqlite" -> sqlitePath = opts.extras.get(++i);
                default -> {
                    System.err.println("usage: WordStatsJob " + JobOptions.USAGE
                            + "\n                    [--window-seconds N] [--output-topic NAME] [--sqlite PATH]");
                    System.exit(2);
                }
            }
        }

        StreamEnvironment env = opts.environment();
        DataStream<WindowResult<String, WordStats>> results = build(env, opts.bootstrap, opts.bounded, Duration.ofSeconds(windowSeconds));
        results.sinkTo(BrokerSink.<WindowResult<String, WordStats>>builder()
                .bootstrap(opts.bootstrap).topic(outputTopic).partitions(2)
                .key(WindowResult::key).value(WordStats::toJson).build());
        if (sqlitePath != null) {
            // One writer, since SQLite allows only one at a time.
            results.sinkTo(WordStats.sqliteSink(sqlitePath)).setParallelism(1).name("SQLite");
        }
        results.map(WordStats::toJson).sinkTo(new PrintSink<>("word-stats")).setParallelism(1);
        results.getSideOutput(LATE).map(e -> "too late for its window: " + e.eventId())
                .sinkTo(new PrintSink<>("late")).setParallelism(1);
        JobOptions.runAndReport(env, "word stats");
    }
}
