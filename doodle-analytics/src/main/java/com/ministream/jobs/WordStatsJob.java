package com.ministream.jobs;

import com.ministream.stream.DataStream;
import com.ministream.stream.OutputTag;
import com.ministream.stream.StreamEnvironment;
import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.WindowResult;
import com.ministream.stream.connectors.BrokerSink;
import com.ministream.stream.connectors.BrokerSource;
import com.ministream.stream.connectors.PrintSink;
import com.ministream.stream.runtime.JobHandle;
import com.ministream.stream.windows.TumblingEventTimeWindows;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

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
        String bootstrap = "localhost:9092";
        boolean bounded = false;
        int parallelism = 2;
        long windowSeconds = 60;
        String outputTopic = "word-stats";
        Path checkpointDir = null;
        String sqlitePath = null;
        long checkpointIntervalMs = 2000;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--broker" -> bootstrap = args[++i];
                case "--bounded" -> bounded = true;
                case "--parallelism" -> parallelism = Integer.parseInt(args[++i]);
                case "--window-seconds" -> windowSeconds = Long.parseLong(args[++i]);
                case "--output-topic" -> outputTopic = args[++i];
                case "--checkpoint-dir" -> checkpointDir = Path.of(args[++i]);
                case "--checkpoint-interval-ms" -> checkpointIntervalMs = Long.parseLong(args[++i]);
                case "--sqlite" -> sqlitePath = args[++i];
                default -> {
                    System.err.println("usage: WordStatsJob [--broker host:port] [--bounded] [--parallelism N] [--window-seconds N]\n"
                            + "                    [--output-topic NAME] [--checkpoint-dir PATH] [--checkpoint-interval-ms N]\n"
                            + "                    [--sqlite PATH]");
                    System.exit(2);
                }
            }
        }

        StreamEnvironment env = StreamEnvironment.create().setParallelism(parallelism);
        if (checkpointDir != null) {
            // Checkpoint regularly, and if earlier runs left checkpoints, carry on from the latest one.
            env.enableCheckpointing(Duration.ofMillis(checkpointIntervalMs), checkpointDir).restoreFromLatestCheckpoint();
        }
        DataStream<WindowResult<String, WordStats>> results = build(env, bootstrap, bounded, Duration.ofSeconds(windowSeconds));
        results.sinkTo(BrokerSink.<WindowResult<String, WordStats>>builder()
                .bootstrap(bootstrap).topic(outputTopic).partitions(2)
                .key(WindowResult::key).value(WordStats::toJson).build());
        if (sqlitePath != null) {
            // One writer, since SQLite allows only one at a time.
            results.sinkTo(WordStats.sqliteSink(sqlitePath)).setParallelism(1).name("SQLite");
        }
        results.map(WordStats::toJson).sinkTo(new PrintSink<>("word-stats")).setParallelism(1);
        results.getSideOutput(LATE).map(e -> "too late for its window: " + e.eventId())
                .sinkTo(new PrintSink<>("late")).setParallelism(1);

        JobHandle job = env.execute("word stats");
        if (job.restoredFromCheckpoint() > 0) {
            System.err.println("restored from checkpoint " + job.restoredFromCheckpoint());
        }
        // Ctrl+C stops the job. Whichever of the hook and main gets there first prints the metrics once.
        AtomicBoolean printed = new AtomicBoolean();
        Runnable printMetrics = () -> {
            if (printed.compareAndSet(false, true)) {
                job.metrics().forEach(System.err::println);
            }
        };
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            job.cancel();
            try {
                job.await(Duration.ofSeconds(3));
            } catch (Exception e) {
                System.err.println("job stopped with an error: " + e);
            }
            printMetrics.run();
        }));
        job.await(Duration.ofDays(365));
        printMetrics.run();
    }
}
