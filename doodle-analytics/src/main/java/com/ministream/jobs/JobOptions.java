package com.ministream.jobs;

import com.ministream.stream.StreamEnvironment;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * The command line flags every job shares. Flags a job does not know are left in extras for it
 * to read itself.
 */
final class JobOptions {

    String bootstrap = "localhost:9092";
    boolean bounded;
    int parallelism = 2;
    Path checkpointDir;
    long checkpointIntervalMs = 2000;
    final List<String> extras = new ArrayList<>();

    static final String USAGE = "[--broker host:port] [--bounded] [--parallelism N] [--checkpoint-dir PATH] [--checkpoint-interval-ms N]";

    static JobOptions parse(String[] args) {
        JobOptions o = new JobOptions();
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--broker" -> o.bootstrap = args[++i];
                case "--bounded" -> o.bounded = true;
                case "--parallelism" -> o.parallelism = Integer.parseInt(args[++i]);
                case "--checkpoint-dir" -> o.checkpointDir = Path.of(args[++i]);
                case "--checkpoint-interval-ms" -> o.checkpointIntervalMs = Long.parseLong(args[++i]);
                default -> o.extras.add(args[i]);
            }
        }
        return o;
    }

    /**
     * Starts the job and waits for it. Ctrl+C stops it. Either way the metrics are printed once,
     * from whichever of the shutdown hook and this method gets there first.
     */
    static void runAndReport(StreamEnvironment env, String name) throws Exception {
        com.ministream.stream.runtime.JobHandle job = env.execute(name);
        if (job.restoredFromCheckpoint() > 0) {
            System.err.println("restored from checkpoint " + job.restoredFromCheckpoint());
        }
        java.util.concurrent.atomic.AtomicBoolean printed = new java.util.concurrent.atomic.AtomicBoolean();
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

    /** An environment with this parallelism, checkpointing if a directory was given, and restoring from it. */
    StreamEnvironment environment() {
        StreamEnvironment env = StreamEnvironment.create().setParallelism(parallelism);
        if (checkpointDir != null) {
            env.enableCheckpointing(Duration.ofMillis(checkpointIntervalMs), checkpointDir).restoreFromLatestCheckpoint();
        }
        return env;
    }
}
