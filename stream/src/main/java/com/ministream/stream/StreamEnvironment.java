package com.ministream.stream;

import com.ministream.stream.connectors.CollectionSource;
import com.ministream.stream.connectors.Source;
import com.ministream.stream.runtime.JobConfig;
import com.ministream.stream.runtime.JobHandle;
import com.ministream.stream.runtime.JobRunner;
import com.ministream.stream.runtime.StreamOperator;
import com.ministream.stream.runtime.Transformation;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Where a job is built and started. Calls on DataStream only describe the job. Nothing runs
 * until {@link #execute}.
 *
 * <pre>
 * StreamEnvironment env = StreamEnvironment.create().setParallelism(4);
 * env.fromSource(source, watermarks, "events").filter(...).sinkTo(sink);
 * JobHandle job = env.execute("my job");
 * </pre>
 */
public final class StreamEnvironment {

    private final List<Transformation> graph = new ArrayList<>();
    private int parallelism = 1;
    private int bufferCapacity = 1024;
    private Path checkpointDir;
    private long checkpointIntervalMs;
    private long checkpointTimeoutMs = 60_000;
    private Integer maxRestarts;
    private long restartDelayMs = 1000;
    private boolean restoreOnStart;

    private StreamEnvironment() {
    }

    public static StreamEnvironment create() {
        return new StreamEnvironment();
    }

    /** Parallelism for every operator that does not set its own. */
    public StreamEnvironment setParallelism(int n) {
        if (n < 1) {
            throw new IllegalArgumentException("parallelism must be at least 1");
        }
        this.parallelism = n;
        return this;
    }

    /**
     * How many elements each subtask's input queue holds. When it is full, upstream subtasks
     * block, which is how backpressure works.
     */
    public StreamEnvironment setBufferCapacity(int elements) {
        this.bufferCapacity = elements;
        return this;
    }

    /**
     * Takes a checkpoint every interval and keeps the latest few in dir. A job that fails then
     * restarts from its latest checkpoint instead of from the beginning, so its state and its
     * position in every source are as if the failure never happened.
     */
    public StreamEnvironment enableCheckpointing(Duration interval, Path dir) {
        this.checkpointIntervalMs = interval.toMillis();
        this.checkpointDir = dir;
        return this;
    }

    /** Abandons a checkpoint that is not done in this time. One minute by default. */
    public StreamEnvironment setCheckpointTimeout(Duration timeout) {
        this.checkpointTimeoutMs = timeout.toMillis();
        return this;
    }

    /**
     * How many times to restart a failed job, and how long to wait first. With checkpointing on,
     * the default is 3 restarts one second apart. Without it, a failed job is not restarted.
     */
    public StreamEnvironment setRestartStrategy(int restarts, Duration delay) {
        this.maxRestarts = restarts;
        this.restartDelayMs = delay.toMillis();
        return this;
    }

    /**
     * Starts the job from the latest checkpoint in the checkpoint directory, if there is one. This
     * is how a job picks up where it left off after its whole process was killed.
     */
    public StreamEnvironment restoreFromLatestCheckpoint() {
        this.restoreOnStart = true;
        return this;
    }

    public <T> DataStream<T> fromSource(Source<T> source, WatermarkStrategy<T> watermarks, String name) {
        Transformation t = Transformation.source(graph.size(), name, source, watermarks);
        graph.add(t);
        return new DataStream<>(this, t, null);
    }

    /** A bounded stream of the given values, read by one subtask, with no event time. */
    public <T> DataStream<T> fromCollection(List<T> values) {
        return fromSource(CollectionSource.of(values), WatermarkStrategy.noWatermarks(), "Collection");
    }

    Transformation addOperator(String name, Supplier<StreamOperator<?>> factory, Transformation.Input... inputs) {
        Transformation t = Transformation.operator(graph.size(), name, factory, inputs);
        graph.add(t);
        return t;
    }

    /** Starts the job and returns right away. */
    public JobHandle execute(String jobName) throws Exception {
        if (graph.isEmpty()) {
            throw new IllegalStateException("the job has no sources");
        }
        if (restoreOnStart && checkpointDir == null) {
            throw new IllegalStateException("restoring needs checkpointing enabled with a directory");
        }
        int restarts = maxRestarts != null ? maxRestarts : checkpointDir != null ? 3 : 0;
        JobConfig config = new JobConfig(parallelism, bufferCapacity, checkpointDir, checkpointIntervalMs,
                checkpointTimeoutMs, restarts, restartDelayMs, restoreOnStart);
        return JobRunner.start(jobName, List.copyOf(graph), config);
    }

    /** Runs a bounded job to the end, throwing if it fails or takes longer than the timeout. */
    public void executeAndWait(String jobName, Duration timeout) throws Exception {
        JobHandle job = execute(jobName);
        if (!job.await(timeout)) {
            job.cancel();
            throw new JobExecutionException("job " + jobName + " did not finish within " + timeout, null);
        }
    }
}
