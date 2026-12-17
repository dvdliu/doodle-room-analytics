package com.ministream.stream.runtime;

import com.ministream.stream.OutputTag;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** One parallel subtask of an operator or source, run by its own thread. Holds the output side. */
abstract class Task implements Runnable {

    static final Object MAIN = new Object();

    final int operatorId;
    final String name;
    final int subtaskIndex;
    final int parallelism;
    final TaskMetrics metrics;
    /** The checkpointed state this subtask starts from, or null to start fresh. */
    final byte[] restoredState;
    Attempt attempt;
    volatile boolean finished;

    private final Map<Object, List<EdgeWriter>> outputsByTag = new HashMap<>();
    private final List<EdgeWriter> allOutputs = new ArrayList<>();
    private long lastEmittedWatermark = Long.MIN_VALUE;
    boolean outputIdle;

    Task(int operatorId, String name, int subtaskIndex, int parallelism, byte[] restoredState) {
        this.operatorId = operatorId;
        this.name = name;
        this.subtaskIndex = subtaskIndex;
        this.parallelism = parallelism;
        this.restoredState = restoredState;
        this.metrics = new TaskMetrics(name, subtaskIndex);
    }

    /** Names this subtask's state in a checkpoint. Stays the same as long as the job graph does. */
    String key() {
        return operatorId + "-" + subtaskIndex;
    }

    /** Serializes the state right away, in this thread, so later changes cannot leak into the checkpoint. */
    void acknowledgeCheckpoint(long checkpointId, Object state) throws java.io.IOException {
        byte[] bytes;
        try {
            bytes = StateSerde.toBytes(state);
        } catch (java.io.NotSerializableException e) {
            throw new IllegalStateException("checkpoint " + checkpointId + " failed because " + this + " keeps a "
                    + e.getMessage() + " in its state. Everything kept in state, such as keys, accumulators, and "
                    + "records buffered by a join, must implement java.io.Serializable.", e);
        }
        attempt.acknowledge(checkpointId, this, bytes);
    }

    void addOutput(EdgeWriter writer) {
        outputsByTag.computeIfAbsent(writer.tag == null ? MAIN : writer.tag, k -> new ArrayList<>()).add(writer);
        allOutputs.add(writer);
    }

    void emit(Object tag, StreamRecord<?> record) {
        List<EdgeWriter> writers = outputsByTag.get(tag);
        if (writers == null) {
            return; // nobody reads this output
        }
        try {
            for (EdgeWriter w : writers) {
                w.emit(record);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TaskInterrupted(e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("could not route a record", e);
        }
        if (tag == MAIN) {
            metrics.recordsOut.incrementAndGet();
        }
    }

    void broadcast(StreamElement element) throws InterruptedException {
        for (EdgeWriter w : allOutputs) {
            w.broadcast(element);
        }
    }

    void emitWatermark(long watermark) {
        if (watermark <= lastEmittedWatermark) {
            return;
        }
        lastEmittedWatermark = watermark;
        metrics.watermark = watermark;
        try {
            broadcast(new Watermark(watermark));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TaskInterrupted(e);
        }
    }

    void setOutputIdle(boolean idle) throws InterruptedException {
        if (idle != outputIdle) {
            outputIdle = idle;
            broadcast(idle ? StreamStatus.IDLE : StreamStatus.ACTIVE);
        }
    }

    AtomicLong counter(String counterName) {
        return metrics.counters.computeIfAbsent(counterName, k -> new AtomicLong());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    <OUT> OperatorContext<OUT> context(java.util.function.LongSupplier currentWatermark) {
        Task task = this;
        return new OperatorContext<>() {
            public void collect(OUT value, long timestamp) {
                task.emit(MAIN, new StreamRecord<>(value, timestamp));
            }

            public <X> void collect(OutputTag<X> tag, X value, long timestamp) {
                task.emit(tag, new StreamRecord<>(value, timestamp));
            }

            public void emitWatermark(long watermark) {
                task.emitWatermark(watermark);
            }

            public long currentWatermark() {
                return currentWatermark.getAsLong();
            }

            public int subtaskIndex() {
                return subtaskIndex;
            }

            public int parallelism() {
                return parallelism;
            }

            public AtomicLong counter(String counterName) {
                return task.counter(counterName);
            }
        };
    }

    @Override
    public final void run() {
        try {
            runTask();
            finished = true;
        } catch (InterruptedException | TaskInterrupted e) {
            // Cancelled, or another task failed and the job is shutting down.
        } catch (Throwable t) {
            attempt.fail(this, t);
        } finally {
            cleanup();
        }
    }

    abstract void runTask() throws Exception;

    abstract void cleanup();

    @Override
    public String toString() {
        return name + " (" + (subtaskIndex + 1) + "/" + parallelism + ")";
    }
}
