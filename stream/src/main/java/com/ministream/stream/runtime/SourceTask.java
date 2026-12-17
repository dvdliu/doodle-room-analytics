package com.ministream.stream.runtime;

import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.ReaderOutput;
import com.ministream.stream.connectors.Source;
import com.ministream.stream.connectors.SourceReader;

import java.util.HashMap;
import java.util.Map;

/**
 * Runs one source subtask. It pulls records from its reader, stamps their event time, and makes
 * watermarks.
 *
 * Watermarks are tracked per split. A split's watermark is the newest event time it has seen
 * minus the allowed out of orderness, minus one. The subtask sends the minimum over its splits,
 * leaving out splits that have had no records for the idle timeout. If every split is idle the
 * subtask marks itself idle downstream, and the first new record marks it active again.
 */
final class SourceTask<T> extends Task {

    private static final long POLL_MS = 50;

    private final Source<T> source;
    private final WatermarkStrategy<T> strategy;
    private SourceReader<T> reader;
    private volatile boolean cancelled;
    private volatile long requestedCheckpoint;
    private long lastCheckpoint;

    /** What a source subtask saves in a checkpoint. Split watermarks too, so they do not restart from nothing. */
    private record Snapshot(java.io.Serializable reader, java.util.HashMap<String, Long> splitMaxTimestamps)
            implements java.io.Serializable {
    }

    private static final class Split {
        long maxTimestamp = Long.MIN_VALUE;
        long lastRecordAt;

        Split(long now) {
            lastRecordAt = now;
        }
    }

    private final Map<String, Split> splits = new HashMap<>();

    SourceTask(int operatorId, String name, int subtaskIndex, int parallelism, Source<T> source,
               WatermarkStrategy<T> strategy, byte[] restoredState) {
        super(operatorId, name, subtaskIndex, parallelism, restoredState);
        this.source = source;
        this.strategy = strategy;
    }

    void cancel() {
        cancelled = true;
    }

    /** Asks the source thread to inject a barrier after its current poll. Called by the coordinator. */
    void requestCheckpoint(long id) {
        requestedCheckpoint = id;
    }

    @Override
    void runTask() throws Exception {
        reader = source.createReader(subtaskIndex, parallelism);
        long start = System.currentTimeMillis();
        for (String s : reader.splits()) {
            splits.put(s, new Split(start));
        }
        if (restoredState != null) {
            Snapshot snap = (Snapshot) StateSerde.fromBytes(restoredState);
            reader.restoreState(snap.reader());
            snap.splitMaxTimestamps().forEach((name, max) -> splits.computeIfAbsent(name, k -> new Split(start)).maxTimestamp = max);
        }
        if (splits.isEmpty()) {
            setOutputIdle(true); // nothing to read, so never hold anyone's watermark back
        }

        ReaderOutput<T> output = this::collect;
        long lastWatermarkAt = 0;
        boolean more = true;
        while (more && !cancelled && !Thread.currentThread().isInterrupted()) {
            more = reader.pollNext(output, POLL_MS);
            long now = System.currentTimeMillis();
            if (now - lastWatermarkAt >= strategy.emitIntervalMs()) {
                lastWatermarkAt = now;
                emitPeriodicWatermark(now);
            }
            long checkpoint = requestedCheckpoint;
            if (checkpoint > lastCheckpoint && more) {
                lastCheckpoint = checkpoint;
                injectBarrier(checkpoint);
            }
        }
        if (cancelled || Thread.currentThread().isInterrupted()) {
            return;
        }
        // A bounded input is done. MAX lets every downstream window fire.
        setOutputIdle(false);
        emitWatermark(Long.MAX_VALUE);
        broadcast(EndOfStream.INSTANCE);
    }

    /**
     * Saves where the reader is, then sends the barrier. Every record sent before this point is in
     * the checkpoint, and the reader will resume right after them.
     */
    private void injectBarrier(long checkpointId) throws Exception {
        java.util.HashMap<String, Long> maxTimestamps = new java.util.HashMap<>();
        splits.forEach((name, s) -> maxTimestamps.put(name, s.maxTimestamp));
        acknowledgeCheckpoint(checkpointId, new Snapshot(reader.snapshotState(), maxTimestamps));
        broadcast(new CheckpointBarrier(checkpointId));
    }

    private void collect(T value, String splitName) throws InterruptedException {
        long ts = strategy.timestampOf(value);
        long now = System.currentTimeMillis();
        Split split = splits.computeIfAbsent(splitName, k -> new Split(now));
        split.lastRecordAt = now;
        if (ts != StreamRecord.NO_TIMESTAMP && ts > split.maxTimestamp) {
            split.maxTimestamp = ts;
        }
        setOutputIdle(false);
        metrics.recordsIn.incrementAndGet();
        emit(MAIN, new StreamRecord<>(value, ts));
    }

    private void emitPeriodicWatermark(long now) throws InterruptedException {
        if (!strategy.emitsWatermarks() || splits.isEmpty()) {
            return;
        }
        long min = Long.MAX_VALUE;
        boolean anyActive = false;
        for (Split s : splits.values()) {
            if (strategy.idleTimeoutMs() > 0 && now - s.lastRecordAt > strategy.idleTimeoutMs()) {
                continue;
            }
            anyActive = true;
            long wm = s.maxTimestamp == Long.MIN_VALUE ? Long.MIN_VALUE : s.maxTimestamp - strategy.maxOutOfOrdernessMs() - 1;
            min = Math.min(min, wm);
        }
        if (!anyActive) {
            setOutputIdle(true);
            return;
        }
        if (min != Long.MIN_VALUE) {
            emitWatermark(min);
        }
    }

    @Override
    void cleanup() {
        if (reader != null) {
            try {
                reader.close();
            } catch (Exception e) {
                // best effort
            }
        }
    }
}
