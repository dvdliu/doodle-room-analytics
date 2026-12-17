package com.ministream.stream;

import com.ministream.stream.functions.TimestampAssigner;
import com.ministream.stream.runtime.StreamRecord;

import java.time.Duration;

/**
 * How a source stamps event time on records and makes watermarks.
 *
 * <pre>
 * WatermarkStrategy.&lt;Event&gt;forBoundedOutOfOrderness(Duration.ofSeconds(5))
 *     .withTimestampAssigner(Event::eventTime)
 *     .withIdleness(Duration.ofSeconds(10))
 * </pre>
 *
 * With bounded out of orderness, a split's watermark trails the newest event time it has seen by
 * that much, so events that arrive up to that late still count as on time. Idleness lets a split
 * that has gone quiet stop holding the watermark back.
 */
public final class WatermarkStrategy<T> {

    private final long maxOutOfOrdernessMs;
    private final TimestampAssigner<T> assigner;
    private final long idleTimeoutMs;
    private final long emitIntervalMs;

    private WatermarkStrategy(long maxOutOfOrdernessMs, TimestampAssigner<T> assigner, long idleTimeoutMs, long emitIntervalMs) {
        this.maxOutOfOrdernessMs = maxOutOfOrdernessMs;
        this.assigner = assigner;
        this.idleTimeoutMs = idleTimeoutMs;
        this.emitIntervalMs = emitIntervalMs;
    }

    public static <T> WatermarkStrategy<T> forBoundedOutOfOrderness(Duration maxOutOfOrderness) {
        if (maxOutOfOrderness.isNegative()) {
            throw new IllegalArgumentException("out of orderness cannot be negative");
        }
        return new WatermarkStrategy<>(maxOutOfOrderness.toMillis(), null, -1, 200);
    }

    /** For inputs whose event times never go backwards within a split. */
    public static <T> WatermarkStrategy<T> forMonotonousTimestamps() {
        return forBoundedOutOfOrderness(Duration.ZERO);
    }

    /** No event time at all. Event-time windows cannot be used on such a stream. */
    public static <T> WatermarkStrategy<T> noWatermarks() {
        return new WatermarkStrategy<>(-1, null, -1, 200);
    }

    public WatermarkStrategy<T> withTimestampAssigner(TimestampAssigner<T> timestampAssigner) {
        return new WatermarkStrategy<>(maxOutOfOrdernessMs, timestampAssigner, idleTimeoutMs, emitIntervalMs);
    }

    public WatermarkStrategy<T> withIdleness(Duration timeout) {
        return new WatermarkStrategy<>(maxOutOfOrdernessMs, assigner, timeout.toMillis(), emitIntervalMs);
    }

    /** How often sources send watermarks. 200 ms by default, like Flink. */
    public WatermarkStrategy<T> withEmitInterval(Duration interval) {
        return new WatermarkStrategy<>(maxOutOfOrdernessMs, assigner, idleTimeoutMs, interval.toMillis());
    }

    public boolean emitsWatermarks() {
        return maxOutOfOrdernessMs >= 0;
    }

    public long maxOutOfOrdernessMs() {
        return maxOutOfOrdernessMs;
    }

    public long idleTimeoutMs() {
        return idleTimeoutMs;
    }

    public long emitIntervalMs() {
        return emitIntervalMs;
    }

    public long timestampOf(T value) {
        return assigner == null ? StreamRecord.NO_TIMESTAMP : assigner.extractTimestamp(value);
    }
}
