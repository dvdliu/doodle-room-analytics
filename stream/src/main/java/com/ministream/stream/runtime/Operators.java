package com.ministream.stream.runtime;

import com.ministream.stream.connectors.Sink;
import com.ministream.stream.connectors.SinkWriter;
import com.ministream.stream.functions.FilterFunction;
import com.ministream.stream.functions.FlatMapFunction;
import com.ministream.stream.functions.MapFunction;

/** The simple record-at-a-time operators. Each keeps the record's event time. */
public final class Operators {

    private Operators() {
    }

    public static <T, R> StreamOperator<R> map(MapFunction<T, R> fn) {
        return new StreamOperator<>() {
            @Override
            @SuppressWarnings("unchecked")
            public void processElement(int input, StreamRecord<?> record) throws Exception {
                ctx.collect(fn.map((T) record.value()), record.timestamp());
            }
        };
    }

    public static <T> StreamOperator<T> filter(FilterFunction<T> fn) {
        return new StreamOperator<>() {
            @Override
            @SuppressWarnings("unchecked")
            public void processElement(int input, StreamRecord<?> record) throws Exception {
                T value = (T) record.value();
                if (fn.filter(value)) {
                    ctx.collect(value, record.timestamp());
                }
            }
        };
    }

    public static <T, R> StreamOperator<R> flatMap(FlatMapFunction<T, R> fn) {
        return new StreamOperator<>() {
            @Override
            @SuppressWarnings("unchecked")
            public void processElement(int input, StreamRecord<?> record) throws Exception {
                long ts = record.timestamp();
                fn.flatMap((T) record.value(), value -> ctx.collect(value, ts));
            }
        };
    }

    /** Hands records to a sink writer, and flushes it when the input ends. */
    public static <T> StreamOperator<Void> sink(Sink<T> sink) {
        return new StreamOperator<>() {
            private SinkWriter<T> writer;

            @Override
            public void open() throws Exception {
                writer = sink.createWriter(ctx.subtaskIndex(), ctx.parallelism());
            }

            @Override
            @SuppressWarnings("unchecked")
            public void processElement(int input, StreamRecord<?> record) throws Exception {
                writer.write((T) record.value(), record.timestamp());
            }

            /** Everything before the barrier must really be written before the checkpoint counts. */
            @Override
            public Object snapshotState(long checkpointId) throws Exception {
                writer.flush();
                return null;
            }

            @Override
            public void onProcessingTime(long nowMillis) throws Exception {
                writer.onProcessingTime(nowMillis);
            }

            @Override
            public void endInput() throws Exception {
                writer.flush();
            }

            @Override
            public void close() throws Exception {
                if (writer != null) {
                    writer.close();
                }
            }
        };
    }
}
