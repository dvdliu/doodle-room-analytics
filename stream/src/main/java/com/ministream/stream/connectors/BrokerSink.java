package com.ministream.stream.connectors;

import com.ministream.client.AdminClient;
import com.ministream.client.Producer;
import com.ministream.stream.runtime.StreamRecord;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Writes a stream to a mini-stream topic, creating the topic if it does not exist yet. Records
 * keep their event time as the broker record's timestamp.
 *
 * Writes are batched by the producer. If any write fails, the next write or the final flush
 * throws, which fails the job instead of losing records quietly. Delivery is at least once for
 * now. Milestone 4 ties flushing to checkpoints.
 */
public final class BrokerSink<T> implements Sink<T> {

    private final String bootstrap;
    private final String topic;
    private final int partitions;
    private final Function<T, String> key;
    private final Function<T, String> value;

    private BrokerSink(Builder<T> b) {
        this.bootstrap = b.bootstrap;
        this.topic = b.topic;
        this.partitions = b.partitions;
        this.key = b.key;
        this.value = b.value;
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    @Override
    public SinkWriter<T> createWriter(int subtask, int parallelism) throws Exception {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            admin.createTopicIfMissing(topic, partitions);
        }
        Producer producer = new Producer(bootstrap);
        AtomicReference<Throwable> error = new AtomicReference<>();

        return new SinkWriter<>() {
            @Override
            public void write(T record, long timestamp) throws IOException {
                check();
                byte[] k = key == null ? null : bytes(key.apply(record));
                byte[] v = bytes(value.apply(record));
                producer.send(topic, k, v, timestamp == StreamRecord.NO_TIMESTAMP ? -1 : timestamp)
                        .whenComplete((offset, e) -> {
                            if (e != null) {
                                error.compareAndSet(null, e);
                            }
                        });
            }

            @Override
            public void flush() throws IOException {
                producer.flush();
                check();
            }

            private void check() throws IOException {
                Throwable e = error.get();
                if (e != null) {
                    throw new IOException("writing to topic " + topic + " failed", e);
                }
            }

            @Override
            public void close() throws IOException {
                producer.close();
            }
        };
    }

    private static byte[] bytes(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }

    public static final class Builder<T> {
        private String bootstrap;
        private String topic;
        private int partitions = 1;
        private Function<T, String> key;
        private Function<T, String> value = String::valueOf;

        public Builder<T> bootstrap(String hostPort) {
            this.bootstrap = hostPort;
            return this;
        }

        public Builder<T> topic(String name) {
            this.topic = name;
            return this;
        }

        /** Partitions to create the topic with if it does not exist. */
        public Builder<T> partitions(int n) {
            this.partitions = n;
            return this;
        }

        /** The record key, which picks the partition. Without one, records are spread round robin. */
        public Builder<T> key(Function<T, String> fn) {
            this.key = fn;
            return this;
        }

        public Builder<T> value(Function<T, String> fn) {
            this.value = fn;
            return this;
        }

        public BrokerSink<T> build() {
            if (bootstrap == null || topic == null) {
                throw new IllegalStateException("bootstrap and topic are required");
            }
            return new BrokerSink<>(this);
        }
    }
}
