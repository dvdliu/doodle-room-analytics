package com.ministream.stream.connectors;

import com.ministream.client.AdminClient;
import com.ministream.client.Consumer;
import com.ministream.client.ConsumerRecord;
import com.ministream.client.TopicPartition;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads a mini-stream topic. Each partition is a split, so each gets its own watermark, and the
 * partitions are dealt out to the source subtasks round robin. A topic with 4 partitions can be
 * read by at most 4 subtasks.
 *
 * <pre>
 * BrokerSource.&lt;String&gt;builder()
 *     .bootstrap("localhost:9092").topic("raw-events")
 *     .deserializer(ConsumerRecord::valueString)
 *     .startingFrom(BrokerSource.StartingOffsets.EARLIEST)
 *     .build();
 * </pre>
 *
 * A bounded source notes each partition's end offset when it starts and finishes once it has read
 * up to there, which is handy for tests and backfills. Otherwise it reads forever.
 */
public final class BrokerSource<T> implements Source<T> {

    public enum StartingOffsets { EARLIEST, LATEST }

    /** Turns a broker record into the stream's type. */
    @FunctionalInterface
    public interface RecordDeserializer<T> {
        T deserialize(ConsumerRecord record) throws Exception;
    }

    private final String bootstrap;
    private final String topic;
    private final RecordDeserializer<T> deserializer;
    private final StartingOffsets startingOffsets;
    private final boolean bounded;

    private BrokerSource(Builder<T> b) {
        this.bootstrap = b.bootstrap;
        this.topic = b.topic;
        this.deserializer = b.deserializer;
        this.startingOffsets = b.startingOffsets;
        this.bounded = b.bounded;
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    @Override
    public int maxParallelism() throws IOException {
        return partitionCount();
    }

    private int partitionCount() throws IOException {
        try (AdminClient admin = new AdminClient(bootstrap)) {
            Integer n = admin.listTopics().get(topic);
            if (n == null) {
                throw new IllegalStateException("topic " + topic + " does not exist");
            }
            return n;
        }
    }

    @Override
    public SourceReader<T> createReader(int subtask, int parallelism) throws Exception {
        int partitions = partitionCount();
        List<TopicPartition> mine = new ArrayList<>();
        for (int p = subtask; p < partitions; p += parallelism) {
            mine.add(new TopicPartition(topic, p));
        }
        Consumer.ResetPolicy reset = startingOffsets == StartingOffsets.EARLIEST
                ? Consumer.ResetPolicy.EARLIEST : Consumer.ResetPolicy.LATEST;
        Consumer consumer = new Consumer(bootstrap, new Consumer.Config(null, reset, 1024 * 1024));
        consumer.assign(mine);
        Map<TopicPartition, Long> endOffsets = new HashMap<>();
        if (bounded) {
            for (TopicPartition tp : mine) {
                endOffsets.put(tp, consumer.endOffset(tp));
            }
        }

        return new SourceReader<>() {
            @Override
            public List<String> splits() {
                List<String> names = new ArrayList<>();
                for (TopicPartition tp : mine) {
                    names.add(tp.toString());
                }
                return names;
            }

            /** The next offset to read in each partition. */
            @Override
            public java.io.Serializable snapshotState() throws IOException {
                HashMap<Integer, Long> offsets = new HashMap<>();
                for (TopicPartition tp : mine) {
                    offsets.put(tp.partition(), consumer.position(tp));
                }
                return offsets;
            }

            @Override
            @SuppressWarnings("unchecked")
            public void restoreState(java.io.Serializable state) {
                ((Map<Integer, Long>) state).forEach((partition, offset) -> consumer.seek(new TopicPartition(topic, partition), offset));
            }

            @Override
            public boolean pollNext(ReaderOutput<T> output, long maxWaitMs) throws Exception {
                if (mine.isEmpty() || (bounded && reachedEnd())) {
                    if (!bounded) {
                        Thread.sleep(maxWaitMs);
                    }
                    return !bounded;
                }
                for (ConsumerRecord r : consumer.poll(Duration.ofMillis(maxWaitMs))) {
                    output.collect(deserializer.deserialize(r), r.topic() + "-" + r.partition());
                }
                return !(bounded && reachedEnd());
            }

            private boolean reachedEnd() throws IOException {
                for (TopicPartition tp : mine) {
                    if (consumer.position(tp) < endOffsets.get(tp)) {
                        return false;
                    }
                }
                return true;
            }

            @Override
            public void close() throws IOException {
                consumer.close();
            }
        };
    }

    public static final class Builder<T> {
        private String bootstrap;
        private String topic;
        private RecordDeserializer<T> deserializer;
        private StartingOffsets startingOffsets = StartingOffsets.EARLIEST;
        private boolean bounded;

        public Builder<T> bootstrap(String hostPort) {
            this.bootstrap = hostPort;
            return this;
        }

        public Builder<T> topic(String name) {
            this.topic = name;
            return this;
        }

        public Builder<T> deserializer(RecordDeserializer<T> fn) {
            this.deserializer = fn;
            return this;
        }

        public Builder<T> startingFrom(StartingOffsets offsets) {
            this.startingOffsets = offsets;
            return this;
        }

        /** Stop once everything that was in the topic at startup has been read. */
        public Builder<T> bounded() {
            this.bounded = true;
            return this;
        }

        public BrokerSource<T> build() {
            if (bootstrap == null || topic == null || deserializer == null) {
                throw new IllegalStateException("bootstrap, topic, and deserializer are required");
            }
            return new BrokerSource<>(this);
        }
    }
}
