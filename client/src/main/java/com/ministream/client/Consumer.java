package com.ministream.client;

import com.ministream.protocol.ApiKey;
import com.ministream.protocol.ErrorCode;
import com.ministream.protocol.MiniStreamException;
import com.ministream.protocol.Wire;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads records from a set of partitions.
 *
 * A consumer is given its partitions directly with {@link #assign} or {@link #subscribe}. There
 * is no group rebalancing yet. When a group id is set, the consumer starts each partition from
 * the group's committed offset and {@link #commitSync} saves its progress. Without a committed
 * offset it starts from the earliest or latest offset depending on the reset policy.
 *
 * Not thread safe. Use one consumer per thread.
 */
public final class Consumer implements Closeable {

    public enum ResetPolicy { EARLIEST, LATEST }

    /**
     * @param groupId  consumer group for committed offsets, or null to not use one
     * @param reset    where to start when there is no committed offset or it is out of range
     * @param maxBytes rough cap on the bytes returned by one poll
     */
    public record Config(String groupId, ResetPolicy reset, int maxBytes) {
        public static Config of(String groupId) {
            return new Config(groupId, ResetPolicy.EARLIEST, 1024 * 1024);
        }
    }

    private static final long EARLIEST = -2;
    private static final long LATEST = -1;

    private final BrokerConnection conn;
    private final Config config;
    /** Next offset to read for each assigned partition. Null means not looked up yet. */
    private final Map<TopicPartition, Long> positions = new LinkedHashMap<>();

    public Consumer(String bootstrap, Config config) throws IOException {
        this.conn = BrokerConnection.connect(bootstrap);
        this.config = config;
    }

    /** Assigns every partition of the topic. */
    public void subscribe(String topic) throws IOException {
        int partitions = conn.metadata(topic).get(topic);
        List<TopicPartition> tps = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            tps.add(new TopicPartition(topic, p));
        }
        assign(tps);
    }

    public void assign(Collection<TopicPartition> partitions) {
        positions.clear();
        for (TopicPartition tp : partitions) {
            positions.put(tp, null);
        }
    }

    public List<TopicPartition> assignment() {
        return new ArrayList<>(positions.keySet());
    }

    /**
     * Returns the next records, waiting up to timeout for at least one to arrive. The wait
     * happens on the broker, so an idle consumer does not keep sending requests.
     */
    public List<ConsumerRecord> poll(Duration timeout) throws IOException {
        if (positions.isEmpty()) {
            return List.of();
        }
        for (TopicPartition tp : positions.keySet()) {
            if (positions.get(tp) == null) {
                positions.put(tp, startingOffset(tp));
            }
        }
        List<Map.Entry<TopicPartition, Long>> targets = new ArrayList<>(positions.entrySet());
        ByteBuffer r = conn.requestWithRetry(ApiKey.FETCH, Wire.build(o -> {
            o.writeInt((int) Math.min(Integer.MAX_VALUE, timeout.toMillis()));
            o.writeInt(config.maxBytes());
            o.writeInt(targets.size());
            for (Map.Entry<TopicPartition, Long> t : targets) {
                Wire.writeString(o, t.getKey().topic());
                o.writeInt(t.getKey().partition());
                o.writeLong(t.getValue());
            }
        }));

        List<ConsumerRecord> out = new ArrayList<>();
        int count = r.getInt();
        for (int i = 0; i < count; i++) {
            TopicPartition tp = new TopicPartition(Wire.readString(r), r.getInt());
            ErrorCode error = ErrorCode.fromCode(r.getShort());
            long logStart = r.getLong();
            long logEnd = r.getLong();
            int records = r.getInt();
            for (int j = 0; j < records; j++) {
                long offset = r.getLong();
                long timestamp = r.getLong();
                byte[] key = Wire.readBytes(r);
                byte[] value = Wire.readBytes(r);
                out.add(new ConsumerRecord(tp.topic(), tp.partition(), offset, timestamp, key, value));
                positions.put(tp, offset + 1);
            }
            if (error == ErrorCode.OFFSET_OUT_OF_RANGE) {
                // Our position was deleted by retention or is past the end. Jump per the reset policy.
                positions.put(tp, config.reset() == ResetPolicy.EARLIEST ? logStart : logEnd);
            } else if (error != ErrorCode.NONE) {
                throw new MiniStreamException(error, "fetch from " + tp);
            }
        }
        return out;
    }

    private long startingOffset(TopicPartition tp) throws IOException {
        if (config.groupId() != null) {
            long committed = committed(tp);
            if (committed >= 0) {
                return committed;
            }
        }
        return conn.listOffset(tp, config.reset() == ResetPolicy.EARLIEST ? EARLIEST : LATEST);
    }

    /** The first offset still stored in a partition. */
    public long beginningOffset(TopicPartition tp) throws IOException {
        return conn.listOffset(tp, EARLIEST);
    }

    /** The offset the next record appended to a partition will get, so everything before it exists now. */
    public long endOffset(TopicPartition tp) throws IOException {
        return conn.listOffset(tp, LATEST);
    }

    /** The group's committed offset for a partition, or -1 if there is none. */
    public long committed(TopicPartition tp) throws IOException {
        requireGroup();
        return conn.requestWithRetry(ApiKey.FETCH_OFFSET, Wire.build(o -> {
            Wire.writeString(o, config.groupId());
            Wire.writeString(o, tp.topic());
            o.writeInt(tp.partition());
        })).getLong();
    }

    /** Saves the current position of every partition for this group. */
    public void commitSync() throws IOException {
        requireGroup();
        for (Map.Entry<TopicPartition, Long> e : positions.entrySet()) {
            if (e.getValue() == null) {
                continue;
            }
            conn.requestWithRetry(ApiKey.COMMIT_OFFSET, Wire.build(o -> {
                Wire.writeString(o, config.groupId());
                Wire.writeString(o, e.getKey().topic());
                o.writeInt(e.getKey().partition());
                o.writeLong(e.getValue());
            }));
        }
    }

    public void seek(TopicPartition tp, long offset) {
        if (!positions.containsKey(tp)) {
            throw new IllegalArgumentException(tp + " is not assigned");
        }
        positions.put(tp, offset);
    }

    /** The next offset this consumer will read, looking it up first if needed. */
    public long position(TopicPartition tp) throws IOException {
        if (!positions.containsKey(tp)) {
            throw new IllegalArgumentException(tp + " is not assigned");
        }
        Long p = positions.get(tp);
        if (p == null) {
            p = startingOffset(tp);
            positions.put(tp, p);
        }
        return p;
    }

    private void requireGroup() {
        if (config.groupId() == null) {
            throw new IllegalStateException("this consumer has no group id");
        }
    }

    @Override
    public void close() throws IOException {
        conn.close();
    }
}
