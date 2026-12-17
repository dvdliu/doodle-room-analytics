package com.ministream.broker;

import com.ministream.protocol.Wire;
import com.ministream.storage.LogRecord;
import com.ministream.storage.NewRecord;
import com.ministream.storage.PartitionLog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Committed consumer group offsets.
 *
 * Commits are appended to the internal {@code __consumer_offsets} topic and also kept in a map
 * for fast lookups. On startup the topic is replayed from the start and the last commit for each
 * key wins. Kafka stores offsets the same way, so the broker's own log is its database.
 */
public final class OffsetStore {

    public static final String TOPIC = "__consumer_offsets";

    private record Key(String group, String topic, int partition) {
    }

    private final PartitionLog log;
    private final ConcurrentHashMap<Key, Long> offsets = new ConcurrentHashMap<>();

    private OffsetStore(PartitionLog log) {
        this.log = log;
    }

    public static OffsetStore load(TopicManager topics) throws IOException {
        if (topics.partitionCount(TOPIC) < 0) {
            topics.createTopic(TOPIC, 1, true);
        }
        OffsetStore store = new OffsetStore(topics.partition(TOPIC, 0));
        store.replay();
        return store;
    }

    private void replay() throws IOException {
        long offset = log.logStartOffset();
        long end = log.logEndOffset();
        while (offset < end) {
            List<LogRecord> batch = log.read(offset, 1024 * 1024);
            if (batch.isEmpty()) {
                break;
            }
            for (LogRecord r : batch) {
                Key key = decodeKey(r.key());
                long committed = ByteBuffer.wrap(r.value()).getLong();
                offsets.put(key, committed);
            }
            offset = batch.get(batch.size() - 1).offset() + 1;
        }
    }

    /**
     * Saves a commit. Synchronized so the log and the map always agree on the last write for a
     * key, even when two connections commit for the same group at once.
     */
    public synchronized void commit(String group, String topic, int partition, long offset) throws IOException {
        Key key = new Key(group, topic, partition);
        byte[] value = ByteBuffer.allocate(8).putLong(offset).array();
        log.append(List.of(new NewRecord(-1, encodeKey(key), value)));
        offsets.put(key, offset);
    }

    /** The committed offset, or -1 if the group has never committed for this partition. */
    public long fetch(String group, String topic, int partition) {
        return offsets.getOrDefault(new Key(group, topic, partition), -1L);
    }

    private static byte[] encodeKey(Key key) {
        return Wire.build(out -> {
            Wire.writeString(out, key.group());
            Wire.writeString(out, key.topic());
            out.writeInt(key.partition());
        });
    }

    private static Key decodeKey(byte[] bytes) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        try {
            return new Key(Wire.readString(buf), Wire.readString(buf), buf.getInt());
        } catch (RuntimeException e) {
            throw new IOException("corrupt key in " + TOPIC, e);
        }
    }
}
