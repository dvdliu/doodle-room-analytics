package com.ministream.broker;

import com.ministream.protocol.ErrorCode;
import com.ministream.protocol.MiniStreamException;
import com.ministream.storage.LogConfig;
import com.ministream.storage.PartitionLog;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Owns every partition log on the broker.
 *
 * Each partition lives in its own directory named {@code <topic>-<partition>} under the data
 * directory, which is the same layout Kafka uses. There is no separate metadata file. On startup
 * the topics are rebuilt by listing those directories.
 */
public final class TopicManager implements Closeable {

    private static final System.Logger LOG = System.getLogger(TopicManager.class.getName());
    private static final Pattern VALID_NAME = Pattern.compile("[A-Za-z0-9._-]{1,200}");
    private static final Pattern PARTITION_DIR = Pattern.compile("(.+)-(\\d+)");

    /** Topics whose names start with this are internal and keep their data forever. */
    public static final String INTERNAL_PREFIX = "__";

    private final Path dataDir;
    private final LogConfig defaultConfig;
    private final Runnable onAppend;
    private final ConcurrentHashMap<String, PartitionLog[]> topics = new ConcurrentHashMap<>();

    private TopicManager(Path dataDir, LogConfig defaultConfig, Runnable onAppend) {
        this.dataDir = dataDir;
        this.defaultConfig = defaultConfig;
        this.onAppend = onAppend;
    }

    public static TopicManager open(Path dataDir, LogConfig defaultConfig, Runnable onAppend) throws IOException {
        Files.createDirectories(dataDir);
        TopicManager manager = new TopicManager(dataDir, defaultConfig, onAppend);

        Map<String, Set<Integer>> found = new TreeMap<>();
        try (Stream<Path> dirs = Files.list(dataDir)) {
            dirs.filter(Files::isDirectory).forEach(dir -> {
                Matcher m = PARTITION_DIR.matcher(dir.getFileName().toString());
                if (m.matches()) {
                    found.computeIfAbsent(m.group(1), k -> new TreeSet<>()).add(Integer.parseInt(m.group(2)));
                }
            });
        }
        for (Map.Entry<String, Set<Integer>> e : found.entrySet()) {
            // Partitions are created in order, so count the unbroken run from 0. A gap would
            // only come from a crash partway through creating a topic.
            int count = 0;
            while (e.getValue().contains(count)) {
                count++;
            }
            if (count != e.getValue().size()) {
                LOG.log(System.Logger.Level.WARNING, "topic {0} has gaps in its partition directories, using the first {1}",
                        e.getKey(), count);
            }
            if (count > 0) {
                manager.topics.put(e.getKey(), manager.openPartitions(e.getKey(), count));
            }
        }
        return manager;
    }

    private PartitionLog[] openPartitions(String topic, int count) throws IOException {
        LogConfig config = topic.startsWith(INTERNAL_PREFIX) ? defaultConfig.withoutRetention() : defaultConfig;
        PartitionLog[] logs = new PartitionLog[count];
        for (int p = 0; p < count; p++) {
            logs[p] = PartitionLog.open(dataDir.resolve(topic + "-" + p), config, onAppend);
        }
        return logs;
    }

    /** Creates a topic. User topics cannot use the internal prefix. */
    public void createTopic(String name, int partitions) throws IOException {
        createTopic(name, partitions, false);
    }

    synchronized void createTopic(String name, int partitions, boolean internal) throws IOException {
        if (name == null || !VALID_NAME.matcher(name).matches()) {
            throw new MiniStreamException(ErrorCode.INVALID_TOPIC, "topic names use letters, digits, '.', '_' and '-'");
        }
        if (!internal && name.startsWith(INTERNAL_PREFIX)) {
            throw new MiniStreamException(ErrorCode.INVALID_TOPIC, "names starting with __ are reserved");
        }
        if (partitions < 1 || partitions > 1024) {
            throw new MiniStreamException(ErrorCode.INVALID_REQUEST, "partition count must be between 1 and 1024");
        }
        if (topics.containsKey(name)) {
            throw new MiniStreamException(ErrorCode.TOPIC_ALREADY_EXISTS, name);
        }
        topics.put(name, openPartitions(name, partitions));
    }

    /** The log for a partition, or null if the topic or partition does not exist. */
    public PartitionLog partition(String topic, int partition) {
        PartitionLog[] logs = topic == null ? null : topics.get(topic);
        if (logs == null || partition < 0 || partition >= logs.length) {
            return null;
        }
        return logs[partition];
    }

    /** Number of partitions, or -1 if the topic does not exist. */
    public int partitionCount(String topic) {
        PartitionLog[] logs = topic == null ? null : topics.get(topic);
        return logs == null ? -1 : logs.length;
    }

    public Map<String, Integer> listTopics() {
        Map<String, Integer> out = new HashMap<>();
        topics.forEach((name, logs) -> out.put(name, logs.length));
        return out;
    }

    public void flushAll() throws IOException {
        for (PartitionLog[] logs : topics.values()) {
            for (PartitionLog log : logs) {
                log.flush();
            }
        }
    }

    public int enforceRetention(long nowMs) throws IOException {
        int deleted = 0;
        for (PartitionLog[] logs : topics.values()) {
            for (PartitionLog log : logs) {
                deleted += log.enforceRetention(nowMs);
            }
        }
        return deleted;
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (PartitionLog[] logs : topics.values()) {
            for (PartitionLog log : logs) {
                try {
                    log.close();
                } catch (IOException e) {
                    if (first == null) {
                        first = e;
                    }
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
