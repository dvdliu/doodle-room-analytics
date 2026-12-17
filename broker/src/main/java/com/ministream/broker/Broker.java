package com.ministream.broker;

import com.ministream.protocol.ApiKey;
import com.ministream.protocol.ErrorCode;
import com.ministream.protocol.MiniStreamException;
import com.ministream.protocol.Wire;
import com.ministream.storage.LogRecord;
import com.ministream.storage.NewRecord;
import com.ministream.storage.OffsetOutOfRangeException;
import com.ministream.storage.PartitionLog;

import java.io.Closeable;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The broker's request handling, separate from networking so tests can call it directly.
 *
 * {@link #handle} takes one request payload and returns one response payload. Every response
 * starts with the correlation id and an error code, and the rest of the body is only there when
 * the error code is zero. See DESIGN.md for each request and response layout.
 */
public final class Broker implements Closeable {

    private static final System.Logger LOG = System.getLogger(Broker.class.getName());

    static final long EARLIEST = -2;
    static final long LATEST = -1;

    private final BrokerConfig config;
    private final AppendNotifier notifier = new AppendNotifier();
    private final TopicManager topics;
    private final OffsetStore offsets;
    private final ScheduledExecutorService background;
    private volatile boolean closed;

    private Broker(BrokerConfig config) throws IOException {
        this.config = config;
        this.topics = TopicManager.open(config.dataDir(), config.log(), notifier::signal);
        this.offsets = OffsetStore.load(topics);
        this.background = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "broker-background");
            t.setDaemon(true);
            return t;
        });
        background.scheduleWithFixedDelay(this::flushQuietly,
                config.flushIntervalMs(), config.flushIntervalMs(), TimeUnit.MILLISECONDS);
        background.scheduleWithFixedDelay(this::retentionQuietly,
                config.retentionCheckIntervalMs(), config.retentionCheckIntervalMs(), TimeUnit.MILLISECONDS);
    }

    public static Broker open(BrokerConfig config) throws IOException {
        return new Broker(config);
    }

    public TopicManager topics() {
        return topics;
    }

    public BrokerConfig config() {
        return config;
    }

    /** Handles one request and returns the response payload. Never throws for a bad request. */
    public byte[] handle(ByteBuffer request) {
        int correlationId = 0;
        try {
            short apiId = request.getShort();
            correlationId = request.getInt();
            ApiKey api = ApiKey.fromId(apiId);
            if (api == null) {
                return error(correlationId, ErrorCode.INVALID_REQUEST);
            }
            int corr = correlationId;
            return switch (api) {
                case CREATE_TOPIC -> createTopic(corr, request);
                case METADATA -> metadata(corr, request);
                case PRODUCE -> produce(corr, request);
                case FETCH -> fetch(corr, request);
                case LIST_OFFSETS -> listOffsets(corr, request);
                case COMMIT_OFFSET -> commitOffset(corr, request);
                case FETCH_OFFSET -> fetchOffset(corr, request);
            };
        } catch (MiniStreamException e) {
            return error(correlationId, e.code());
        } catch (BufferUnderflowException | IllegalArgumentException e) {
            return error(correlationId, ErrorCode.INVALID_REQUEST);
        } catch (OffsetOutOfRangeException e) {
            return error(correlationId, ErrorCode.OFFSET_OUT_OF_RANGE);
        } catch (IOException e) {
            LOG.log(System.Logger.Level.ERROR, "storage error", e);
            return error(correlationId, ErrorCode.STORAGE_ERROR);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return error(correlationId, ErrorCode.UNKNOWN);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.ERROR, "unexpected error", e);
            return error(correlationId, ErrorCode.UNKNOWN);
        }
    }

    private byte[] createTopic(int corr, ByteBuffer req) throws IOException {
        String topic = Wire.readString(req);
        int partitions = req.getInt();
        topics.createTopic(topic, partitions);
        LOG.log(System.Logger.Level.INFO, "created topic {0} with {1} partitions", topic, partitions);
        return ok(corr, out -> { });
    }

    private byte[] metadata(int corr, ByteBuffer req) {
        int count = req.getInt();
        List<String> wanted = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            wanted.add(Wire.readString(req));
        }
        if (wanted.isEmpty()) {
            wanted.addAll(topics.listTopics().keySet());
        }
        return ok(corr, out -> {
            out.writeInt(wanted.size());
            for (String name : wanted) {
                int partitions = topics.partitionCount(name);
                Wire.writeString(out, name);
                out.writeShort(partitions < 0 ? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code : ErrorCode.NONE.code);
                out.writeInt(Math.max(partitions, 0));
            }
        });
    }

    private byte[] produce(int corr, ByteBuffer req) throws IOException {
        String topic = Wire.readString(req);
        int partition = req.getInt();
        int count = req.getInt();
        if (count <= 0) {
            throw new IllegalArgumentException("empty produce request");
        }
        List<NewRecord> batch = new ArrayList<>(Math.min(count, 10_000));
        for (int i = 0; i < count; i++) {
            long timestamp = req.getLong();
            byte[] key = Wire.readBytes(req);
            byte[] value = Wire.readBytes(req);
            batch.add(new NewRecord(timestamp, key, value));
        }
        long baseOffset = requirePartition(topic, partition).append(batch);
        return ok(corr, out -> out.writeLong(baseOffset));
    }

    private record FetchTarget(String topic, int partition, long offset) {
    }

    private record FetchResult(FetchTarget target, ErrorCode error, long logStart, long logEnd, List<LogRecord> records) {
    }

    /**
     * Reads every requested partition. If nothing came back and maxWaitMs is above zero, waits
     * for an append anywhere on the broker and tries again until the wait runs out.
     */
    private byte[] fetch(int corr, ByteBuffer req) throws InterruptedException {
        int maxWaitMs = req.getInt();
        int maxBytes = req.getInt();
        int count = req.getInt();
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be positive");
        }
        List<FetchTarget> targets = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            targets.add(new FetchTarget(Wire.readString(req), req.getInt(), req.getLong()));
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0, maxWaitMs));
        List<FetchResult> results;
        while (true) {
            long seen = notifier.version();
            results = readAll(targets, maxBytes);
            boolean anyData = results.stream().anyMatch(r -> !r.records().isEmpty() || r.error() != ErrorCode.NONE);
            if (anyData || closed || !notifier.awaitChange(seen, deadline)) {
                break;
            }
        }

        List<FetchResult> finalResults = results;
        return ok(corr, out -> {
            out.writeInt(finalResults.size());
            for (FetchResult r : finalResults) {
                Wire.writeString(out, r.target().topic());
                out.writeInt(r.target().partition());
                out.writeShort(r.error().code);
                out.writeLong(r.logStart());
                out.writeLong(r.logEnd());
                out.writeInt(r.records().size());
                for (LogRecord rec : r.records()) {
                    out.writeLong(rec.offset());
                    out.writeLong(rec.timestamp());
                    Wire.writeBytes(out, rec.key());
                    Wire.writeBytes(out, rec.value());
                }
            }
        });
    }

    private List<FetchResult> readAll(List<FetchTarget> targets, int maxBytes) {
        List<FetchResult> results = new ArrayList<>(targets.size());
        int budget = maxBytes;
        for (FetchTarget t : targets) {
            PartitionLog log = topics.partition(t.topic(), t.partition());
            if (log == null) {
                results.add(new FetchResult(t, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, -1, -1, List.of()));
                continue;
            }
            long start = log.logStartOffset();
            long end = log.logEndOffset();
            if (budget <= 0) {
                results.add(new FetchResult(t, ErrorCode.NONE, start, end, List.of()));
                continue;
            }
            try {
                List<LogRecord> records = log.read(t.offset(), budget);
                for (LogRecord r : records) {
                    budget -= r.sizeInBytes();
                }
                results.add(new FetchResult(t, ErrorCode.NONE, start, end, records));
            } catch (OffsetOutOfRangeException e) {
                results.add(new FetchResult(t, ErrorCode.OFFSET_OUT_OF_RANGE, start, end, List.of()));
            } catch (IOException e) {
                LOG.log(System.Logger.Level.ERROR, "read failed for " + t, e);
                results.add(new FetchResult(t, ErrorCode.STORAGE_ERROR, start, end, List.of()));
            }
        }
        return results;
    }

    private byte[] listOffsets(int corr, ByteBuffer req) {
        PartitionLog log = requirePartition(Wire.readString(req), req.getInt());
        long which = req.getLong();
        long offset;
        if (which == EARLIEST) {
            offset = log.logStartOffset();
        } else if (which == LATEST) {
            offset = log.logEndOffset();
        } else {
            throw new IllegalArgumentException("unknown offset spec " + which);
        }
        return ok(corr, out -> out.writeLong(offset));
    }

    private byte[] commitOffset(int corr, ByteBuffer req) throws IOException {
        String group = Wire.readString(req);
        String topic = Wire.readString(req);
        int partition = req.getInt();
        long offset = req.getLong();
        if (group == null || group.isEmpty() || offset < 0) {
            throw new IllegalArgumentException("commit needs a group and a non-negative offset");
        }
        requirePartition(topic, partition);
        offsets.commit(group, topic, partition, offset);
        return ok(corr, out -> { });
    }

    private byte[] fetchOffset(int corr, ByteBuffer req) {
        String group = Wire.readString(req);
        String topic = Wire.readString(req);
        int partition = req.getInt();
        requirePartition(topic, partition);
        long offset = offsets.fetch(group, topic, partition);
        return ok(corr, out -> out.writeLong(offset));
    }

    private PartitionLog requirePartition(String topic, int partition) {
        PartitionLog log = topics.partition(topic, partition);
        if (log == null) {
            throw new MiniStreamException(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, topic + "-" + partition);
        }
        return log;
    }

    private static byte[] ok(int corr, Wire.Writer body) {
        return Wire.build(out -> {
            out.writeInt(corr);
            out.writeShort(ErrorCode.NONE.code);
            body.write(out);
        });
    }

    private static byte[] error(int corr, ErrorCode code) {
        return Wire.build(out -> {
            out.writeInt(corr);
            out.writeShort(code.code);
        });
    }

    private void flushQuietly() {
        try {
            topics.flushAll();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.ERROR, "flush failed", e);
        }
    }

    private void retentionQuietly() {
        try {
            int deleted = topics.enforceRetention(System.currentTimeMillis());
            if (deleted > 0) {
                LOG.log(System.Logger.Level.INFO, "retention deleted {0} segments", deleted);
            }
        } catch (IOException e) {
            LOG.log(System.Logger.Level.ERROR, "retention failed", e);
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        notifier.signal();
        background.shutdown();
        try {
            background.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        topics.close();
    }
}
