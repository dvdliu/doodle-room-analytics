package com.ministream.client;

import com.ministream.protocol.ApiKey;
import com.ministream.protocol.Wire;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Sends records to the broker in batches.
 *
 * {@link #send} only adds the record to a per-partition batch and returns a future for its
 * offset. A background thread sends a batch once it reaches batchSize records or once the
 * oldest waiting record has waited lingerMs. That trades a few milliseconds of latency for far
 * fewer round trips, which is the same trade Kafka's producer makes.
 *
 * Records with the same key always go to the same partition, so they stay in order. Records
 * with no key are spread across partitions round robin.
 */
public final class Producer implements Closeable {

    public record Config(int batchSize, long lingerMs) {
        public static Config defaults() {
            return new Config(500, 5);
        }
    }

    private record Pending(long timestamp, byte[] key, byte[] value, CompletableFuture<Long> future) {
    }

    private final BrokerConnection conn;
    private final Config config;
    private final Map<String, Integer> partitionCounts = new ConcurrentHashMap<>();
    private final AtomicInteger roundRobin = new AtomicInteger();
    private final Set<CompletableFuture<Long>> unfinished = ConcurrentHashMap.newKeySet();

    private final Object lock = new Object();
    private final Map<TopicPartition, List<Pending>> batches = new LinkedHashMap<>();
    private long oldestPendingNanos;
    private boolean flushRequested;
    private boolean closed;
    private final Thread sender;

    public Producer(String bootstrap) throws IOException {
        this(bootstrap, Config.defaults());
    }

    public Producer(String bootstrap, Config config) throws IOException {
        this.conn = BrokerConnection.connect(bootstrap);
        this.config = config;
        this.sender = new Thread(this::senderLoop, "producer-sender");
        this.sender.setDaemon(true);
        this.sender.start();
    }

    public CompletableFuture<Long> send(String topic, String key, String value) {
        return send(topic, utf8(key), utf8(value), -1);
    }

    /** Queues a record. A negative timestamp means the broker stamps it on arrival. */
    public CompletableFuture<Long> send(String topic, byte[] key, byte[] value, long timestamp) {
        return send(new TopicPartition(topic, partitionFor(topic, key)), key, value, timestamp);
    }

    public CompletableFuture<Long> send(TopicPartition tp, byte[] key, byte[] value, long timestamp) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        unfinished.add(future);
        future.whenComplete((offset, error) -> unfinished.remove(future));
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("producer is closed");
            }
            boolean wasEmpty = batches.isEmpty();
            if (wasEmpty) {
                oldestPendingNanos = System.nanoTime();
            }
            List<Pending> batch = batches.computeIfAbsent(tp, k -> new ArrayList<>());
            batch.add(new Pending(timestamp, key, value, future));
            // Wake the sender for the first record so it starts the linger timer, and again
            // when a batch fills up so it does not wait out the rest of the linger.
            if (wasEmpty || batch.size() >= config.batchSize()) {
                lock.notifyAll();
            }
        }
        return future;
    }

    /** Sends everything queued so far and waits for it. Failures show up on each record's future. */
    public void flush() {
        List<CompletableFuture<Long>> waiting = new ArrayList<>(unfinished);
        synchronized (lock) {
            flushRequested = true;
            lock.notifyAll();
        }
        CompletableFuture.allOf(waiting.toArray(new CompletableFuture[0]))
                .exceptionally(e -> null)
                .join();
    }

    int partitionFor(String topic, byte[] key) {
        int partitions = partitionCounts.computeIfAbsent(topic, t -> {
            try {
                return conn.metadata(t).get(t);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        if (key == null) {
            return Math.floorMod(roundRobin.getAndIncrement(), partitions);
        }
        return Math.floorMod(Arrays.hashCode(key), partitions);
    }

    private void senderLoop() {
        while (true) {
            Map<TopicPartition, List<Pending>> ready;
            synchronized (lock) {
                try {
                    if (batches.isEmpty()) {
                        flushRequested = false;
                        if (closed) {
                            return;
                        }
                        lock.wait();
                        continue;
                    }
                    boolean full = batches.values().stream().anyMatch(b -> b.size() >= config.batchSize());
                    long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - oldestPendingNanos);
                    if (!full && !flushRequested && !closed && waitedMs < config.lingerMs()) {
                        lock.wait(Math.max(1, config.lingerMs() - waitedMs));
                        continue;
                    }
                } catch (InterruptedException e) {
                    return;
                }
                ready = new LinkedHashMap<>(batches);
                batches.clear();
                flushRequested = false;
            }
            for (Map.Entry<TopicPartition, List<Pending>> e : ready.entrySet()) {
                List<Pending> all = e.getValue();
                for (int i = 0; i < all.size(); i += config.batchSize()) {
                    sendBatch(e.getKey(), all.subList(i, Math.min(all.size(), i + config.batchSize())));
                }
            }
        }
    }

    private void sendBatch(TopicPartition tp, List<Pending> batch) {
        try {
            ByteBuffer r = conn.request(ApiKey.PRODUCE, Wire.build(o -> {
                Wire.writeString(o, tp.topic());
                o.writeInt(tp.partition());
                o.writeInt(batch.size());
                for (Pending p : batch) {
                    o.writeLong(p.timestamp());
                    Wire.writeBytes(o, p.key());
                    Wire.writeBytes(o, p.value());
                }
            }));
            long base = r.getLong();
            for (int i = 0; i < batch.size(); i++) {
                batch.get(i).future().complete(base + i);
            }
        } catch (IOException | RuntimeException e) {
            for (Pending p : batch) {
                p.future().completeExceptionally(e);
            }
        }
    }

    /** Sends whatever is queued, then closes the connection. */
    @Override
    public void close() throws IOException {
        synchronized (lock) {
            closed = true;
            lock.notifyAll();
        }
        try {
            sender.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        conn.close();
    }

    private static byte[] utf8(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }
}
