package com.ministream.stream.runtime;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Starts checkpoints and collects the subtasks' acknowledgements.
 *
 * Every interval it asks each source subtask to inject a barrier. Each subtask sends back its
 * state once the barrier has passed through it. When every subtask of the running attempt has
 * answered, the checkpoint is written to storage and becomes the one to restore from. Only one
 * checkpoint is in flight at a time, and one that takes longer than the timeout is abandoned.
 *
 * Checkpoints stop once any subtask has finished, since a finished source can no longer inject
 * barriers. That only happens to bounded jobs near their end.
 */
final class CheckpointCoordinator {

    private static final System.Logger LOG = System.getLogger(CheckpointCoordinator.class.getName());

    private record Pending(long id, int expected, long startedAt, Map<String, byte[]> states) {
    }

    private final CheckpointStorage storage;
    private final long intervalMs;
    private final long timeoutMs;
    private final ScheduledExecutorService timer;
    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong aborted = new AtomicLong();

    private Attempt attempt;
    private Pending pending;
    private long nextId;
    private volatile long lastCompletedId;

    CheckpointCoordinator(CheckpointStorage storage, long intervalMs, long timeoutMs, long restoredId) throws IOException {
        this.storage = storage;
        this.intervalMs = intervalMs;
        this.timeoutMs = timeoutMs;
        this.nextId = storage.latestId() + 1;
        this.lastCompletedId = restoredId;
        this.timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "checkpoint-coordinator");
            t.setDaemon(true);
            return t;
        });
    }

    void start() {
        timer.scheduleWithFixedDelay(this::tick, intervalMs, Math.min(intervalMs, 100), TimeUnit.MILLISECONDS);
    }

    synchronized void attach(Attempt a) {
        attempt = a;
        pending = null;
    }

    synchronized void detach() {
        attempt = null;
        pending = null;
    }

    private long lastTriggerAt;

    private synchronized void tick() {
        long now = System.currentTimeMillis();
        if (attempt == null || !attempt.allRunning()) {
            return;
        }
        if (pending != null) {
            if (now - pending.startedAt() > timeoutMs) {
                LOG.log(System.Logger.Level.WARNING, "checkpoint {0} timed out and was abandoned", pending.id());
                aborted.incrementAndGet();
                pending = null;
            }
            return;
        }
        if (now - lastTriggerAt < intervalMs) {
            return;
        }
        lastTriggerAt = now;
        pending = new Pending(nextId++, attempt.taskCount(), now, new HashMap<>());
        attempt.triggerSources(pending.id());
    }

    /** Called from a subtask's thread with its serialized state, after the barrier passed through it. */
    synchronized void acknowledge(Attempt from, long id, String taskKey, byte[] state) {
        if (from != attempt || pending == null || pending.id() != id) {
            return; // from an earlier attempt or an abandoned checkpoint
        }
        pending.states().put(taskKey, state);
        if (pending.states().size() == pending.expected()) {
            try {
                storage.write(id, pending.states());
                lastCompletedId = id;
                completed.incrementAndGet();
                LOG.log(System.Logger.Level.DEBUG, "checkpoint {0} completed in {1} ms", id,
                        System.currentTimeMillis() - pending.startedAt());
            } catch (IOException e) {
                LOG.log(System.Logger.Level.ERROR, "could not write checkpoint " + id, e);
                aborted.incrementAndGet();
            }
            pending = null;
        }
    }

    /** The state to restore after a failure, or null if this run has no completed checkpoint yet. */
    Map<String, byte[]> latestForRestore() throws IOException {
        long id = lastCompletedId;
        return id > 0 ? storage.read(id) : null;
    }

    long lastCompletedId() {
        return lastCompletedId;
    }

    long completedCount() {
        return completed.get();
    }

    long abortedCount() {
        return aborted.get();
    }

    void shutdown() {
        timer.shutdownNow();
        try {
            storage.close();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "could not release the checkpoint directory", e);
        }
    }
}
