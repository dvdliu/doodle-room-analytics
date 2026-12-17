package com.ministream.stream.runtime;

import com.ministream.stream.JobExecutionException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * A running job. A supervisor thread runs one attempt at a time. If a subtask fails and restarts
 * are left, it waits the restart delay and starts a new attempt from the latest checkpoint.
 * Otherwise the job ends, and waiting on it throws the first error.
 */
public final class JobHandle {

    private static final System.Logger LOG = System.getLogger(JobHandle.class.getName());

    private final String name;
    private final JobConfig config;
    private final Function<Map<String, byte[]>, List<Task>> planner;
    private final CheckpointCoordinator coordinator;
    private final Thread supervisor;
    private final AtomicInteger restarts = new AtomicInteger();
    private volatile Attempt current;
    private volatile boolean cancelled;
    private volatile Throwable failure;
    private volatile String failedTask;
    private volatile long restoredFrom;
    private final java.util.concurrent.CountDownLatch firstAttemptStarted = new java.util.concurrent.CountDownLatch(1);

    JobHandle(String name, JobConfig config, Function<Map<String, byte[]>, List<Task>> planner,
              CheckpointCoordinator coordinator, Map<String, byte[]> initialState, long initialCheckpointId) {
        this.name = name;
        this.config = config;
        this.planner = planner;
        this.coordinator = coordinator;
        this.restoredFrom = initialCheckpointId;
        this.supervisor = new Thread(() -> supervise(initialState), name + "-supervisor");
        this.supervisor.setDaemon(true);
    }

    /** Starts the job and returns once its first attempt is running, so metrics are there right away. */
    void start() throws Exception {
        if (coordinator != null) {
            coordinator.start();
        }
        supervisor.start();
        firstAttemptStarted.await();
        if (current == null && failure != null) {
            // Building the first attempt failed, such as a source that could not reach its topic.
            throw failure instanceof Exception e ? e : new IllegalStateException(failure);
        }
    }

    private void supervise(Map<String, byte[]> state) {
        try {
            int number = 0;
            while (!cancelled) {
                Attempt attempt = new Attempt(name, number++, planner.apply(state), coordinator);
                current = attempt;
                if (coordinator != null) {
                    coordinator.attach(attempt);
                }
                attempt.start();
                firstAttemptStarted.countDown();
                attempt.join();
                if (coordinator != null) {
                    coordinator.detach();
                }
                Throwable error = attempt.failure();
                if (cancelled || error == null) {
                    return;
                }
                if (restarts.get() >= config.maxRestarts()) {
                    failure = error;
                    failedTask = attempt.failedTask;
                    return;
                }
                restarts.incrementAndGet();
                state = coordinator == null ? null : coordinator.latestForRestore();
                restoredFrom = coordinator == null ? 0 : coordinator.lastCompletedId();
                LOG.log(System.Logger.Level.WARNING, "job {0} failed in {1} ({2}), restart {3} of {4} from {5}",
                        name, attempt.failedTask, error, restarts.get(), config.maxRestarts(),
                        state == null ? "the beginning" : "checkpoint " + restoredFrom);
                Thread.sleep(config.restartDelayMs());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            failure = e;
            failedTask = "the job supervisor";
        } finally {
            firstAttemptStarted.countDown();
            Attempt a = current;
            if (a != null) {
                a.stop();
            }
            if (coordinator != null) {
                coordinator.shutdown();
            }
        }
    }

    /** Stops the job. Waiting afterwards returns without an error unless it had already failed for good. */
    public void cancel() {
        cancelled = true;
        Attempt a = current;
        if (a != null) {
            a.stop();
        }
        supervisor.interrupt();
    }

    /** Waits until the job ends. Returns false if it is still running after the timeout. */
    public boolean await(Duration timeout) throws JobExecutionException, InterruptedException {
        TimeUnit.NANOSECONDS.timedJoin(supervisor, timeout.toNanos());
        if (supervisor.isAlive()) {
            return false;
        }
        Throwable error = failure;
        if (error != null) {
            throw new JobExecutionException("job " + name + " failed in " + failedTask, error);
        }
        return true;
    }

    public boolean isRunning() {
        return supervisor.isAlive();
    }

    /** Metrics of the subtasks in the current attempt. */
    public List<TaskMetrics> metrics() {
        List<TaskMetrics> out = new ArrayList<>();
        Attempt a = current;
        if (a != null) {
            for (Task t : a.tasks) {
                out.add(t.metrics);
            }
        }
        return out;
    }

    public int restarts() {
        return restarts.get();
    }

    public long completedCheckpoints() {
        return coordinator == null ? 0 : coordinator.completedCount();
    }

    public long lastCheckpointId() {
        return coordinator == null ? 0 : coordinator.lastCompletedId();
    }

    /** The checkpoint the current attempt started from, or 0 if it started from the beginning. */
    public long restoredFromCheckpoint() {
        return restoredFrom;
    }
}
