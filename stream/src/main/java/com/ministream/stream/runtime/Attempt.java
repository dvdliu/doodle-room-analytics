package com.ministream.stream.runtime;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One run of a job's subtasks. A restart throws the whole attempt away and builds a new one
 * from the latest checkpoint, the same way Flink restarts every task in a region.
 */
final class Attempt {

    final List<Task> tasks;
    private final List<Thread> threads = new ArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final CheckpointCoordinator coordinator;
    volatile String failedTask;

    Attempt(String jobName, int number, List<Task> tasks, CheckpointCoordinator coordinator) {
        this.tasks = tasks;
        this.coordinator = coordinator;
        for (Task t : tasks) {
            t.attempt = this;
            Thread thread = new Thread(t, jobName + "#" + number + "/" + t);
            thread.setDaemon(true);
            threads.add(thread);
        }
    }

    void start() {
        threads.forEach(Thread::start);
    }

    void fail(Task task, Throwable error) {
        if (failure.compareAndSet(null, error)) {
            failedTask = task.toString();
            stop();
        }
    }

    Throwable failure() {
        return failure.get();
    }

    void stop() {
        for (Task t : tasks) {
            if (t instanceof SourceTask<?> s) {
                s.cancel();
            }
        }
        threads.forEach(Thread::interrupt);
    }

    void join() throws InterruptedException {
        for (Thread t : threads) {
            t.join();
        }
    }

    boolean isAlive() {
        return threads.stream().anyMatch(Thread::isAlive);
    }

    /** True while no subtask has finished or failed, which is when checkpoints can complete. */
    boolean allRunning() {
        return failure.get() == null && tasks.stream().noneMatch(t -> t.finished);
    }

    int taskCount() {
        return tasks.size();
    }

    void triggerSources(long checkpointId) {
        for (Task t : tasks) {
            if (t instanceof SourceTask<?> s) {
                s.requestCheckpoint(checkpointId);
            }
        }
    }

    void acknowledge(long checkpointId, Task task, byte[] state) {
        if (coordinator != null) {
            coordinator.acknowledge(this, checkpointId, task.key(), state);
        }
    }
}
