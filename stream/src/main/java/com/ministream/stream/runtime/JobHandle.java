package com.ministream.stream.runtime;

import com.ministream.stream.JobExecutionException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A running job. A job ends when every subtask has finished, which for a bounded job happens on
 * its own once the input is done. If any subtask throws, the whole job is cancelled and waiting
 * on it throws that first error.
 */
public final class JobHandle {

    private final String name;
    private final List<Task> tasks;
    private final List<Thread> threads = new ArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile String failedTask;

    JobHandle(String name, List<Task> tasks) {
        this.name = name;
        this.tasks = tasks;
    }

    void start() {
        for (Task t : tasks) {
            t.job = this;
            Thread thread = new Thread(t, name + "/" + t);
            thread.setDaemon(true);
            threads.add(thread);
        }
        threads.forEach(Thread::start);
    }

    void fail(Task task, Throwable error) {
        if (failure.compareAndSet(null, error)) {
            failedTask = task.toString();
            stopAll();
        }
    }

    /** Stops every subtask. Waiting afterwards returns without an error unless one had already failed. */
    public void cancel() {
        stopAll();
    }

    private void stopAll() {
        for (Task t : tasks) {
            if (t instanceof SourceTask<?> s) {
                s.cancel();
            }
        }
        threads.forEach(Thread::interrupt);
    }

    /** Waits until the job ends. Returns false if it is still running after the timeout. */
    public boolean await(Duration timeout) throws JobExecutionException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        for (Thread t : threads) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                return false;
            }
            TimeUnit.NANOSECONDS.timedJoin(t, left);
            if (t.isAlive()) {
                return false;
            }
        }
        Throwable error = failure.get();
        if (error != null) {
            throw new JobExecutionException("job " + name + " failed in " + failedTask, error);
        }
        return true;
    }

    public boolean isRunning() {
        return threads.stream().anyMatch(Thread::isAlive);
    }

    public List<TaskMetrics> metrics() {
        List<TaskMetrics> out = new ArrayList<>();
        for (Task t : tasks) {
            out.add(t.metrics);
        }
        return out;
    }
}
