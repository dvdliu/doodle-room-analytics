package com.ministream.stream.runtime;

import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.Source;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Function;

/**
 * Turns the logical graph into parallel subtasks wired together with bounded queues, and starts them.
 *
 * Each operator subtask has one input queue that all its upstream subtasks write into, tagged
 * with a channel number. A forward edge, between operators with the same parallelism, connects
 * subtask i only to subtask i, so it is one channel. Any other edge connects every upstream
 * subtask to every downstream subtask, one channel per upstream subtask.
 */
public final class JobRunner {

    private JobRunner() {
    }

    private record Consumer(Transformation downstream, int inputIndex) {
    }

    /**
     * Starts a job. With checkpointing on, a coordinator takes checkpoints, failed attempts restart
     * from the latest one, and restoreOnStart picks up from the latest checkpoint already on disk.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static JobHandle start(String jobName, List<Transformation> graph, JobConfig config) throws Exception {
        Map<Transformation, Integer> parallelism = new HashMap<>();
        for (Transformation t : graph) {
            int p = t.parallelism > 0 ? t.parallelism : config.parallelism();
            if (t.isSource()) {
                int max = t.source.maxParallelism();
                if (max > 0) {
                    p = Math.min(p, max);
                }
            }
            parallelism.put(t, p);
        }

        Map<Transformation, List<Consumer>> consumers = new HashMap<>();
        for (Transformation t : graph) {
            for (int i = 0; i < t.inputs.size(); i++) {
                consumers.computeIfAbsent(t.inputs.get(i).upstream(), k -> new ArrayList<>()).add(new Consumer(t, i));
            }
        }

        // Channel layout for every operator subtask. This part does not change between attempts.
        Map<Transformation, int[]> channelOffset = new HashMap<>();
        Map<Transformation, int[]> inputOfChannel = new HashMap<>();
        for (Transformation t : graph) {
            if (t.isSource()) {
                continue;
            }
            int p = parallelism.get(t);
            int[] offsets = new int[t.inputs.size()];
            List<Integer> channelInputs = new ArrayList<>();
            for (int i = 0; i < t.inputs.size(); i++) {
                Transformation.Input in = t.inputs.get(i);
                offsets[i] = channelInputs.size();
                int channels = isForward(in, parallelism, p) ? 1 : parallelism.get(in.upstream());
                for (int c = 0; c < channels; c++) {
                    channelInputs.add(i);
                }
            }
            channelOffset.put(t, offsets);
            inputOfChannel.put(t, channelInputs.stream().mapToInt(Integer::intValue).toArray());
        }

        // Builds a fresh set of queues and subtasks, optionally starting from checkpointed state.
        Function<Map<String, byte[]>, List<Task>> planner = state -> {
            Map<Transformation, List<BlockingQueue<Delivery>>> queues = new HashMap<>();
            for (Transformation t : graph) {
                if (!t.isSource()) {
                    List<BlockingQueue<Delivery>> qs = new ArrayList<>();
                    for (int i = 0; i < parallelism.get(t); i++) {
                        qs.add(new ArrayBlockingQueue<>(config.bufferCapacity()));
                    }
                    queues.put(t, qs);
                }
            }
            List<Task> tasks = new ArrayList<>();
            for (Transformation t : graph) {
                int p = parallelism.get(t);
                for (int k = 0; k < p; k++) {
                    byte[] restored = state == null ? null : state.get(t.id + "-" + k);
                    Task task = t.isSource()
                            ? new SourceTask<>(t.id, t.name, k, p, (Source) t.source, (WatermarkStrategy) t.watermarks, restored)
                            : new OperatorTask(t.id, t.name, k, p, t.operatorFactory.get(), queues.get(t).get(k),
                                    inputOfChannel.get(t), restored);
                    for (Consumer c : consumers.getOrDefault(t, List.of())) {
                        Transformation d = c.downstream();
                        Transformation.Input in = d.inputs.get(c.inputIndex());
                        int pd = parallelism.get(d);
                        boolean forward = isForward(in, parallelism, pd);
                        int offset = channelOffset.get(d)[c.inputIndex()];
                        int[] connected = forward ? new int[]{k} : range(pd);
                        Partitioner partitioner = forward ? Partitioner.forward(k)
                                : in.exchange() == Transformation.Exchange.HASH ? Partitioner.hash(in.key())
                                : Partitioner.rebalance(k);
                        task.addOutput(new EdgeWriter(queues.get(d), connected, forward ? offset : offset + k, partitioner, in.tag()));
                    }
                    tasks.add(task);
                }
            }
            return tasks;
        };

        CheckpointCoordinator coordinator = null;
        Map<String, byte[]> initialState = null;
        long initialId = 0;
        if (config.checkpointing()) {
            CheckpointStorage storage = new CheckpointStorage(config.checkpointDir(), 3);
            try {
                if (config.restoreOnStart() && storage.latestId() > 0) {
                    initialId = storage.latestId();
                    initialState = storage.read(initialId);
                    checkParallelismUnchanged(graph, parallelism, initialState);
                }
            } catch (RuntimeException | IOException e) {
                storage.close(); // the job is not starting, so free the directory
                throw e;
            }
            coordinator = new CheckpointCoordinator(storage, config.checkpointIntervalMs(), config.checkpointTimeoutMs(), initialId);
        }
        JobHandle handle = new JobHandle(jobName, config, planner, coordinator, initialState, initialId);
        handle.start();
        return handle;
    }

    /**
     * State is split by subtask, and keys are spread by hashing over the parallelism, so a
     * checkpoint can only be restored with the parallelism it was taken with.
     */
    private static void checkParallelismUnchanged(List<Transformation> graph, Map<Transformation, Integer> parallelism,
                                                  Map<String, byte[]> state) {
        for (Transformation t : graph) {
            long saved = state.keySet().stream().filter(k -> k.startsWith(t.id + "-")).count();
            if (saved != parallelism.get(t)) {
                throw new IllegalStateException("the checkpoint has " + saved + " subtasks for " + t.name + " but the job now has "
                        + parallelism.get(t) + ". Restoring with a different parallelism or job graph is not supported.");
            }
        }
    }

    private static boolean isForward(Transformation.Input in, Map<Transformation, Integer> parallelism, int downstreamParallelism) {
        return in.exchange() == Transformation.Exchange.FORWARD && parallelism.get(in.upstream()) == downstreamParallelism;
    }

    private static int[] range(int n) {
        int[] r = new int[n];
        for (int i = 0; i < n; i++) {
            r[i] = i;
        }
        return r;
    }
}
