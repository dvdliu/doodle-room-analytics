package com.ministream.stream.runtime;

import com.ministream.stream.WatermarkStrategy;
import com.ministream.stream.connectors.Source;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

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

    @SuppressWarnings({"unchecked", "rawtypes"})
    public static JobHandle start(String jobName, List<Transformation> graph, int defaultParallelism, int queueCapacity)
            throws Exception {
        Map<Transformation, Integer> parallelism = new HashMap<>();
        for (Transformation t : graph) {
            int p = t.parallelism > 0 ? t.parallelism : defaultParallelism;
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

        // Input queues and channel layout for every operator subtask.
        Map<Transformation, List<BlockingQueue<Delivery>>> queues = new HashMap<>();
        Map<Transformation, int[]> channelOffset = new HashMap<>();
        Map<Transformation, int[]> inputOfChannel = new HashMap<>();
        for (Transformation t : graph) {
            if (t.isSource()) {
                continue;
            }
            int p = parallelism.get(t);
            List<BlockingQueue<Delivery>> qs = new ArrayList<>();
            for (int i = 0; i < p; i++) {
                qs.add(new ArrayBlockingQueue<>(queueCapacity));
            }
            queues.put(t, qs);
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

        List<Task> tasks = new ArrayList<>();
        for (Transformation t : graph) {
            int p = parallelism.get(t);
            for (int k = 0; k < p; k++) {
                Task task = t.isSource()
                        ? new SourceTask<>(t.name, k, p, (Source) t.source, (WatermarkStrategy) t.watermarks)
                        : new OperatorTask(t.name, k, p, t.operatorFactory.get(), queues.get(t).get(k), inputOfChannel.get(t));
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

        JobHandle handle = new JobHandle(jobName, tasks);
        handle.start();
        return handle;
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
