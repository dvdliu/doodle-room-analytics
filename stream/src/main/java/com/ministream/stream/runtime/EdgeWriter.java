package com.ministream.stream.runtime;

import java.util.List;
import java.util.concurrent.BlockingQueue;

/**
 * Sends one upstream subtask's output over one edge of the job graph.
 *
 * Records go to the target the partitioner picks. Control elements go to every connected target,
 * which is only the same-index target on a forward edge and every target otherwise. put blocks
 * when a target's queue is full, and that is how backpressure reaches the source.
 */
final class EdgeWriter {

    private final List<BlockingQueue<Delivery>> targets;
    private final int[] connected;
    private final int channel;
    private final Partitioner partitioner;
    final Object tag;

    /**
     * @param targets     input queues of every downstream subtask
     * @param connected   indexes of the targets this writer is connected to
     * @param channel     the channel number this writer has in each target
     * @param partitioner picks a target for each record
     * @param tag         the side output this edge carries, or null for the main output
     */
    EdgeWriter(List<BlockingQueue<Delivery>> targets, int[] connected, int channel, Partitioner partitioner, Object tag) {
        this.targets = targets;
        this.connected = connected;
        this.channel = channel;
        this.partitioner = partitioner;
        this.tag = tag;
    }

    void emit(StreamRecord<?> record) throws Exception {
        targets.get(partitioner.select(record, targets.size())).put(new Delivery(channel, record));
    }

    void broadcast(StreamElement element) throws InterruptedException {
        Delivery d = new Delivery(channel, element);
        for (int t : connected) {
            targets.get(t).put(d);
        }
    }
}
