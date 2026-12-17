package com.ministream.stream.runtime;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Runs one operator subtask. It takes elements from its input queue one at a time and keeps
 * track of each input channel.
 *
 * The subtask's watermark is the minimum watermark over its channels, leaving out channels that
 * are idle. It only moves forward. A channel that has ended counts as MAX. When every channel
 * has ended, the operator gets a final MAX watermark, then endInput, and the end is passed on.
 *
 * Checkpoints use aligned barriers. Once barrier n arrives on a channel, anything else from that
 * channel is held back, since it belongs after the checkpoint. When barrier n has arrived on
 * every channel that is still open, the operator's state is saved, the barrier is passed on, and
 * the held back elements are processed. So the saved state reflects exactly the records before
 * the barrier on every input.
 */
final class OperatorTask extends Task {

    private static final long TICK_MS = 50;

    private final StreamOperator<?> operator;
    private final BlockingQueue<Delivery> input;
    private final int[] inputOfChannel;
    private final long[] channelWatermark;
    private final boolean[] channelIdle;
    private final boolean[] channelEnded;
    private int endedChannels;
    private long currentWatermark = Long.MIN_VALUE;
    private long lastTick = System.currentTimeMillis();

    // Barrier alignment.
    private long aligningId = -1;
    private final boolean[] barrierSeen;
    private final List<List<Delivery>> heldBack = new ArrayList<>();
    private final Deque<Delivery> replay = new ArrayDeque<>();

    OperatorTask(int operatorId, String name, int subtaskIndex, int parallelism, StreamOperator<?> operator,
                 BlockingQueue<Delivery> input, int[] inputOfChannel, byte[] restoredState) {
        super(operatorId, name, subtaskIndex, parallelism, restoredState);
        this.operator = operator;
        this.input = input;
        this.inputOfChannel = inputOfChannel;
        int channels = inputOfChannel.length;
        this.channelWatermark = new long[channels];
        this.channelIdle = new boolean[channels];
        this.channelEnded = new boolean[channels];
        this.barrierSeen = new boolean[channels];
        for (int i = 0; i < channels; i++) {
            heldBack.add(new ArrayList<>());
        }
        Arrays.fill(channelWatermark, Long.MIN_VALUE);
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    void runTask() throws Exception {
        ((StreamOperator) operator).setup(context(() -> currentWatermark));
        operator.open();
        if (restoredState != null) {
            operator.restoreState(StateSerde.fromBytes(restoredState));
        }
        while (true) {
            Delivery d = replay.isEmpty() ? input.poll(TICK_MS, TimeUnit.MILLISECONDS) : replay.poll();
            long now = System.currentTimeMillis();
            if (now - lastTick >= TICK_MS) {
                lastTick = now;
                operator.onProcessingTime(now);
            }
            if (d == null) {
                continue;
            }
            if (handle(d)) {
                return;
            }
        }
    }

    /** Processes one element. Returns true once every input has ended and the task is done. */
    private boolean handle(Delivery d) throws Exception {
        int ch = d.channel();
        StreamElement e = d.element();
        if (aligningId >= 0 && barrierSeen[ch] && !(e instanceof CheckpointBarrier b && b.id() > aligningId)) {
            heldBack.get(ch).add(d); // this channel is already past the barrier
            return false;
        }
        if (e instanceof StreamRecord<?> r) {
            if (channelIdle[ch]) {
                channelIdle[ch] = false;
                updateIdleness();
            }
            metrics.recordsIn.incrementAndGet();
            operator.processElement(inputOfChannel[ch], r);
        } else if (e instanceof Watermark w) {
            if (w.time() > channelWatermark[ch]) {
                channelWatermark[ch] = w.time();
                advanceWatermark();
            }
        } else if (e instanceof StreamStatus s) {
            if (channelIdle[ch] != s.idle()) {
                channelIdle[ch] = s.idle();
                updateIdleness();
                advanceWatermark();
            }
        } else if (e instanceof CheckpointBarrier b) {
            onBarrier(ch, b.id());
        } else if (e instanceof EndOfStream) {
            if (!channelEnded[ch]) {
                channelEnded[ch] = true;
                channelIdle[ch] = false;
                channelWatermark[ch] = Long.MAX_VALUE;
                endedChannels++;
            }
            advanceWatermark();
            if (aligningId >= 0) {
                maybeFinishAlignment(); // an ended channel will never send the barrier
            }
            if (endedChannels == channelEnded.length && replay.isEmpty()) {
                operator.endInput();
                broadcast(EndOfStream.INSTANCE);
                return true;
            }
            updateIdleness();
        }
        return false;
    }

    private void onBarrier(int ch, long id) throws Exception {
        if (id < aligningId) {
            return; // left over from a checkpoint that was abandoned
        }
        if (id > aligningId) {
            if (aligningId >= 0) {
                releaseHeldBack(); // the coordinator gave up on the old checkpoint and started a new one
            }
            aligningId = id;
            Arrays.fill(barrierSeen, false);
        }
        barrierSeen[ch] = true;
        maybeFinishAlignment();
    }

    private void maybeFinishAlignment() throws Exception {
        for (int i = 0; i < barrierSeen.length; i++) {
            if (!barrierSeen[i] && !channelEnded[i]) {
                return;
            }
        }
        long id = aligningId;
        acknowledgeCheckpoint(id, operator.snapshotState(id));
        broadcast(new CheckpointBarrier(id));
        releaseHeldBack();
    }

    /** Ends the alignment and queues up what was held back, ahead of anything new. */
    private void releaseHeldBack() {
        aligningId = -1;
        Arrays.fill(barrierSeen, false);
        List<Delivery> held = new ArrayList<>();
        for (List<Delivery> channel : heldBack) {
            held.addAll(channel);
            channel.clear();
        }
        for (int i = held.size() - 1; i >= 0; i--) {
            replay.addFirst(held.get(i));
        }
    }

    /** Recomputes the minimum over active channels and tells the operator if it moved forward. */
    private void advanceWatermark() throws Exception {
        long min = Long.MAX_VALUE;
        boolean anyActive = false;
        for (int i = 0; i < channelWatermark.length; i++) {
            if (channelIdle[i]) {
                continue;
            }
            anyActive = true;
            min = Math.min(min, channelWatermark[i]);
        }
        if (anyActive && min > currentWatermark) {
            currentWatermark = min;
            operator.processWatermark(min);
        }
    }

    /** This subtask's output is idle exactly when every input channel that has not ended is idle. */
    private void updateIdleness() throws InterruptedException {
        boolean anyOpen = false;
        boolean allIdle = true;
        for (int i = 0; i < channelIdle.length; i++) {
            if (channelEnded[i]) {
                continue;
            }
            anyOpen = true;
            allIdle &= channelIdle[i];
        }
        setOutputIdle(anyOpen && allIdle);
    }

    @Override
    void cleanup() {
        try {
            operator.close();
        } catch (Exception e) {
            // Closing is best effort. The real error, if any, was already reported.
        }
    }
}
