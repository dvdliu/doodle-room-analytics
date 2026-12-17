package com.ministream.stream.runtime;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Runs one operator subtask. It takes elements from its input queue one at a time and keeps
 * track of each input channel.
 *
 * The subtask's watermark is the minimum watermark over its channels, leaving out channels that
 * are idle. It only moves forward. A channel that has ended counts as MAX. When every channel
 * has ended, the operator gets a final MAX watermark, then endInput, and the end is passed on.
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

    OperatorTask(String name, int subtaskIndex, int parallelism, StreamOperator<?> operator,
                 BlockingQueue<Delivery> input, int[] inputOfChannel) {
        super(name, subtaskIndex, parallelism);
        this.operator = operator;
        this.input = input;
        this.inputOfChannel = inputOfChannel;
        int channels = inputOfChannel.length;
        this.channelWatermark = new long[channels];
        this.channelIdle = new boolean[channels];
        this.channelEnded = new boolean[channels];
        java.util.Arrays.fill(channelWatermark, Long.MIN_VALUE);
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    void runTask() throws Exception {
        ((StreamOperator) operator).setup(context(() -> currentWatermark));
        operator.open();
        while (true) {
            Delivery d = input.poll(TICK_MS, TimeUnit.MILLISECONDS);
            long now = System.currentTimeMillis();
            if (now - lastTick >= TICK_MS) {
                lastTick = now;
                operator.onProcessingTime(now);
            }
            if (d == null) {
                continue;
            }
            int ch = d.channel();
            StreamElement e = d.element();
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
            } else if (e instanceof EndOfStream) {
                if (!channelEnded[ch]) {
                    channelEnded[ch] = true;
                    channelIdle[ch] = false;
                    channelWatermark[ch] = Long.MAX_VALUE;
                    endedChannels++;
                }
                advanceWatermark();
                if (endedChannels == channelEnded.length) {
                    operator.endInput();
                    broadcast(EndOfStream.INSTANCE);
                    return;
                }
                updateIdleness();
            }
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
