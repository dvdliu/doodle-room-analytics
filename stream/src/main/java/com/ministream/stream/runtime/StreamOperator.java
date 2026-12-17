package com.ministream.stream.runtime;

/**
 * The logic one subtask runs. The subtask calls these methods from its own single thread, so an
 * operator never needs locks for its own state.
 */
public abstract class StreamOperator<OUT> {

    protected OperatorContext<OUT> ctx;

    void setup(OperatorContext<OUT> ctx) {
        this.ctx = ctx;
    }

    public void open() throws Exception {
    }

    /** @param input which input the record came from, always 0 for one-input operators */
    public abstract void processElement(int input, StreamRecord<?> record) throws Exception;

    /** Called when the subtask's watermark moves forward. By default it is passed downstream. */
    public void processWatermark(long watermark) throws Exception {
        ctx.emitWatermark(watermark);
    }

    /** Called about every 50 ms of wall clock time, for operators that do periodic work. */
    public void onProcessingTime(long nowMillis) throws Exception {
    }

    /**
     * Returns this operator's state for checkpoint checkpointId, once the barrier has arrived on
     * every input. It is serialized right away, so it must be Serializable. Null means no state.
     */
    public Object snapshotState(long checkpointId) throws Exception {
        return null;
    }

    /** Loads state saved by snapshotState. Called after open and before the first record. */
    public void restoreState(Object state) throws Exception {
    }

    /** Called once when all input is done, after the final MAX watermark. */
    public void endInput() throws Exception {
    }

    /** Called once at the end, also when the job fails or is cancelled. Releases resources. */
    public void close() throws Exception {
    }
}
